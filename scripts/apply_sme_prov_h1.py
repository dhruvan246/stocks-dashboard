# -*- coding: utf-8 -*-
"""NSE SME provisional H1 (runbook §195 Option A, extended to NSE Emerge — user 2026-11-28: show the Sep half-years now,
as unconfirmed, instead of holding them until the March filing closes the year).

WHAT. An NSE SME September results XBRL whose financial year has NO March filing yet is stored as a provisional
Apr-Sep half when — and only when — the filing's OWN context for the stored column runs 1-Apr → 30-Sep:
  * OneD context = 1-Apr → 30-Sep                                  -> the OneD column;
  * else FourD context = 1-Apr → 30-Sep (OneD = Jul-Sep)            -> the FourD column (the BSE-side prov_h1 rule);
  * a company with a June quarter for that year (stored row or First-quarter file) reports quarters -> HELD;
  * anything else                                                   -> HELD (never stored).
Figures come from that filing only: RevenueFromOperations and profit for the period (standalone: the period profit tag;
consolidated: the owners' share, only when the filing prints it non-zero). Two screens HOLD a figure (never change it):
revenue 30x above / below the median of the row's stored history on that basis (PARTH Sep-2025 printed 8,039,927 cr for
80.40 — a filer unit slip), and a disagreement with our own PDF read of the same filing (docs/vision_fills.json, same
basis, revenue or profit apart by more than 1% + 0.02). FILL-ONLY: a basis is written only when both
its revenue and profit slots are empty in sf_fundamentals / sf_revop / revop_fundamentals.

MARKS. Every cell written is journalled in scripts/sme_prov_h1.json {SYM: {qe: {"s"|"c": {rev, pat, col, ctx, f, ann}}}}
and its row gets a row_periods entry {"m": 6, "prov": 1, ...} so the pages show a 6-month row labelled "unconfirmed"
(build_stock_fin: slice "pv"; build_quarterly_results: q-row [9] = 1). build_row_periods re-creates the entry from the
journal on every rebuild.

RE-DECISION (--redecide, run after every fetch_sme_xbrl --list --fetch; a prov cell stays WANTED until then). When the
year's March filing is in the cache the year's arithmetic decides: H1 + H2 (Mar OneD) == FY (Mar FourD), revenue and
profit ->
  proven, same figure    the row's mark loses "prov" (it becomes an ordinary proven 6-month row);
  proven, other figure   the PROVEN half overwrites the provisional one (only while the store still holds the journalled
                         provisional value — never a cell someone else has since written);
  not proven             the provisional value is WITHDRAWN (same guard) — never a proven cell.
Nothing else may write over or freeze a prov cell: the stores are fill-only everywhere else, and revop_fundamentals (the
ledger build_revop re-applies) is edited here in the same step as sf_revop.

Run from a worktree (never the shared checkout):
  SME_CACHE=/Users/dhruvan/stocks-dashboard/scripts/_xbrl_cache_sme python3 -X utf8 scripts/apply_sme_prov_h1.py
      [--apply] [--redecide] [--holdout YYYY] [--plan OUT.json] [--today YYYY-MM-DD]
Dry run by default. --holdout Y: measure the rule on FY Y (ignore its March filings, compare with the stored halves).
"""
import argparse, datetime, gzip, json, os, re, sys
from collections import Counter, defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
LEDGER = os.path.join(HERE, "sme_prov_h1.json")
ROWP = os.path.join(HERE, "row_periods.json")
FUND = os.path.join(ROOT, "docs", "sf_fundamentals.json")
REVOP = os.path.join(ROOT, "docs", "sf_revop.json")
REVL = os.path.join(HERE, "revop_fundamentals.json")

HDR = ("ReportingQuarter", "DateOfStartOfReportingPeriod", "DateOfEndOfReportingPeriod",
       "NatureOfReportStandaloneConsolidated", "Symbol", "ISIN", "ScripCode")
RE_HDR = {k: re.compile(r"<[\w-]+:%s(?:\s[^>]*)?>\s*([^<]*?)\s*<" % k) for k in HDR}
RE_CTX = re.compile(r'<xbrli:context id="(OneD|FourD)">(.*?)</xbrli:context>', re.S)
PAT_TOTAL = ("ProfitLossForPeriod", "ProfitLossForThePeriod")
PAT_OWN = "ProfitOrLossAttributableToOwnersOfParent"


def read(path):
    b = open(path, "rb").read()
    return (gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b).decode("utf-8", "replace")


def stamp(f):                                  # ..._DDMMYYYYhhmmss_... -> (YYYYMMDD upload day, sortable stamp)
    m = re.search(r"_(\d{2})(\d{2})(\d{4})(\d{6})_", f)
    return (int(m.group(3) + m.group(2) + m.group(1)), m.group(3) + m.group(2) + m.group(1) + m.group(4)) if m else (0, "")


def val(s, tag, col):
    m = re.search(r'<[\w-]+:%s contextRef="%s"[^>]*>([^<]*)<' % (tag, col), s)
    try:
        return float(m.group(1)) / 1e7 if m and m.group(1).strip() else None
    except ValueError:
        return None


def parse(path):
    """Header, the OneD / FourD context dates and both columns' revenue / profit (₹ crore, unrounded) of one file."""
    try:
        s = read(path)
    except Exception:
        return None
    h = {k: (m.group(1).strip() if (m := r.search(s)) else None) for k, r in RE_HDR.items()}
    ctx = {}
    for m in RE_CTX.finditer(s):
        a = re.search(r"<xbrli:startDate>([\d-]+)<", m.group(2)); e = re.search(r"<xbrli:endDate>([\d-]+)<", m.group(2))
        if a and e:
            ctx[m.group(1)] = (a.group(1), e.group(1))
    end = h["DateOfEndOfReportingPeriod"] or (ctx.get("OneD") or (None, None))[1]
    if not end or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", end):
        return None
    f = os.path.basename(path)
    out = {"f": f, "qe": int(end.replace("-", "")), "rq": h["ReportingQuarter"] or "",
           "b": "c" if (h["NatureOfReportStandaloneConsolidated"] or "").lower().startswith("consol") else "s",
           "sym": (h["Symbol"] or "").upper(), "isin": h["ISIN"] or "", "code": h["ScripCode"] or "",
           "hdr": (h["DateOfStartOfReportingPeriod"] or "", h["DateOfEndOfReportingPeriod"] or ""), "ctx": ctx,
           "ann": stamp(f)[0], "st": stamp(f)[1]}
    for c in ("OneD", "FourD"):
        tot = [v for t in PAT_TOTAL if (v := val(s, t, c)) is not None]
        out[c] = {"rev": val(s, "RevenueFromOperations", c), "tot": tot, "own": val(s, PAT_OWN, c)}
    return out


def r2(x):
    return None if x is None else round(x, 2)


def profit(x, col):
    """(profit, why-not). Standalone: the period-profit tag (every copy printed must agree). Consolidated: the owners'
    share, only when printed and non-zero (a blank / zero attribution block proves nothing)."""
    c = x[col]
    if x["b"] == "c":
        if not c["own"]:
            return None, "consolidated owners' share not printed"
        return c["own"], None
    if not c["tot"]:
        return None, "no profit tag in the stored column"
    if max(c["tot"]) - min(c["tot"]) > 0.005:
        return None, "the file's two profit tags disagree"
    return c["tot"][0], None


def decide_file(x, june_seen):
    """One Sep file -> ('prov', col, rev, pat) or ('hold', why)."""
    y = x["qe"] // 10000
    half = ("%d-04-01" % y, "%d-09-30" % y)
    if x["qe"] % 10000 != 930:
        return ("hold", "not a September file")
    if june_seen and (x["ctx"].get("OneD") == half or x["ctx"].get("FourD") == half):
        # a company whose June quarter is stored / on file reports quarters (main-board migrants, quarterly SME filers):
        # its Sep cell belongs to a quarter series, so an Apr-Sep column is never put there
        return ("hold", "quarterly filer (a June quarter is on file) — the Sep cell is a quarter, not provisional")
    if x["ctx"].get("OneD") == half:
        col = "OneD"
    elif x["ctx"].get("FourD") == half and x["ctx"].get("OneD") == ("%d-07-01" % y, "%d-09-30" % y):
        col = "FourD"
    else:
        return ("hold", "no context running 1-Apr → 30-Sep (OneD %s, FourD %s)" % (
            "→".join(x["ctx"].get("OneD") or ("-",)), "→".join(x["ctx"].get("FourD") or ("-",))))
    rev = x[col]["rev"]
    if rev is None:
        return ("hold", "no revenue in the %s column" % col)
    pat, why = profit(x, col)
    if pat is None:
        return ("hold", why)
    return ("prov", col, rev, pat)


def closes(a, b, fy):
    return abs(a + b - fy) <= max(0.02, 0.005 * abs(fy))


def year_proof(sepx, col, marx):
    """Does the March file close the year on the Sep file's column? -> (True, h1 rev, h1 pat) / (False, why)."""
    r1, r2_, rf = sepx[col]["rev"], marx["OneD"]["rev"], marx["FourD"]["rev"]
    if None in (r1, r2_, rf) or not (r1 and r2_ and rf) or not closes(r1, r2_, rf):
        return False, "revenue does not close (H1 %s + H2 %s vs FY %s)" % (r2(r1), r2(r2_), r2(rf))
    p1, w1 = profit(sepx, col); p2, w2 = profit(marx, "OneD"); pf, w3 = profit(marx, "FourD")
    if None in (p1, p2, pf):
        return False, "profit not printed on all three (%s)" % (w1 or w2 or w3)
    if not closes(p1, p2, pf):
        return False, "profit does not close (H1 %s + H2 %s vs FY %s)" % (r2(p1), r2(p2), r2(pf))
    return True, r1, p1


def load_files(cache, fin_dir):
    from build_row_periods import page_resolver
    resolve, _, _ = page_resolver(fin_dir)
    files = defaultdict(list); n = 0
    for f in sorted(os.listdir(cache)):
        if f.startswith(("list_", ".")) or f.endswith(".json"):
            continue
        x = parse(os.path.join(cache, f)); n += 1
        if not x:
            continue
        sym, _blk = resolve(x, "nse")
        if sym:
            files[(sym, x["qe"])].append(x)
    for v in files.values():
        v.sort(key=lambda x: x["st"] or "9")          # the original filing first
    return files, n


def slot(store_row, b):            # sf_revop row -> (rev, pat) on a basis
    r = list(store_row or []) + [None] * 9
    return (r[0], r[4]) if b == "s" else (r[1], r[5])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sme-cache", default=os.environ.get("SME_CACHE") or os.path.join(HERE, "_xbrl_cache_sme"))
    ap.add_argument("--fin", default=os.path.join(ROOT, "docs", "fin"))
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--redecide", action="store_true")
    ap.add_argument("--holdout", type=int)
    ap.add_argument("--plan")
    ap.add_argument("--syms", help="JSON list of symbols: decide only these (a scoped run)")
    ap.add_argument("--today")
    a = ap.parse_args()
    today = datetime.date.fromisoformat(a.today) if a.today else datetime.date.today()
    if not os.path.isdir(a.sme_cache):
        sys.exit("ABORT: no NSE SME XBRL cache at %s (set SME_CACHE)" % a.sme_cache)
    files, nfiles = load_files(a.sme_cache, a.fin)
    fund = json.load(open(FUND, encoding="utf-8"))
    rv = json.load(open(REVOP, encoding="utf-8")); rl = json.load(open(REVL, encoding="utf-8"))
    led = json.load(open(LEDGER, encoding="utf-8")) if os.path.exists(LEDGER) else {
        "_note": "NSE SME provisional Apr-Sep halves (runbook §195 Option A on NSE Emerge) — written and re-decided by "
                 "scripts/apply_sme_prov_h1.py; never edit by hand. {SYM: {qe: {s|c: {rev, pat, col: the stored column, "
                 "ctx: its context dates in the filing, f: the filing, ann}}}}"}
    rowp = json.load(open(ROWP, encoding="utf-8"))
    print("read %d NSE SME files; %d (symbol, period) groups on a published page" % (nfiles, len(files)))

    def frow(sym, qe):
        return next((r for r in fund.get(sym, []) if r[0] == qe), None)

    def june(sym, y):
        q = y * 10000 + 630
        return bool(files.get((sym, q))) or frow(sym, q) is not None or bool((rv.get(sym) or {}).get(str(q)))

    try:
        vis = json.load(open(os.path.join(ROOT, "docs", "vision_fills.json"), encoding="utf-8"))
    except Exception:
        vis = {}

    def screen(sym, qe, b, rev, pat):
        """Why a decided figure is held anyway (None = store it)."""
        i = 0 if b == "s" else 1
        hist = [r[i] for q, r in sorted((rv.get(sym) or {}).items()) if q.isdigit() and int(q) < qe
                and isinstance(r, list) and len(r) > i and r[i]][-4:]
        if hist:
            med = sorted(hist)[len(hist) // 2]
            if med > 0 and rev > 0 and not (med / 30 <= rev <= med * 30):
                return "revenue %.2f is %.0fx the stored history (median %.2f) — possible unit slip in the filing" % (
                    rev, rev / med, med)
        v = (vis.get(sym) or {}).get(str(qe))
        if isinstance(v, dict) and (v.get("basis") or "").lower() == b:
            for mine, theirs, nm in ((rev, v.get("rev"), "revenue"), (pat, v.get("pat"), "profit")):
                if theirs is not None and abs(mine - theirs) > 0.02 + 0.01 * abs(theirs):
                    return "our PDF read of the same filing differs on %s (XBRL %.2f, PDF read %.2f)" % (nm, mine, theirs)
        return None

    def vision_agrees(sym, qe, b):
        v = (vis.get(sym) or {}).get(str(qe))
        return isinstance(v, dict) and (v.get("basis") or "").lower() == b and v.get("rev") is not None and v.get("pat") is not None

    # ---------------- holdout: the rule on a year whose March filing we pretend not to have -------------------------
    if a.holdout:
        y = a.holdout; sep, mar = (y - 1) * 10000 + 930, y * 10000 + 331
        C = Counter(); rows = []
        for (sym, qe), S in sorted(files.items()):
            if qe != sep:
                continue
            for b in ("s", "c"):
                xs = [x for x in S if x["b"] == b]
                if not xs:
                    continue
                x = xs[0]; d = decide_file(x, june(sym, y - 1))
                e = (rowp.get(sym) or {}).get(str(sep)) or {}
                proven = e.get("m") == 6 and not e.get("prov") and e.get(b) is not None and e.get("p" + b) is not None
                sr, sp = slot((rv.get(sym) or {}).get(str(sep)), b)
                fr = frow(sym, sep); sp = (fr[1] if b == "s" else fr[3]) if fr else sp
                if d[0] != "prov":
                    C["held (%s)" % d[1].split(" (")[0]] += 1; continue
                w = screen(sym, sep, b, r2(d[2]), r2(d[3]))
                if w:
                    C["held by a screen (%s)" % ("unit slip" if "unit slip" in w else "PDF read differs")] += 1
                    rows.append({"sym": sym, "b": b, "col": d[1], "prov": [r2(d[2]), r2(d[3])], "stored": [sr, sp], "v": "SCREEN", "why": w, "f": x["f"]}); continue
                if not proven:
                    C["prov, but the stored H1 is not a proven half — no comparison"] += 1; continue
                ok_r = sr is not None and abs(r2(d[2]) - sr) <= 0.02; ok_p = sp is not None and abs(r2(d[3]) - sp) <= 0.02
                k = "MATCH" if ok_r and ok_p else "DIFFER"
                C["%s [%s]%s" % (k, d[1], " PDF read agrees" if vision_agrees(sym, sep, b) else "")] += 1
                rows.append({"sym": sym, "b": b, "col": d[1], "prov": [r2(d[2]), r2(d[3])], "stored": [sr, sp], "v": k, "f": x["f"]})
        for k, v in sorted(C.items()):
            print("  %-78s %d" % (k, v))
        for r in rows:
            if r["v"] == "DIFFER":
                print("   DIFFER", r["sym"], r["b"], r["col"], "prov", r["prov"], "stored", r["stored"], r["f"][:60])
        if a.plan:
            json.dump({"counts": C, "rows": rows}, open(a.plan, "w"), indent=0)
        return

    out = []; C = Counter(); dirty = False
    only = set(json.load(open(a.syms))) if a.syms else None

    def put(sym, qe, b, rev, pat, ann):
        rec = fund.setdefault(sym, []); row = frow(sym, qe)
        if row is None:
            row = [qe, None, None, None, None]; rec.append(row); rec.sort(key=lambda r: r[0])
        i = 1 if b == "s" else 3
        row[i] = pat
        if ann and not row[i + 1]:
            row[i + 1] = ann
        for store in (rv, rl):
            rr = list((store.setdefault(sym, {})).get(str(qe)) or [None] * 6 + [0, None, None]); rr += [None] * (9 - len(rr))
            rr[0 if b == "s" else 1] = rev; rr[4 if b == "s" else 5] = pat
            store[sym][str(qe)] = rr

    def take(sym, qe, b):
        row = frow(sym, qe); i = 1 if b == "s" else 3
        if row:
            row[i] = row[i + 1] = None
            if all(v is None for v in row[1:]):
                fund[sym] = [r for r in fund[sym] if r[0] != qe]
        for store in (rv, rl):
            rr = (store.get(sym) or {}).get(str(qe))
            if rr:
                rr += [None] * (9 - len(rr)); rr[0 if b == "s" else 1] = None; rr[4 if b == "s" else 5] = None
                if all(v is None for k_, v in enumerate(rr) if k_ != 6):
                    del store[sym][str(qe)]

    def holds_prov(sym, qe, b, c):
        """The stores still hold exactly the journalled provisional figures on this basis."""
        fr = frow(sym, qe); sp = (fr[1] if b == "s" else fr[3]) if fr else None
        sr, _ = slot((rv.get(sym) or {}).get(str(qe)), b)
        return sr is not None and sp is not None and abs(sr - c["rev"]) <= 0.005 and abs(sp - c["pat"]) <= 0.005

    def remark(sym, qe):
        """row_periods entry of a row = its journalled provisional halves (dropped when none are left)."""
        cells = (led.get(sym) or {}).get(str(qe)) or {}
        e = (rowp.get(sym) or {}).get(str(qe))
        if e is not None and not e.get("prov"):
            return                                   # a proven mark is never touched here
        if not cells:
            if e is not None:
                del rowp[sym][str(qe)]
                if not rowp[sym]:
                    del rowp[sym]
            return
        rowp.setdefault(sym, {})[str(qe)] = {
            "m": 6, "s": (cells.get("s") or {}).get("rev"), "c": (cells.get("c") or {}).get("rev"),
            "ps": (cells.get("s") or {}).get("pat"), "pc": (cells.get("c") or {}).get("pat"),
            "f": sorted({c["f"] for c in cells.values()}), "prov": 1, "src": "nse-prov"}

    # ---------------- re-decide the journalled cells whose March filing has landed ---------------------------------
    if a.redecide:
        proven = {}
        for sym in sorted(k for k in led if not k.startswith("_")):
            for qe in sorted(led[sym]):
                y = int(qe) // 10000 + 1; mar = y * 10000 + 331
                for b in sorted(led[sym][qe]):
                    c = led[sym][qe][b]
                    M = [m for m in files.get((sym, mar), []) if m["b"] == b]
                    S = [x for x in files.get((sym, int(qe)), []) if x["b"] == b]
                    S.sort(key=lambda x: x["f"] != c["f"])          # the journalled filing first, then its revisions
                    if not M:
                        late = today > datetime.date(y, 6, 15)
                        C["still provisional%s" % (" — OVERDUE, no March filing in the cache" if late else "")] += 1
                        out.append({"sym": sym, "qe": int(qe), "b": b, "v": "still provisional"}); continue
                    if not S or S[0]["f"] != c["f"]:
                        C["HELD: the provisional filing is not in this cache"] += 1; continue
                    # the journalled filing's own column first; then any filing of the period (a revision) / column
                    # that closes the year — its half is the proven one and replaces the provisional figure
                    res = None
                    for x, col in [(S[0], c["col"])] + [(x, col) for x in S for col in ("OneD", "FourD")
                                                         if (x is not S[0] or col != c["col"])]:
                        for m in M:
                            r_ = year_proof(x, col, m)
                            if r_[0] or res is None:
                                res = r_
                            if r_[0]:
                                break
                        if res[0]:
                            break
                    mine = holds_prov(sym, int(qe), b, c)
                    if res[0]:
                        rev, pat = r2(res[1]), r2(res[2])
                        if mine and (abs(rev - c["rev"]) > 0.005 or abs(pat - c["pat"]) > 0.005):
                            put(sym, int(qe), b, rev, pat, None); v = "proven — provisional replaced by the proven half"
                        else:
                            v = "proven — same figure" if mine else "proven — store no longer holds the provisional figure, left"
                        if mine:
                            proven.setdefault((sym, qe), {})[b] = {"rev": rev, "pat": pat, "f": [x["f"], m["f"]]}
                    else:
                        if mine:
                            take(sym, int(qe), b); v = "WITHDRAWN: " + res[1]
                        else:
                            v = "not proven, store no longer holds the provisional figure — left (%s)" % res[1]
                    C[v.split(":")[0].split(" (")[0]] += 1
                    out.append({"sym": sym, "qe": int(qe), "b": b, "v": v, "was": c})
                    del led[sym][qe][b]; dirty = True
                if not led[sym][qe]:
                    del led[sym][qe]
                pc_ = proven.get((sym, qe))
                e = (rowp.get(sym) or {}).get(qe)
                if pc_ and not (led.get(sym) or {}).get(qe) and (e is None or e.get("prov")):
                    # every journalled basis left on the row is now PROVEN: the mark loses "prov" and names both filings
                    rowp.setdefault(sym, {})[qe] = {
                        "m": 6, "s": (pc_.get("s") or {}).get("rev"), "c": (pc_.get("c") or {}).get("rev"),
                        "f": sorted({f_ for c_ in pc_.values() for f_ in c_["f"]}),
                        "ps": (pc_.get("s") or {}).get("pat"), "pc": (pc_.get("c") or {}).get("pat")}
                else:
                    remark(sym, int(qe))
            if not led[sym]:
                del led[sym]
    # ---------------- new provisional halves ----------------------------------------------------------------------
    else:
        for (sym, qe), S in sorted(files.items()):
            if qe % 10000 != 930:
                continue
            y = qe // 10000 + 1; mar = y * 10000 + 331
            if only is not None and sym not in only:
                continue
            if today > datetime.date(y, 6, 15) or files.get((sym, mar)):
                continue                              # the year can be (or is overdue to be) decided by its arithmetic
            for b in ("s", "c"):
                xs = [x for x in S if x["b"] == b]
                if not xs:
                    continue
                x = xs[0]; base = {"sym": sym, "qe": qe, "b": b, "f": x["f"]}
                if ((led.get(sym) or {}).get(str(qe)) or {}).get(b):
                    C["already provisional"] += 1; continue
                sr, sp2 = slot((rv.get(sym) or {}).get(str(qe)), b); sl, sp3 = slot((rl.get(sym) or {}).get(str(qe)), b)
                fr = frow(sym, qe); sp = (fr[1] if b == "s" else fr[3]) if fr else None
                if any(v is not None for v in (sr, sp, sp2, sl, sp3)):
                    C["cell already holds a figure — not touched"] += 1
                    out.append(dict(base, v="stored", why="cell already holds a figure")); continue
                d = decide_file(x, june(sym, qe // 10000))
                if d[0] != "prov":
                    C["HELD: " + d[1].split(" (")[0]] += 1; out.append(dict(base, v="hold", why=d[1])); continue
                ob = "c" if b == "s" else "s"            # a row is ONE length: the other basis must be empty or provisional too
                o_r, o_p = slot((rv.get(sym) or {}).get(str(qe)), ob)
                if (o_r is not None or o_p is not None) and not ((led.get(sym) or {}).get(str(qe)) or {}).get(ob):
                    C["HELD: the row's other basis already holds a figure of unproven length"] += 1
                    out.append(dict(base, v="hold", why="the row's other basis already holds a figure")); continue
                if not x["ann"] or x["ann"] <= qe:
                    C["HELD: no usable upload stamp"] += 1; out.append(dict(base, v="hold", why="no upload stamp")); continue
                later = [z for z in xs[1:] if (dz := decide_file(z, june(sym, qe // 10000)))[0] == "prov"
                         and (abs(dz[2] - d[2]) > 0.005 or abs(dz[3] - d[3]) > 0.005)]
                if later:
                    C["HELD: a later filing of the same period prints other figures"] += 1
                    out.append(dict(base, v="hold", why="a later filing of the same period prints other figures (%s)" % later[0]["f"])); continue
                rev, pat = r2(d[2]), r2(d[3])
                w = screen(sym, qe, b, rev, pat)
                if w:
                    C["HELD: " + ("possible unit slip" if "unit slip" in w else "our PDF read of the same filing differs")] += 1
                    out.append(dict(base, v="hold", why=w, xbrl=[rev, pat])); continue
                cell = {"rev": rev, "pat": pat, "col": d[1], "ctx": list(x["ctx"][d[1]]), "f": x["f"], "ann": x["ann"]}
                if vision_agrees(sym, qe, b):
                    cell["pdf"] = 1                    # our PDF read of the same filing prints the same half
                C["PROVISIONAL H1 (%s column)%s" % (d[1], ", PDF read agrees" if cell.get("pdf") else "")] += 1; out.append(dict(base, v="prov", **cell))
                put(sym, qe, b, rev, pat, x["ann"]); led.setdefault(sym, {}).setdefault(str(qe), {})[b] = cell; dirty = True
                remark(sym, qe)
    for k, v in sorted(C.items()):
        print("  %-86s %d" % (k, v))
    if a.plan:
        json.dump(out, open(a.plan, "w"), indent=0)
    if not a.apply:
        print("(dry run — pass --apply to write)"); return
    if not dirty:
        print("nothing to write"); return
    json.dump(fund, open(FUND, "w"), separators=(",", ":"))
    json.dump(rv, open(REVOP, "w"), separators=(",", ":"))
    json.dump(rl, open(REVL, "w"), separators=(",", ":"))
    with open(LEDGER, "w", encoding="utf-8") as fh:
        json.dump(led, fh, ensure_ascii=False, indent=0, sort_keys=True); fh.write("\n")
    rowp = dict([(k, v) for k, v in rowp.items() if k.startswith("_")] +
                [(k, dict(sorted(rowp[k].items()))) for k in sorted(k for k in rowp if not k.startswith("_"))])
    with open(ROWP, "w", encoding="utf-8") as fh:
        json.dump(rowp, fh, ensure_ascii=False, separators=(",", ":")); fh.write("\n")
    print("wrote sf_fundamentals, sf_revop, revop_fundamentals, sme_prov_h1.json, row_periods.json")


if __name__ == "__main__":
    main()
