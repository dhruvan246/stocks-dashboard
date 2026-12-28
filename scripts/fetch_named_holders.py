#!/usr/bin/env python3
"""Named holders (public holders above 1%, promoters and their pledged shares) per stock, per quarter.

Source: the SAME NSE quarterly shareholding-pattern XBRL that fetch_shareholding.py reads for the
category totals. That parser keeps only the category rows; this one reads the NAMED rows the filing
also carries. Runbook §214i.

How a named row is stored in the XBRL (read on real filings, not assumed):
  - one row = two contexts that share a typed member, e.g.
        DetailsOfSharesHeldByMutualFundsOrUtiAxis -> "DetailsOfSharesHeldByMutualFundsOrUti1"
    one context carries the name (NameOfTheShareholder), the other the numbers
    (NumberOfShares, ShareholdingAsAPercentageOfTotalNumberOfShares, PledgedOrEncumberedNumberOfShares ...).
  - the AXIS says which table the row belongs to (mutual funds, insurance, promoter individuals ...).
  - some public tables mix two kinds of row, told apart by
        WhetherACategoryOrMoreThan1PercentageOfShareHolding = "Category" | "More than 1 percentage of shareholding"
    "Category" rows are sub-totals (all HUFs, all trusts ...), not a holder: they are dropped.

PRIVACY: the name context also carries the holder's PAN. This script never reads that tag - facts are
taken from a fixed allow-list (WANT) only - so a PAN can not reach the output.

Output: docs/holders/<slug>.json, one small file per stock (the stock page fetches only its own):
  {"s": SYM, "q": [quarter-ends, oldest first, at most KEEP],
   "src": {qe: [filing day, xbrl file name]},
   "pub":  [{"n": name, "c": table label, "p": [% per quarter | null], "sh": [shares per quarter | null]}],
   "prom": [{"n", "c", "p", "sh", "en": [encumbered shares | null], "pl": [pledged shares | null]}],
           # promoters at 1% or more, or with any encumbrance. en = pledge + non-disposal undertaking + other
           # encumbrances (the older format files only this combined figure); pl = the pledge alone (2025+ format).
   "promN": [number of promoter rows per quarter], "promP": [their total % per quarter],
   "ent": [all promoters' encumbered shares as % of the company], "plt": [same for the pledge alone | null]}
The file is also the state: a quarter whose stored xbrl name equals the master's is not downloaded again.

Runs:
  python3 -X utf8 scripts/fetch_named_holders.py                 # daily: last 3 quarter-ends, new filings only
  python3 -X utf8 scripts/fetch_named_holders.py --quarters 8    # first fill
  python3 -X utf8 scripts/fetch_named_holders.py --symbols RELIANCE,TCS --quarters 8 --cache ~/stocks-cache/named-holders/xbrl
  python3 -X utf8 scripts/fetch_named_holders.py --parse FILE.xml   # print one file's rows, no network
Never fatal for the job that calls it: a failed master call or download skips that quarter / stock.
"""
import os, sys, re, json, time, argparse, datetime
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
OUT_DIR = os.path.join(ROOT, "docs", "holders")
MEMB = os.path.join(HERE, "indices_history.json")
KEEP = 8            # quarters kept per stock
THREADS = 4
MIN_PCT = 1.0       # promoters below this are kept only when they have a pledge
_UNSAFE = re.compile(r"[^A-Za-z0-9._-]")
slug = lambda sym: _UNSAFE.sub("_", sym)          # same rule as build_stock_fin.slug / slugSym() in stock.html

# ---- the only facts ever read from a named row (the PAN tag is deliberately absent) ----------------------------
WANT = {
    "NameOfTheShareholder": "name",
    "NumberOfShares": "shares",
    "NumberOfFullyPaidUpEquityShares": "paid",
    "ShareholdingAsAPercentageOfTotalNumberOfShares": "pct",
    "PledgedOrEncumberedNumberOfShares": "enc_old",          # older format: pledge and other encumbrances in one figure
    "NumberOfSharesEncumbered": "enc",                       # 2025+ format: total = pledge + non-disposal undertaking + other
    "NumberOfSharesEncumberedUnderPledged": "pledged",       # 2025+ format: the pledge alone
    "WhetherACategoryOrMoreThan1PercentageOfShareHolding": "kind",
    "WhetherACategoryOrMoreThan1PercentageOfShareholding": "kind",
    "CategoryOfOtherNonInstitutions": "sub",
    "CategoryOfOtherInstitutions": "sub",
    "CategoryOfOtherIndianShareholders": "sub",
    "CategoryOfOtherForeignShareholders": "sub",
    "TypeOfPromoterShareholding": "ptype",                  # 2025+ format: present on promoter rows only
}

# ---- which table an axis is. First match wins; an axis no rule knows is REPORTED, never silently dropped --------
SKIP_AX = re.compile(r"(?i)SignificantBeneficialOwner|Unclaimed|PersonsInConcert|DisclosureOfNotes|TextBlock")
PROM_AX = [   # promoter & promoter-group tables (Table II of the SEBI format)
    (re.compile(r"(?i)^DetailsSharesHeldByIndividualsOrHUF"), "Promoter: individual / HUF"),
    (re.compile(r"(?i)CentralGovernmentOrStateGovernments"), "Promoter: government"),
    (re.compile(r"(?i)HeldByFinancialInstitutionsOrBanksAxis$|IndianFinancialInstitutionsOrBanks"), "Promoter: bank / institution"),
    (re.compile(r"(?i)OthersIndianShareholders|OtherIndianShareholders"), "Promoter: Indian entity"),
    (re.compile(r"(?i)NonResidentIndividualsOrForeignIndividuals|IndividualsNonResident"), "Promoter: foreign individual"),
    (re.compile(r"(?i)HeldByGovernmentAxis$"), "Promoter: foreign government"),
    (re.compile(r"(?i)HeldByInstitutionsAxis$|HeldByForeignInstitutionsAxis$"), "Promoter: foreign institution"),
    (re.compile(r"(?i)HeldByForeignPortfolioInvestorAxis$"), "Promoter: foreign portfolio investor"),
    (re.compile(r"(?i)OthersForeignShareholders|OtherForeignShareholders|HeldByOthersForeign"), "Promoter: foreign entity"),
]
PUB_AX = [    # public tables (Table III)
    (re.compile(r"(?i)MutualFunds"), "Mutual fund"),
    (re.compile(r"(?i)VentureCapitalFunds"), "Venture capital fund"),
    (re.compile(r"(?i)AlternateInvestmentFunds|AlternativeInvestmentFunds"), "Alternative investment fund"),
    (re.compile(r"(?i)InsuranceCompanies"), "Insurance"),
    (re.compile(r"(?i)ProvidentFundsOrPensionFunds"), "Provident / pension fund"),
    (re.compile(r"(?i)AssetReconstruction"), "Asset reconstruction company"),
    (re.compile(r"(?i)SovereignWealthFunds"), "Sovereign wealth fund"),
    (re.compile(r"(?i)NBFC"), "NBFC"),
    (re.compile(r"(?i)HeldByBanksAxis$|FinancialInstitutionsOrBanks|OtherFinancialInstitutions"), "Bank / financial institution"),
    (re.compile(r"(?i)ForeignDirectInvestment"), "Foreign direct investment"),
    (re.compile(r"(?i)ForeignVentureCapital"), "Foreign venture capital"),
    (re.compile(r"(?i)ForeignPortfolioInvestor"), "Foreign portfolio investor"),
    (re.compile(r"(?i)OverseasDepositories|CustodianOrDRHolder"), "Depository receipts custodian"),
    (re.compile(r"(?i)OtherInstitutionsForeign"), "Foreign institution (other)"),
    (re.compile(r"(?i)OtherInstitutions"), "Institution (other)"),
    (re.compile(r"(?i)PresidentOfIndia|CentralGovernment|StateGovernment|ShareholdingByCompaniesOrBodiesCorporateWhereCentral"), "Government"),
    (re.compile(r"(?i)AssociateCompaniesOrSubsidiaries"), "Associate / subsidiary"),
    (re.compile(r"(?i)DirectorsAnd"), "Director / relative"),
    (re.compile(r"(?i)KeyManagerialPersonnel"), "Key managerial person"),
    (re.compile(r"(?i)RelativesOfPromoters"), "Relative of promoter (public)"),
    (re.compile(r"(?i)TrustsWhereAnyPersonBelongingToPromoter"), "Promoter-linked trust (public)"),
    (re.compile(r"(?i)InvestorEducationAndProtectionFund|IEPF"), "IEPF"),
    (re.compile(r"(?i)IndividualShareholdersHoldingNominalShareCapitalInExcess|InExcessOfRsTwoLakh"), "Individual"),
    (re.compile(r"(?i)IndividualShareholdersHoldingNominalShareCapitalUpTo|UpToRsTwoLakh"), "Individual"),
    (re.compile(r"(?i)NonResidentIndians"), "Non-resident Indian"),
    (re.compile(r"(?i)ForeignNationals"), "Foreign national"),
    (re.compile(r"(?i)ForeignCompanies"), "Foreign company"),
    (re.compile(r"(?i)BodiesCorporate"), "Body corporate"),
    (re.compile(r"(?i)EmployeeBenefits?Trust|EmployeeTrusts"), "Employee trust"),
    (re.compile(r"(?i)OtherNonInstitutions|AnyOther"), "Other"),
]


def classify(axis):
    """-> ('skip'|'prom'|'pub'|None, label)."""
    if SKIP_AX.search(axis): return "skip", ""
    for rx, lab in PROM_AX:
        if rx.search(axis): return "prom", lab
    for rx, lab in PUB_AX:
        if rx.search(axis): return "pub", lab
    return None, axis


_strip = lambda t: t.split("}", 1)[-1]


def _num(s):
    try:
        return float(str(s).strip().replace(",", ""))
    except (TypeError, ValueError):
        return None


PAN_RX = re.compile(r"\b[A-Za-z]{5}[0-9]{4}[A-Za-z]\b")
NO_NAME = "Name not given in the filing"


def clean_name(s):
    """One line, no trailing ' .' (how some filers end a name), and NO PAN-shaped text: a filer can type a PAN into
    the name field (seen: the dummy ZZZZZ9999Z as a whole name), so anything of that shape is removed here."""
    n = re.sub(r"\s+", " ", PAN_RX.sub("", str(s or ""))).strip(" -,/")
    return re.sub(r"\s+\.$", "", n)


def name_key(s):
    """Key that joins one holder across quarters. Case, punctuation and Ltd/Limited spelling are ignored;
    nothing else is - a holder that really renames shows as two rows (a PAN would join them, and is never read)."""
    k = clean_name(s).upper()
    k = re.sub(r"\bLIMITED\b", "LTD", k)
    k = re.sub(r"\bPRIVATE\b", "PVT", k)
    k = re.sub(r"\bAND\b", "&", k)
    return re.sub(r"[^A-Z0-9&]", "", k)


def total_shares(root):
    """Total shares of the company (same read as fetch_shareholding.parse_shares, kept here so this file
    parses offline without that module's network imports)."""
    whole = set()
    for c in root.iter():
        if _strip(c.tag) != "context": continue
        mems, typed = [], False
        for m in c.iter():
            st = _strip(m.tag)
            if st == "explicitMember": mems.append((m.text or "").split(":")[-1].strip())
            elif st == "typedMember": typed = True
        if not typed and mems == ["ShareholdingPatternMember"]: whole.add(c.get("id"))
    best = {}
    for f in root.iter():
        tag = _strip(f.tag)
        if tag not in ("NumberOfShares", "NumberOfFullyPaidUpEquityShares"): continue
        if f.get("contextRef") not in whole: continue
        v = _num(f.text)
        if v and v > 0: best[tag] = int(v)
    return best.get("NumberOfShares") or best.get("NumberOfFullyPaidUpEquityShares")


def parse_named(txt):
    """-> {"total": int|None, "pub": [row], "prom": [row], "unknown": {axis: n}, "warn": [str]}
    row = {"n": name, "c": label, "sh": shares|None, "p": % of the company (2dp)|None, "pl": pledged shares|None}."""
    root = txt if hasattr(txt, "iter") else ET.fromstring(txt)
    ctx = {}
    for c in root.iter():
        if _strip(c.tag) != "context": continue
        for m in c.iter():
            if _strip(m.tag) == "typedMember":
                axis = (m.get("dimension") or "").split(":")[-1]
                val = "".join(x.text or "" for x in m.iter()).strip()
                ctx[c.get("id")] = (axis, val)
                break
    rows = {}
    for f in root.iter():
        cr = f.get("contextRef")
        if cr not in ctx: continue
        k = WANT.get(_strip(f.tag))          # allow-list: nothing else (PAN included) is ever read
        if not k: continue
        rows.setdefault(ctx[cr], {}).setdefault(k, (f.text or "").strip())
    stated = total_shares(root)
    out = {"total": None, "stated": stated, "pub": [], "prom": [], "unknown": {}, "warn": [],
           "newfmt": any("pledged" in r or "enc" in r for r in rows.values())}
    # percent or fraction? A percent filing always has some figure above 1 (a category total); a fraction filing never does.
    mx = 0.0
    for f in root.iter():
        if _strip(f.tag) == "ShareholdingAsAPercentageOfTotalNumberOfShares":
            v = _num(f.text)
            if v is not None and v > mx: mx = v
    frac = 0 < mx <= 1.0001
    built = []
    for (axis, _val), r in rows.items():
        grp, lab = classify(axis)
        if grp == "skip": continue
        raw_name = (r.get("name") or "").strip()
        name = clean_name(raw_name) or (NO_NAME if raw_name else "")
        sh = _num(r.get("shares"))
        if sh is None: sh = _num(r.get("paid"))
        # The row's own promoter mark outranks the table name: the promoter tables carry TypeOfPromoterShareholding
        # (2025+) or the pledged-or-encumbered figure (older), the public tables neither. Table names alone put a
        # promoter bank (SBI in SBI Card, LIC in LIC Housing) among the public rows - found by the promoter-total check.
        if ("ptype" in r or "enc_old" in r) and grp != "prom" and grp != "skip":
            if sh: out["moved"] = out.get("moved", 0) + 1
            grp, lab = "prom", "Promoter"
        if grp is None:
            if sh: out["unknown"][axis] = out["unknown"].get(axis, 0) + 1
            continue
        if (r.get("kind") or "").strip().lower().startswith("category"): continue     # a sub-total, not a holder
        if not name or sh is None or sh <= 0: continue
        pct = _num(r.get("pct"))
        if pct is not None and frac: pct *= 100.0
        en = _num(r.get("enc"))
        if en is None: en = _num(r.get("enc_old"))
        pl = _num(r.get("pledged"))
        sub = clean_name(r.get("sub"))
        if grp == "pub" and sub and lab == "Other": lab = sub
        built.append((grp, {"n": name, "c": lab, "sh": int(sh), "p": pct,
                           "en": (int(en) if en else None), "pl": (int(pl) if pl else None)}))
    # The base the filed percentages are OF, taken from the rows themselves: a row printed as p% of N shares says the
    # base lies between N/(p+0.005)% and N/(p-0.005)%; every row must agree. The filing's own whole-company count is used
    # only when it lies inside that range - it often does not (the % excludes shares held as depository receipts, and
    # some filers put another figure in that slot).
    lo, hi = 0.0, float("inf")
    for _g, r in built:
        if r["p"] and r["p"] > 0.005:
            lo = max(lo, r["sh"] / ((r["p"] + 0.00501) / 100.0))
            hi = min(hi, r["sh"] / ((r["p"] - 0.00501) / 100.0))
    base, bad = None, 0
    if built and lo <= hi and hi != float("inf"):
        base = float(stated) if (stated and lo <= stated <= hi) else (lo + hi) / 2.0
    elif built and hi != float("inf"):
        top = max((r for _g, r in built if r["p"]), key=lambda r: r["p"])        # rows disagree: trust the biggest row
        base = top["sh"] / (top["p"] / 100.0)
        bad = sum(1 for _g, r in built if r["p"] and abs(r["sh"] / base * 100.0 - r["p"]) > 0.011)
    elif stated:
        base = float(stated)
    out["total"] = int(round(base)) if base else None
    for grp, r in built:
        if r["p"] is None and base: r["p"] = r["sh"] / base * 100.0
        r["p"] = None if r["p"] is None else round(r["p"], 2)
        if grp == "pub": r.pop("pl", None); r.pop("en", None)
        out[grp].append(r)
    if bad: out["warn"].append("%d row(s) whose filed %% does not fit one share base" % bad)
    for g in ("pub", "prom"):
        out[g].sort(key=lambda r: (-(r["p"] or 0), r["n"]))
    return out


# ------------------------------------------------------------------ store (the per-stock page file)
def load_stock(sym, out_dir):
    p = os.path.join(out_dir, slug(sym) + ".json")
    if not os.path.exists(p): return {"s": sym, "q": [], "src": {}, "pub": [], "prom": [], "promN": [], "promP": [], "ent": [], "plt": []}
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return {"s": sym, "q": [], "src": {}, "pub": [], "prom": [], "promN": [], "promP": [], "ent": [], "plt": []}


def merge_quarter(doc, qe, sub, xb_name, parsed):
    """Put one parsed filing into a stock's document (replacing that quarter if it was there)."""
    # explode the aligned arrays to {qe: ...}, change one quarter, rebuild
    qs = list(doc.get("q") or [])
    def explode(rows, keys):
        m = {}
        for r in rows:
            for i, q in enumerate(qs):
                if r["p"][i] is None: continue
                m.setdefault(q, []).append({"n": r["n"], "c": r["c"], **{k: (r.get(k) or [None] * len(qs))[i] for k in keys}})
        return m
    pub = explode(doc.get("pub") or [], ("p", "sh"))
    prom = explode(doc.get("prom") or [], ("p", "sh", "en", "pl"))
    promN = dict(zip(qs, doc.get("promN") or []))
    promP = dict(zip(qs, doc.get("promP") or []))
    ent = dict(zip(qs, doc.get("ent") or []))
    plt = dict(zip(qs, doc.get("plt") or []))
    src = dict(doc.get("src") or {})
    pub[qe] = [dict(r) for r in parsed["pub"]]
    all_prom = parsed["prom"]
    prom[qe] = [dict(r) for r in all_prom if (r["p"] or 0) >= MIN_PCT or r.get("en") or r.get("pl")]
    promN[qe] = len(all_prom)
    tot = parsed["total"]
    # from share counts, not the sum of rounded row percentages (52 rows can drift 0.05 that way)
    promP[qe] = (round(sum(r["sh"] for r in all_prom) / tot * 100.0, 2) if tot else round(sum(r["p"] or 0 for r in all_prom), 2)) if all_prom else None
    share = lambda k: (round(sum(r.get(k) or 0 for r in all_prom) / tot * 100.0, 2) if tot else None) if all_prom else None
    ent[qe] = share("en")
    plt[qe] = share("pl") if parsed.get("newfmt") else None      # the older format has no pledge-alone figure
    src[qe] = [sub, xb_name]
    qs = sorted(set(qs) | {qe})[-KEEP:]
    def implode(m, keys):
        order, rows = [], {}
        for q in qs:
            for r in m.get(q, []):
                k = (name_key(r["n"]), r["c"].split(":")[0])
                if k not in rows:
                    rows[k] = {"n": r["n"], "c": r["c"], **{kk: [None] * len(qs) for kk in keys}}
                    order.append(k)
                row = rows[k]
                i = qs.index(q)
                if row["p"][i] is not None:              # two rows of one name in one filing (two folios): add them
                    row["p"][i] = round(row["p"][i] + (r["p"] or 0), 2)
                    row["sh"][i] = (row["sh"][i] or 0) + (r["sh"] or 0)
                    for kk in ("en", "pl"):
                        if kk in keys and (r.get(kk) or row[kk][i]): row[kk][i] = (row[kk][i] or 0) + (r.get(kk) or 0)
                else:
                    for kk in keys: row[kk][i] = r.get(kk)
                row["n"], row["c"] = r["n"], r["c"]       # newest spelling wins
        out = [rows[k] for k in order]
        last = lambda r: next((v for v in reversed(r["p"]) if v is not None), 0)
        newest = lambda r: max(i for i, v in enumerate(r["p"]) if v is not None)
        out.sort(key=lambda r: (-newest(r), -last(r), r["n"]))
        return out
    return {"s": doc["s"], "q": qs, "src": {q: src[q] for q in qs if q in src},
            "pub": implode(pub, ("p", "sh")), "prom": implode(prom, ("p", "sh", "en", "pl")),
            "promN": [promN.get(q) for q in qs], "promP": [promP.get(q) for q in qs],
            "ent": [ent.get(q) for q in qs], "plt": [plt.get(q) for q in qs]}


def save_stock(doc, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    p = os.path.join(out_dir, slug(doc["s"]) + ".json")
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, p)


# ------------------------------------------------------------------ roster
def roster(qes):
    """Point-in-time Nifty 500: every symbol in a roster in force at any of these quarter-ends or today."""
    raw = json.load(open(MEMB, encoding="utf-8"))["Nifty 500"]
    snaps = sorted((s["effectiveDate"], [x for x in s["symbols"] if not str(x).upper().startswith("DUMMY")]) for s in raw)
    days = sorted(set(qes) | {datetime.date.today().isoformat()})
    out = set()
    for d in days:
        cur = None
        for eff, syms in snaps:
            if eff <= d: cur = syms
            else: break
        if cur: out.update(cur)
    lo = min(days)
    for eff, syms in snaps:                      # and every roster that took effect inside the window
        if eff >= lo: out.update(syms)
    return out


# ------------------------------------------------------------------ run
def run(args):
    sys.path.insert(0, HERE)
    import fetch_shareholding as F              # master list + download: one implementation, the CI-proven one
    qes = F.last_qes(args.quarters)
    syms = set(s.strip().upper() for s in args.symbols.split(",") if s.strip()) if args.symbols else roster(qes)
    print("named holders: %d quarter-ends %s..%s, %d symbols" % (len(qes), qes[-1], qes[0], len(syms)), flush=True)
    jar = F.B.nse_jar()
    cache = os.path.expanduser(args.cache) if args.cache else None
    if cache: os.makedirs(cache, exist_ok=True)
    docs = {}
    tot = {"parsed": 0, "same": 0, "err": 0, "nofiling": 0, "empty": 0, "noxbrl": 0}
    unknown, warns, moved = {}, [], []
    for qe in qes:
        recs = F.fetch_master(jar, qe)
        if not recs:
            print("  %s: master returned nothing - quarter skipped this run" % qe, flush=True)
            continue
        best, noxb = {}, set()
        for r in recs:
            sym = str(r.get("symbol") or "").strip().upper()
            sub = F.visible_iso(r)
            xb = str(r.get("xbrl") or "").strip()
            if sym not in syms or not sub: continue
            if not (xb.lower().startswith("http") and xb.lower().endswith(".xml")):
                noxb.add(sym)                   # NSE lists the filing with no XBRL file ("-"): nothing to read
                continue
            cur = best.get(sym)
            if cur is None or sub >= cur[0]: best[sym] = (sub, xb)
        noxb -= set(best)
        tot["nofiling"] += len(syms) - len(best) - len(noxb)
        tot["noxbrl"] += len(noxb)
        if noxb: print("  %s: %d filing(s) NSE lists without an XBRL file: %s" % (qe, len(noxb), " ".join(sorted(noxb))[:300]), flush=True)
        todo = []
        for sym, (sub, xb) in sorted(best.items()):
            doc = docs.get(sym) or load_stock(sym, args.out)
            docs[sym] = doc
            if not args.reparse and (doc.get("src") or {}).get(qe, [None, None])[1] == os.path.basename(xb):
                tot["same"] += 1
                continue
            todo.append((sym, sub, xb))
        print("  %s: %d roster filings, %d to read" % (qe, len(best), len(todo)), flush=True)

        def work(item):
            sym, sub, xb = item
            name = os.path.basename(xb)
            try:
                cp = os.path.join(cache, name) if cache else None
                if cp and os.path.exists(cp) and os.path.getsize(cp) > 500:
                    txt = open(cp, "rb").read()
                else:
                    txt = F.fetch_xbrl(xb, jar)
                    if isinstance(txt, str): txt = txt.encode("utf-8")
                    if cp:
                        with open(cp, "wb") as fh: fh.write(txt)
                    time.sleep(args.pause)
                return sym, sub, name, parse_named(ET.fromstring(txt)), None
            except Exception as e:
                return sym, sub, name, None, repr(e)[:160]

        with ThreadPoolExecutor(max_workers=THREADS) as ex:
            for n, (sym, sub, name, parsed, err) in enumerate(ex.map(work, todo), 1):
                if err:
                    tot["err"] += 1
                    print("    ERR %s %s %s: %s" % (sym, qe, name, err), flush=True)   # never a silent continue
                    continue
                for a, c in parsed["unknown"].items(): unknown[a] = unknown.get(a, 0) + c
                if parsed.get("moved"): moved.append("%s %s (%d)" % (sym, qe, parsed["moved"]))
                for w in parsed["warn"]: warns.append("%s %s: %s" % (sym, qe, w))
                if not parsed["pub"] and not parsed["prom"]: tot["empty"] += 1
                docs[sym] = merge_quarter(docs[sym], qe, sub, name, parsed)
                save_stock(docs[sym], args.out)
                tot["parsed"] += 1
                if n % 100 == 0: print("    %d / %d" % (n, len(todo)), flush=True)
    print("done: %(parsed)d read, %(same)d already held, %(err)d failed, %(empty)d with no named row, "
          "%(noxbrl)d listed without an XBRL file, %(nofiling)d stock-quarters with no filing in the master" % tot, flush=True)
    if unknown:
        print("::warning::named-holder rows on %d table(s) this parser has no rule for (NOT stored): %s"
              % (len(unknown), json.dumps(unknown)[:900]), flush=True)
    if moved:
        print("  %d filing(s) had promoter rows on a table this parser files as public; the row's own promoter mark was used: %s"
              % (len(moved), " ".join(moved)[:600]), flush=True)
    for w in warns[:25]: print("  note: " + w, flush=True)
    if len(warns) > 25: print("  ... and %d more notes" % (len(warns) - 25), flush=True)
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quarters", type=int, default=3)
    ap.add_argument("--symbols", default="")
    ap.add_argument("--out", default=OUT_DIR)
    ap.add_argument("--cache", default="")
    ap.add_argument("--pause", type=float, default=0.25)
    ap.add_argument("--reparse", action="store_true")
    ap.add_argument("--parse", default="", help="print one local XBRL file's named rows and exit")
    a = ap.parse_args()
    if a.parse:
        p = parse_named(ET.parse(a.parse).getroot())
        print("total shares", p["total"], "| unknown tables", p["unknown"], "| notes", p["warn"])
        for g in ("prom", "pub"):
            print("-- %s: %d rows, sum %.2f%%" % (g, len(p[g]), sum(r["p"] or 0 for r in p[g])))
            for r in p[g][:40]: print("   %6.2f  %12d  en=%-10s pl=%-10s %s | %s" % (r["p"] or 0, r["sh"], r.get("en") or "", r.get("pl") or "", r["c"], r["n"][:60]))
        return 0
    return run(a)


if __name__ == "__main__":
    sys.exit(main())
