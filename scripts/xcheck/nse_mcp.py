"""px_nse_mcp — our adjusted price store and split/bonus ledger read against NSE's own free MCP tool (runbook §214c).

Reader A  the live price store (sf-data: NSE bhavcopy closes x our corporate-action ledgers) and corp_actions.json.
Reader B  NSE MCP `nse-bhavcopy` (https://mcp.nseindia.in/bhavcopy/cm/mcp): `get_stock_history` RAW closes and
          `get_corporate_actions` ex-dates + NSE's own adjustment factor. Rolling 5-year window, no key.

What is compared, per sampled stock (point-in-time Nifty 500 members only, a date counts only while a member):
  factor  every split/bonus ex-date in our ledger or in NSE's list inside the tool's window: same date, same factor.
  price   every session in about a month around each corporate action plus the latest month:
          our adjusted close == NSE raw close x the product of OUR factors for later events.

Paced and small on purpose (user 2026-12-23: private checking only): XCHECK_MCP_N stocks a night (default 20), one
call every XCHECK_MCP_PACE seconds (default 2), least-recently-checked first, so the whole roster turns over in about
a month. Results are kept per stock in the report's own `state` (read back from docs/xcheck.json), so a finding stays
listed until that stock is read again. NSE's price figures are never written to the report: a finding carries OUR
close, the date and the ratio only.

Traps measured on the first 133-stock run (2026-12-23, runbook §214c):
  - the tool returns ONE row per symbol-date and it can be a bond series (N3..NI: PFC, RECLTD) or a block-deal row
    (BL: KIMS 28-Aug-2024) instead of the share. Such rows are counted in a note and never compared.
  - it has no bar for the Saturday sessions of 20-Jan-2024, 2-Mar-2024, 18-May-2024 and 1-Feb-2025 (the bhavcopy
    files have them): TOOL_MISSING. A weekend session not listed there stays OPEN until its file is read.
  - history before a rename needs the OLD ticker (IIFLWAM, MOTHERSUMI, HEG ...); the action list works on the new one.
  - demergers and rights carry NSE factor 1.0 (no adjustment); ours are applied, so prices are rebuilt with OUR factors.
A disagreement is a CANDIDATE: read that day's bhavcopy file (or the action's notice) before any verdict or heal."""
import datetime, hashlib, json, os, time, urllib.request
from . import common as C
from .px_nse_yahoo import _events

URL = "https://mcp.nseindia.in/bhavcopy/cm/mcp"
HDR = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream", "User-Agent": "mcp-client/1.0"}
SHARE_SERIES = {"EQ", "BE", "BZ", "SM", "ST", "SZ"}
# sessions the tool does not carry although the exchange traded: {ymd: what was read}
TOOL_MISSING = {
    20250201: "Budget-day Saturday session: in sec_bhavdata_full_01022025.csv (DATE1 01-Feb-2025) and equal to ours on "
              "4 cells read 2026-12-23; the tool has no bar",
    20240302: "Special Saturday session: sec_bhavdata_full_02032024.csv has DATE1 02-Mar-2024 (AARTIDRUGS 505.30 = ours, "
              "RELIANCE 2982.15); the tool answers that date with the 1-Mar close (read 2026-12-23)",
    20240120: "Saturday session: sec_bhavdata_full_20012024.csv has DATE1 20-Jan-2024 (RELIANCE 2713.30); the tool "
              "answers that date with another figure, 2734.90 (read 2026-12-23)",
    20240518: "Special Saturday session: sec_bhavdata_full_18052024.csv has DATE1 18-May-2024 (RELIANCE 2869.65); the "
              "tool answers that date with another figure, 2871.40 (read 2026-12-23)"}
MAX_WINDOWS = 6


class Mcp:
    """Minimal JSON-RPC client for the tool: paced, optional on-disk cache for local reruns (XCHECK_MCP_CACHE=1)."""

    def __init__(self):
        self.pace = float(os.environ.get("XCHECK_MCP_PACE") or 2.0)
        self.sid = None; self.last = 0.0; self.n = 0; self.calls = 0
        self.cache = os.path.join(C.CACHE, "nse_mcp", datetime.date.today().isoformat()) if os.environ.get("XCHECK_MCP_CACHE") else None
        if self.cache: os.makedirs(self.cache, exist_ok=True)

    def _post(self, body):
        w = self.pace - (time.time() - self.last)
        if w > 0: time.sleep(w)
        h = dict(HDR)
        if self.sid: h["Mcp-Session-Id"] = self.sid
        try:
            r = urllib.request.urlopen(urllib.request.Request(URL, json.dumps(body).encode(), h), timeout=60)
        finally:
            self.last = time.time()
        self.sid = r.headers.get("Mcp-Session-Id") or self.sid
        t = r.read().decode("utf-8", "replace")
        if not t.lstrip().startswith("{"):                       # an event stream: keep the data lines
            t = "\n".join(l[5:].strip() for l in t.splitlines() if l.startswith("data:"))
        return json.loads(t) if t.strip() else None

    def init(self):
        self._post({"jsonrpc": "2.0", "id": 0, "method": "initialize", "params": {
            "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "xcheck", "version": "1"}}})
        try: self._post({"jsonrpc": "2.0", "method": "notifications/initialized"})
        except Exception: pass

    def call(self, name, args):
        """The tool's JSON payload ({} with "_err" when it answers with an error or with text that is not JSON)."""
        p = None
        if self.cache:
            p = os.path.join(self.cache, "%s_%s.json" % (name, hashlib.md5(json.dumps(args, sort_keys=True).encode()).hexdigest()[:16]))
            if os.path.exists(p): return json.load(open(p, encoding="utf-8"))
        self.n += 1; self.calls += 1
        r = self._post({"jsonrpc": "2.0", "id": self.n, "method": "tools/call", "params": {"name": name, "arguments": args}})
        out = _payload(r)
        if p: json.dump(out, open(p, "w", encoding="utf-8"))
        return out


def _payload(r):
    if not r or "error" in r or "result" not in r: return {"_err": json.dumps(r)[:200]}
    res = r["result"]
    if res.get("structuredContent") is not None: return res["structuredContent"]
    txt = "".join(c.get("text", "") for c in res.get("content") or [])
    try:
        v = json.loads(txt)
        return v if isinstance(v, dict) else {"_err": txt[:200]}
    except ValueError:
        return {"_err": txt[:200]}


def _iso(d):
    return "%04d-%02d-%02d" % (d // 10000, d // 100 % 100, d % 100)


def _ymd(s):
    return int(s[:4]) * 10000 + int(s[5:7]) * 100 + int(s[8:10])


def close_enough(a, b):
    """Our adjusted close vs raw x our factors: one paisa, or 0.02 % (the store's applied demerger factor differs from
    the ledger's 4-decimal figure at the 5th decimal — SAREGAMA / BEML / HEGAM, at most 0.0096 % on 89 cells)."""
    return abs(a - b) <= max(0.011, 0.0002 * abs(b))


def cum_factor(evs, d):
    """Product of OUR ledger factors for events with ex-date after ymd `d` (what the store applies to a bar on d)."""
    f = 1.0
    for ex, lst in (evs or {}).items():
        if ex > d:
            for _, x in lst:
                if x: f *= float(x)
    return f


def nse_factors(actions):
    """{ymd: (factor product, purposes)} for NSE's SPLIT / BONUS rows (a same-day split + bonus is one event)."""
    out = {}
    for a in actions or []:
        if a.get("actionType") not in ("SPLIT", "BONUS") or not a.get("exDate"): continue
        d = _ymd(a["exDate"]); f, p = out.get(d, (1.0, []))
        out[d] = (f * float(a.get("adjustmentFactor") or 1.0), p + [(a.get("purpose") or "")[:60]])
    return out


def compare_stock(sym, evs, store, rows, actions, lo, hi, member=None):
    """Pure comparison for one stock. store = {ymd: adjusted close}; rows = the tool's history rows (any series);
    actions = the tool's action list or None when it could not be read; lo..hi = ymd bounds of what may be judged.
    -> (compared, agree, findings, wrong_series_rows)."""
    member = member or (lambda s, d: True)
    cmpd = ok = wrong = 0; F = []
    if actions is not None:
        nf = nse_factors(actions); of = {}
        for ex, lst in (evs or {}).items():
            f = 1.0; hit = False
            for k, x in lst:
                if k == "split/bonus" and x: f *= float(x); hit = True
            if hit: of[ex] = f
        for d in sorted(set(nf) | set(of)):
            if d <= lo or d > hi or not member(sym, d): continue
            cmpd += 1; o = of.get(d); n = nf.get(d, (None, []))[0]
            if o and n and abs(o / n - 1) < 0.001: ok += 1; continue
            F.append(dict(key="%s|factor|%d" % (sym, d), sym=sym, shape="factor", date_from=_iso(d), date_to=_iso(d), n=1,
                          ours=o, nse=round(n, 6) if n else None, what="; ".join(nf.get(d, (None, []))[1]) or "only in our ledger",
                          weight=100.0))
    seen = {}
    for r in rows:
        try: d = _ymd(r["date"]); c = float(r["close"])
        except (KeyError, TypeError, ValueError): continue
        if (r.get("series") or "").strip() not in SHARE_SERIES:
            wrong += 1; seen.setdefault(d, None); continue
        seen[d] = c
    bad = []; only_nse = []
    for d in sorted(seen):
        if d <= lo or d > hi or not member(sym, d): continue
        c = seen[d]
        if c is None: continue
        a = store.get(d)
        if a is None: only_nse.append(d); continue
        cmpd += 1; exp = c * cum_factor(evs, d)
        if close_enough(a, exp): ok += 1
        else: bad.append((d, a, a / exp if exp else 0.0))
    if bad:
        w = max(bad, key=lambda x: abs(x[2] - 1))
        F.append(dict(key="%s|price|%d" % (sym, bad[0][0]), sym=sym, shape="price", date_from=_iso(bad[0][0]), date_to=_iso(bad[-1][0]),
                      n=len(bad), worst=_iso(w[0]), a=round(w[1], 2), ratio=round(w[2], 5), weight=round(abs(w[2] - 1) * 100, 4)))
    if only_nse:
        F.append(dict(key="%s|only_nse|%d" % (sym, only_nse[0]), sym=sym, shape="bar only in NSE", date_from=_iso(only_nse[0]),
                      date_to=_iso(only_nse[-1]), n=len(only_nse), weight=50.0))
    return cmpd, ok, F, wrong


def only_ours(sym, store, rows_by_window, lo, hi, member=None):
    """Sessions our store has inside a window the tool answered for, that the tool did not return."""
    member = member or (lambda s, d: True)
    miss = []
    for w0, w1, dates in rows_by_window:
        for d in store:
            if w0 <= d <= w1 and lo < d <= hi and d not in dates and member(sym, d): miss.append(d)
    miss = sorted(set(miss))
    if not miss: return []
    f = dict(key="%s|only_ours|%d" % (sym, miss[0]), sym=sym, shape="bar only in ours", date_from=_iso(miss[0]), date_to=_iso(miss[-1]),
             n=len(miss), a=round(store[miss[0]], 2), weight=40.0)
    if all(d in TOOL_MISSING for d in miss): f["explained"] = TOOL_MISSING[miss[0]]
    return [f]


def pick(universe, state, n):
    """Least-recently-checked first (never-checked before everything), ties by symbol."""
    return sorted(universe, key=lambda s: ((state.get(s) or {}).get("on") or "", s))[:max(0, n)]


class PxNseMcp(C.Check):
    id = "px_nse_mcp"
    title = "Prices and split/bonus factors: our store vs NSE's own free tool (rotating sample)"
    domain = "Prices"
    reader_a = "live price store (sf-data, adjusted) + corp_actions.json"
    reader_b = "NSE MCP nse-bhavcopy: raw closes x our factors, and NSE's split/bonus ex-dates and factors"
    scope = "point-in-time Nifty 500 members, last 5 years: about a month around each corporate action + the latest month"
    tolerance = "price within 1 paisa or 0.02 %; factor within 0.1 % on the same ex-date"
    explained_label = "Tool gap"

    def __init__(self):
        super().__init__(); self.state = {}; self.universe = []

    # -- state kept between nights inside the report itself --------------------------------------------------------------
    def _load_state(self):
        p = os.environ.get("XCHECK_MCP_STATE") or os.path.join(C.DOCS, "xcheck.json")
        try: st = ((C.jload(p).get("checks") or {}).get(self.id) or {}).get("state") or {}
        except (OSError, ValueError): st = {}
        return st if isinstance(st, dict) else {}

    def run(self):
        today = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=5, minutes=30)
        tday = today.date(); self.state = self._load_state()
        m = Mcp()
        try:
            m.init(); cs = m.call("get_cache_status", {})
            lo = _ymd(cs["cache_from"]); tool_to = _ymd(cs["cache_to"])
        except Exception as e:
            self.note("NSE tool unreachable tonight (%s) — showing the last readings" % str(e)[:80]); self._totals(); return
        snaps = C.n500(); members = set()
        for i, (d, s) in enumerate(snaps):
            nxt = snaps[i + 1][0] if i + 1 < len(snaps) else 99999999
            if nxt > lo: members |= set(x for x in s if not x.startswith("DUMMY"))
        n = int(os.environ.get("XCHECK_MCP_N") or 20)
        only = [x for x in (os.environ.get("XCHECK_MCP_ONLY") or "").split(",") if x]
        todo = only or pick(sorted(members), self.state, n)
        evs_all = _events(); closes = C.sf_closes(set(todo))
        end = max((a[0][-1] for a in closes.values() if len(a[0])), default=0)
        hi = min(end, tool_to)                               # never judge a session one side has not published yet
        rm = {}
        try:
            for o, nw in C.jload(os.path.join(C.HERE, "_rename_map.json")).items(): rm.setdefault(nw, []).append(o)
        except (OSError, ValueError, AttributeError): pass
        wrong_rows = 0; done = 0; skipped = []
        for sym in todo:
            if sym not in closes: skipped.append(sym); self.state[sym] = dict(on=tday.isoformat(), cmp=0, ok=0, f=[], skip="not in the price store"); continue
            try:
                r = self._one(m, sym, evs_all.get(sym) or {}, dict(zip(closes[sym][0], closes[sym][1])), rm.get(sym) or [], lo, hi, tday)
            except Exception as e:
                self.note("stopped at %s after %d stocks: %s" % (sym, done, str(e)[:80])); break
            wrong_rows += r.pop("wrong"); self.state[sym] = r; done += 1
        for s in list(self.state):
            if s not in members: del self.state[s]
        self.universe = sorted(members)
        self.note("%d stocks read tonight in %d calls; %d of %d roster stocks read so far" % (
            done, m.calls, sum(1 for s in members if s in self.state), len(members)))
        if wrong_rows: self.note("%d rows tonight were a bond or block-deal series for the share's ticker — not compared" % wrong_rows)
        if skipped: self.note("not in the price store: " + ", ".join(skipped[:8]))
        self._totals()

    def _one(self, m, sym, evs, store, old, lo, hi, tday):
        ca = m.call("get_corporate_actions", {"symbol": sym}); acts = ca.get("actions") if "_err" not in ca else None
        if acts is None:
            for o in old:
                ca = m.call("get_corporate_actions", {"symbol": o})
                if "_err" not in ca: acts = ca.get("actions"); break
        exs = set(d for d in evs if lo < d <= hi) | set(d for d in nse_factors(acts) if lo < d <= hi)
        exs = set(d for d in exs if C.member(sym, d))            # a window is only worth a call while it was a member
        ends = []
        if C.member(sym, hi): ends.append(tday.isoformat())      # the latest month
        else:                                                    # a past member: the last month of its membership
            out = [b for a, b in C.member_spans(sym) if b and lo < b <= hi]
            if out: ends.append((C.day(max(out)) - datetime.timedelta(days=1)).isoformat())
        for d in sorted(exs, reverse=True)[:MAX_WINDOWS - 1]:
            e = C.day(d) + datetime.timedelta(days=12)
            ends.append(min(e, tday).isoformat())
        rows = []; wins = []
        for e in ends:
            h = {}
            for s in [sym] + old:
                h = m.call("get_stock_history", {"symbol": s, "months": 1, "endDate": e})
                if h.get("data"): break
            data = h.get("data") or []
            if not data or not h.get("from_date") or not h.get("to_date"): continue
            rows += data; wins.append((_ymd(h["from_date"]), _ymd(h["to_date"]), set(_ymd(x["date"]) for x in data if x.get("date"))))
        cmpd, ok, F, wrong = compare_stock(sym, evs, store, rows, acts, lo, hi, C.member)
        F += only_ours(sym, store, wins, lo, hi, C.member)
        r = dict(on=tday.isoformat(), cmp=cmpd, ok=ok, f=F, wrong=wrong)
        if acts is None: r["skip"] = "action list unreadable"
        if not wins: r["skip"] = "no history returned"
        return r

    def _totals(self):
        self.compared = self.agree = 0; self.findings = []
        for sym, st in sorted(self.state.items()):
            self.compared += st.get("cmp") or 0; self.agree += st.get("ok") or 0
            for f in st.get("f") or []:
                f = dict(f); f["read_on"] = st.get("on"); self.findings.append(f)
        ons = sorted(st.get("on") or "" for st in self.state.values())
        if ons: self.note("readings dated %s to %s" % (ons[0], ons[-1]))

    def report(self, accept):
        r = super().report(accept); r["state"] = self.state
        return r
