#!/usr/bin/env python3
"""Extra ratios for the Stock Screener, computed ONLY from this site's own stores (runbook §214j).

The screener's base file (stock-screener/dataset.json) is built from Screener.in in another repo and carries 14 working
ratios. NSE's Market Lens presets need ratios it lacks (returns, EPS, volume, promoter holding, moving averages,
volatility, VWAP, all-time high/low). This script computes those from:

  price store   SF_BIN / docs/sf_stock_data.bin   split/bonus-adjusted bars: d, c, h, l, v, vw   (no dividend adjustment)
  profit        docs/sf_fundamentals.json          rows [qe, pat_std, ann, pat_con, ann] in Rs crore
  share count   docs/stock_data.bin meta           market cap / the price it was taken at = shares NOW (the same market cap
                                                   the stock page's P/E uses, so close / eps_ttm equals that P/E);
                scripts/shares_outstanding.json    fallback only: the quarter-end count is STALE after a bonus or split
                                                   (TECHM, BOSCHLTD, CHOICEIN Dec-2026: EPS came out 2x-20x too high)
  shareholding  scripts/shp_history.json           {sym: {qe: [promoter %, ...]}}
  roster        scripts/indices_history.json       the two newest Nifty 500 snapshots

and writes docs/screener_extra.json = {generated, asof, metrics:[{key,label,unit,group,help}], stocks:{SYM:{key:value}}}.
The screener pages merge it into the base file by symbol (docs/screener-extra.js).

Definitions (each one is printed on the page as the ratio's help text):
  close        last close in the store, if the stock traded within STALE_DAYS of the store's last day
  ret_1m/1y/3y/5y   % change of the close against the last bar on or before the same calendar date 1 month / 1 / 3 / 5
               years earlier (total, not annualised). None when that bar is more than GAP_DAYS older than the target.
  ret_ytd      % change against the last bar of the previous calendar year
  vol_lakh     shares traded in the latest session, in lakh
  vwap         the latest session's volume-weighted average price
  dma20/50/200 mean of the last 20 / 50 / 200 closes (None with fewer bars)
  volat_d      standard deviation of the daily % change over the last VOL_WIN sessions (None under VOL_MIN)
  volat_a      volat_d x sqrt(250)
  hi52 / lo52  highest intraday high / lowest intraday low of the last 365 calendar days (today included)
  ath / atl    highest high / lowest low of every bar the store holds
  promoter_pct promoter and promoter-group holding in the latest shareholding filing we hold
  nonprom_pct  100 - promoter_pct   (NOT the filing's "public" line: it also contains any non-promoter non-public holding)
  np_ttm_cr    owners' net profit of the last 4 CONTIGUOUS quarters, Rs crore — the same rule as the stock page's P/E
               (build_stock_slices.pat_ttm): consolidated when stored, else standalone; None when a quarter is missing
  eps_ttm      np_ttm_cr x 1e7 / shares now  (computed, not the filing's printed EPS)

Stateless: every run recomputes everything. Run: python3 scripts/build_screener_extra.py [--out FILE] [--only SYM,SYM]
"""
import argparse, bisect, datetime, gzip, json, math, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
DOCS = os.path.join(ROOT, "docs")
BIN = os.environ.get("SF_BIN") or os.path.join(DOCS, "sf_stock_data.bin")
CORE_BIN = os.environ.get("CORE_BIN") or os.path.join(DOCS, "stock_data.bin")
OUT = os.path.join(DOCS, "screener_extra.json")

STALE_DAYS = 10      # a stock whose last bar is older than this (vs the store's last day) gets no price ratios
GAP_DAYS = 10        # a return's base bar may sit at most this many days before its target date
VOL_WIN, VOL_MIN = 250, 60

G_PX, G_OWN, G_EARN = "Price & momentum · own data", "Ownership · own data", "Earnings · own data"
METRICS = [
    ("close", "Close Price", "₹", G_PX, "Last close in this site's price store."),
    ("ret_1m", "Return over 1 month", "%", G_PX, "Change in the close against the same date one month earlier. Adjusted for splits and bonuses, not dividends."),
    ("ret_ytd", "Return year to date", "%", G_PX, "Change in the close against the last session of the previous calendar year."),
    ("ret_1y", "Return over 1 year", "%", G_PX, "Change in the close against the same date one year earlier."),
    ("ret_3y", "Return over 3 years", "%", G_PX, "Total change over three years, not annualised."),
    ("ret_5y", "Return over 5 years", "%", G_PX, "Total change over five years, not annualised."),
    ("vol_lakh", "Volume (latest day)", "lakh", G_PX, "Shares traded in the latest session, in lakh."),
    ("vwap", "VWAP (latest day)", "₹", G_PX, "The latest session's average traded price, weighted by volume."),
    ("dma20", "20-day average", "₹", G_PX, "Average of the last 20 closes."),
    ("dma50", "50-day average", "₹", G_PX, "Average of the last 50 closes."),
    ("dma200", "200-day average", "₹", G_PX, "Average of the last 200 closes."),
    ("volat_d", "Daily volatility", "%", G_PX, "Standard deviation of the daily % change over the last 250 sessions."),
    ("volat_a", "Annualised volatility", "%", G_PX, "Daily volatility × √250."),
    ("hi52", "52-week high", "₹", G_PX, "Highest intraday high of the last 365 days."),
    ("lo52", "52-week low", "₹", G_PX, "Lowest intraday low of the last 365 days."),
    ("ath", "All-time high", "₹", G_PX, "Highest high in this site's price history (from 1996 or listing)."),
    ("atl", "All-time low", "₹", G_PX, "Lowest low in this site's price history (from 1996 or listing)."),
    ("promoter_pct", "Promoter holding", "%", G_OWN, "Promoter and promoter-group holding in the latest shareholding filing."),
    ("nonprom_pct", "Non-promoter holding", "%", G_OWN, "100 minus promoter holding. Close to, but not the same as, the filing's public line."),
    ("np_ttm_cr", "Net profit (last 4 quarters)", "₹ cr", G_EARN, "Owners' net profit of the last four quarters in a row, consolidated when the company files it."),
    ("eps_ttm", "EPS (last 4 quarters)", "₹", G_EARN, "Net profit of the last four quarters divided by the latest share count. Computed here, not the filing's printed EPS."),
]


def jload(path, what):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception as ex:
        print("::warning::%s not readable (%s): its ratios are left out" % (what, ex), flush=True)
        return {}


def _qi(qe):
    """Quarter index of a yyyymmdd quarter-end (same as build_stock_slices._qi)."""
    return (qe // 10000) * 4 + ((qe // 100) % 100 - 1) // 3


def pat_ttm(fund, alias, sym):
    """Same rule as build_stock_slices.build_peer_stats.pat_ttm — keep the two in step."""
    f = fund.get(sym) or (fund.get(alias.get(sym)) if alias.get(sym) else None)
    if not f or len(f) < 4:
        return None
    rows = f[-4:]
    for i in range(1, 4):
        if _qi(rows[i][0]) != _qi(rows[i - 1][0]) + 1:
            return None
    tot = 0.0
    for r in rows:
        v = r[3] if r[3] is not None else r[1]
        if v is None:
            return None
        tot += v
    return tot


def _dt(n):
    return datetime.date(n // 10000, n // 100 % 100, n % 100)


def _ymd(d):
    return d.year * 10000 + d.month * 100 + d.day


def _back(end, years=0, months=0):
    """Same calendar date `years`/`months` earlier (29 Feb and month-ends clamp to the month's last day)."""
    y, m = end.year - years, end.month - months
    while m <= 0:
        y, m = y - 1, m + 12
    day = end.day
    while True:
        try:
            return datetime.date(y, m, day)
        except ValueError:
            day -= 1


def price_ratios(o, end):
    """Ratios from one stock's bars. `end` = the store's last day (date). {} when the stock has not traded lately."""
    ds, cs = o.get("d") or (), o.get("c") or ()
    hs, ls, vs, vws = o.get("h") or (), o.get("l") or (), o.get("v") or (), o.get("vw") or ()
    idx = [i for i in range(len(ds)) if cs[i] and cs[i] > 0]
    if not idx:
        return {}
    last = idx[-1]
    if (end - _dt(ds[last])).days > STALE_DAYS:
        return {}
    d = [ds[i] for i in idx]
    c = [cs[i] for i in idx]
    close, out = c[-1], {}
    out["close"] = close
    last_day = _dt(d[-1])

    def ret_from(target):
        j = bisect.bisect_right(d, _ymd(target)) - 1
        if j < 0 or j == len(d) - 1 or (target - _dt(d[j])).days > GAP_DAYS:
            return None
        return (close / c[j] - 1) * 100

    out["ret_1m"] = ret_from(_back(last_day, months=1))
    out["ret_ytd"] = ret_from(datetime.date(last_day.year - 1, 12, 31))
    out["ret_1y"] = ret_from(_back(last_day, years=1))
    out["ret_3y"] = ret_from(_back(last_day, years=3))
    out["ret_5y"] = ret_from(_back(last_day, years=5))
    if last < len(vs) and vs[last]:
        out["vol_lakh"] = vs[last] / 1e5
    if last < len(vws) and vws[last] and vws[last] > 0:
        out["vwap"] = vws[last]
    for n in (20, 50, 200):
        if len(c) >= n:
            out["dma%d" % n] = sum(c[-n:]) / n
    rets = [(c[k] / c[k - 1] - 1) * 100 for k in range(max(1, len(c) - VOL_WIN), len(c))]
    if len(rets) >= VOL_MIN:
        mu = sum(rets) / len(rets)
        sd = math.sqrt(sum((x - mu) ** 2 for x in rets) / (len(rets) - 1))
        out["volat_d"], out["volat_a"] = sd, sd * math.sqrt(250)
    lo_day = _ymd(last_day - datetime.timedelta(days=365))
    hi52 = lo52 = ath = atl = None
    for i in idx:
        h = hs[i] if i < len(hs) and hs[i] and hs[i] > 0 else cs[i]
        l = ls[i] if i < len(ls) and ls[i] and ls[i] > 0 else cs[i]
        if ath is None or h > ath: ath = h
        if atl is None or l < atl: atl = l
        if ds[i] >= lo_day:
            if hi52 is None or h > hi52: hi52 = h
            if lo52 is None or l < lo52: lo52 = l
    out.update(hi52=hi52, lo52=lo52, ath=ath, atl=atl)
    return out


def roster():
    raw = jload(os.path.join(HERE, "indices_history.json"), "index membership").get("Nifty 500") or []
    snaps = sorted(raw, key=lambda s: s["effectiveDate"])[-2:]
    return sorted({x for s in snaps for x in s["symbols"] if not str(x).upper().startswith("DUMMY")})


def build(only=None):
    if not os.path.exists(BIN):
        sys.exit("ABORT: %s missing" % BIN)
    D = json.loads(gzip.decompress(open(BIN, "rb").read()))
    data, end_iso = D["data"], D["end"]
    last_bars = sorted(o["d"][-1] for o in data.values() if o.get("d"))
    end = _dt(last_bars[len(last_bars) // 2])            # the day most stocks last traded (the store's `end` can be a holiday)
    fund = jload(os.path.join(DOCS, "sf_fundamentals.json"), "profit store")
    alias = jload(os.path.join(HERE, "_rename_map.json"), "rename map")
    shares = jload(os.path.join(HERE, "shares_outstanding.json"), "share counts")
    try:
        core = json.loads(gzip.decompress(open(CORE_BIN, "rb").read())).get("meta") or {}
    except Exception as ex:
        print("::warning::%s not readable (%s): EPS falls back to quarter-end share counts" % (CORE_BIN, ex), flush=True)
        core = {}
    shp = jload(os.path.join(HERE, "shp_history.json"), "shareholding")
    syms = only or roster()
    stocks, miss = {}, {"price": [], "profit": [], "shares": [], "shp": []}
    for sym in syms:
        row = {}
        o = data.get(sym) or (data.get(alias.get(sym)) if alias.get(sym) else None)
        pr = price_ratios(o, end) if o else {}
        if not pr: miss["price"].append(sym)
        row.update(pr)
        h = shp.get(sym) or (shp.get(alias.get(sym)) if alias.get(sym) else None)
        if h:
            qe = max(h)
            p = h[qe][0]
            if isinstance(p, (int, float)) and 0 <= p <= 100:
                row["promoter_pct"], row["nonprom_pct"] = p, 100 - p
        if "promoter_pct" not in row: miss["shp"].append(sym)
        pt = pat_ttm(fund, alias, sym)
        if pt is None: miss["profit"].append(sym)
        else:
            row["np_ttm_cr"] = pt
            cm = core.get(sym + ".NS") or core.get(sym) or {}
            n = None
            if cm.get("mcap") and cm.get("latest") and cm["mcap"] > 0 and cm["latest"] > 0:
                n = cm["mcap"] * 1e7 / cm["latest"]
            else:
                rec = shares.get(sym) or (shares.get(alias.get(sym)) if alias.get(sym) else None)
                n = (rec or [None])[0]
                if n: miss.setdefault("current market cap (quarter-end share count used)", []).append(sym)
            if n and n > 0: row["eps_ttm"] = pt * 1e7 / n
            else: miss["shares"].append(sym)
        row = {k: round(v, 2) for k, v in row.items() if isinstance(v, (int, float)) and math.isfinite(v)}
        if row: stocks[sym] = row
    for what, lst in miss.items():
        if lst: print("  no %s for %d: %s" % (what, len(lst), " ".join(lst[:25]) + (" …" if len(lst) > 25 else "")), flush=True)
    return {"generated": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "asof": end.isoformat(), "store_end": end_iso, "source": "own stores (runbook 214j)",
            "metrics": [{"key": k, "label": lb, "unit": u, "group": g, "help": hp} for k, lb, u, g, hp in METRICS],
            "stocks": stocks}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=OUT)
    ap.add_argument("--only", default="")
    a = ap.parse_args()
    doc = build([s.strip() for s in a.only.split(",") if s.strip()] or None)
    n = len(doc["stocks"])
    if not a.only and n < 400:
        sys.exit("ABORT: only %d stocks got a ratio — refusing to write a shrunken file" % n)
    # stable output: the same inputs write the same bytes apart from `generated`
    old = None
    try: old = json.load(open(a.out, encoding="utf-8"))
    except Exception: pass
    if old and {k: v for k, v in old.items() if k != "generated"} == {k: v for k, v in doc.items() if k != "generated"}:
        print("screener extra: unchanged (%d stocks, as of %s)" % (n, doc["asof"]))
        return
    tmp = a.out + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    os.replace(tmp, a.out)
    cov = {k: sum(1 for r in doc["stocks"].values() if k in r) for k, *_ in METRICS}
    print("screener extra: %d stocks, as of %s -> %s" % (n, doc["asof"], a.out))
    print("  coverage: " + ", ".join("%s %d" % kv for kv in cov.items()))


if __name__ == "__main__":
    main()
