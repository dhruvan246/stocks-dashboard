# -*- coding: utf-8 -*-
"""
Daily MARKET WRAP for market-wrap.html — one compact record per trading day, last 30 sessions.

Output: docs/market_wrap.json (minified)
  { "updated": "YYYY-MM-DD" (the price store's last day), "source": "...", "n": universe label,
    "days": [ newest first:
      { "d": "YYYY-MM-DD", "prev": "YYYY-MM-DD" (previous session in the store),
        "idx": [[key, name, close, pct, gapPct, high, low], ...]   headline indices (None where no bar that day)
        "vix": [close, pct] | None,
        "sec": [[name, pct], ...]            every sectoral index that has a bar, best first
        "br":  {"n","adv","dec","unch","hi","lo","n52","a200","n200"}   point-in-time Nifty 500
        "up":  [[sym, name, close, pct], ...]            top 5 gainers among members
        "dn":  [[sym, name, close, pct], ...]            top 5 losers
        "act": [[sym, name, close, pct, turnoverCr], ...] top 5 by rupee turnover
        "hiL": [[sym, name, close, pct], ...]            members at a new 52-week closing high (max 20, by pct)
        "loL": [[sym, name, close, pct], ...]            members at a new 52-week closing low
        "fii": [fiiNetCr, diiNetCr] | None } ] }

EVERYTHING HERE IS OUR OWN DATA — nothing from NSE's free MCP tool (user decision 2026-12-23: that tool is
for private checking only). Inputs:
  - docs/sf_stock_data.bin (SF_BIN=…): adjusted closes, turnover (lakh), names.
  - scripts/indices_history.json ["Nifty 500"]: point-in-time membership, nearest-prior snapshot per date.
  - docs/idx_ohlc/<INDEX>.json: daily open/high/low/close of each index (x100 ints, d0 + day gaps).
  - docs/indices.json: which index keys are "sectoral" and their display names.
  - docs/fii_dii.json: provisional FII/DII cash net (₹ cr).

CONVENTIONS (identical to build_market_breadth.py, so the counts equal docs/market_breadth.json):
  - a member counts on a date only if it was a member that day AND has a bar that day;
  - move = close vs the stock's OWN previous observed close (flat = unchanged);
  - new 52-week high = close >= max close of its trailing 252 observations incl. today (>=252 obs needed);
  - above 200-DMA = close > mean of its trailing 200 observations incl. today (>=200 obs needed);
  - observations are counted from the store's `dailyFrom`.
Opening gap of an index = its open vs its previous session's close.

A date with fewer than MIN_OBS member bars is not written (glitch day). The script REFUSES to write a file
with no days, and exits non-zero — the workflow step is non-fatal, the old file stays.

Run:  python3 -X utf8 scripts/build_market_wrap.py
      SF_BIN=/path/to/fresh.bin python3 -X utf8 scripts/build_market_wrap.py [--days 30] [--out path]
"""
import os, sys, json, gzip, argparse
from bisect import bisect_right
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
DOCS = os.path.join(ROOT, "docs")
BIN = os.environ.get("SF_BIN") or os.path.join(DOCS, "sf_stock_data.bin")
MEMB = os.path.join(HERE, "indices_history.json")
OUT = os.path.join(DOCS, "market_wrap.json")

HEAD = ["NIFTY 50", "NIFTY 500", "NIFTY BANK", "NIFTY MIDCAP 100", "NIFTY SMLCAP 100"]
HEAD_NAMES = {"NIFTY 50": "Nifty 50", "NIFTY 500": "Nifty 500", "NIFTY BANK": "Nifty Bank",
              "NIFTY MIDCAP 100": "Nifty Midcap 100", "NIFTY SMLCAP 100": "Nifty Smallcap 100"}
VIX = "INDIA VIX"
DMA_WIN, HL_WIN = 200, 252
MIN_OBS = 50         # same glitch-day floor as build_market_breadth.py
TOP_N, LIST_N = 5, 20


def iso(n):
    s = str(n)
    return "%s-%s-%s" % (s[:4], s[4:6], s[6:])


def r2(v):
    return None if v is None else round(v, 2)


def load_index_files():
    """key -> {iso date: (o, h, l, c, prev_close)} from docs/idx_ohlc. A file that cannot be read is skipped."""
    out, folder = {}, os.path.join(DOCS, "idx_ohlc")
    if not os.path.isdir(folder):
        return out
    for fn in os.listdir(folder):
        if not fn.endswith(".json") or fn.startswith("_"):
            continue
        try:
            o = json.load(open(os.path.join(folder, fn), encoding="utf-8"))
            key, c = o["key"], o["c"]
            if len(o["dd"]) != len(c) - 1:
                continue
            d = date.fromisoformat(o["d0"])
            rows, prev = {}, None
            for i in range(len(c)):
                if i:
                    d += timedelta(days=o["dd"][i - 1])
                if i >= len(c) - 400:     # only recent bars are ever needed
                    g = lambda a: (a[i] / 100.0 if a and i < len(a) and a[i] else None)
                    rows[d.isoformat()] = (g(o.get("o")), g(o.get("h")), g(o.get("l")), c[i] / 100.0, prev)
                prev = c[i] / 100.0 if c[i] else prev
            out[key] = rows
        except Exception:
            continue
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--out", default=OUT)
    args = ap.parse_args()

    if not os.path.exists(BIN):
        sys.exit("ABORT: %s missing" % BIN)
    D = json.loads(gzip.decompress(open(BIN, "rb").read()))
    data, meta, end_iso = D["data"], D.get("meta") or {}, D["end"]
    daily_from = int(D.get("dailyFrom", "2018-01-01").replace("-", ""))

    raw = json.load(open(MEMB, encoding="utf-8"))["Nifty 500"]
    snaps = sorted((int(s["effectiveDate"].replace("-", "")),
                    frozenset(x for x in s["symbols"] if not str(x).upper().startswith("DUMMY")))
                   for s in raw)
    snap_dates = [s[0] for s in snaps]
    union = set().union(*[s[1] for s in snaps])

    # the store's own trading days (members only), newest `days` + 1 for the "prev" label
    all_dates = set()
    for sym in union:
        e = data.get(sym)
        if e:
            all_dates.update(e["d"][-(args.days + 40):])
    axis = sorted(d for d in all_dates if d >= daily_from)
    want = axis[-args.days:]
    if not want:
        sys.exit("ABORT: the price store has no trading day to wrap")
    prev_of = {d: (axis[axis.index(d) - 1] if axis.index(d) > 0 else None) for d in want}
    wset = set(want)
    member_on = {}
    for d in want:
        si = bisect_right(snap_dates, d) - 1
        member_on[d] = snaps[si][1] if si >= 0 else frozenset()

    rows = {d: [] for d in want}         # d -> [(sym, close, pct, turnover_cr, is_hi, is_lo, e52, above200, e200)]
    for sym in union:
        e = data.get(sym)
        if not e:
            continue
        ds, cs, ts = e["d"], e["c"], e.get("t") or ()
        obs = [(ds[j], cs[j], (ts[j] if j < len(ts) else None))
               for j in range(len(ds)) if ds[j] >= daily_from and cs[j] and cs[j] > 0]
        n = len(obs)
        for j in range(max(0, n - len(want) - 5), n):
            d, c, t = obs[j]
            if d not in wset or sym not in member_on[d]:
                continue
            k = j + 1                                    # observation number, 1-based, incl. today
            prev = obs[j - 1][1] if j > 0 else None
            pct = (c / prev - 1) * 100 if prev else None
            e52 = k >= HL_WIN
            is_hi = is_lo = False
            if e52:
                w = [x[1] for x in obs[j - HL_WIN + 1:j + 1]]
                is_hi, is_lo = c >= max(w), c <= min(w)
            e200 = k >= DMA_WIN
            above = e200 and c > sum(x[1] for x in obs[j - DMA_WIN + 1:j + 1]) / DMA_WIN
            rows[d].append((sym, c, pct, (t / 100.0 if t else None), is_hi, is_lo, e52, above, e200))

    IDX = load_index_files()
    sect = []
    try:
        for x in json.load(open(os.path.join(DOCS, "indices.json"), encoding="utf-8")).get("indices") or ():
            if x.get("g") == "sectoral" and x.get("k"):
                sect.append((x["k"], x.get("n") or x["k"]))
    except Exception as ex:
        print("indices.json not readable (%s): no sector table" % ex)
    fii = {}
    try:
        for r in json.load(open(os.path.join(DOCS, "fii_dii.json"), encoding="utf-8")).get("rows") or ():
            if isinstance(r.get("fiiNet"), (int, float)) and isinstance(r.get("diiNet"), (int, float)):
                fii[r["date"]] = [round(r["fiiNet"], 2), round(r["diiNet"], 2)]
    except Exception as ex:
        print("fii_dii.json not readable (%s): no flows" % ex)

    def idx_row(key, d):
        b = (IDX.get(key) or {}).get(d)
        if not b or not b[3] or not b[4]:
            return None
        o, h, l, c, pc = b
        return (c, (c / pc - 1) * 100, ((o / pc - 1) * 100 if o else None), h, l)

    name_of = lambda s: (meta.get(s) or {}).get("name") or s
    cut = lambda s: s if len(s) <= 30 else s[:29] + "…"
    days = []
    for d in reversed(want):
        R = rows[d]
        if len(R) < MIN_OBS:
            continue
        di = iso(d)
        mv = [r for r in R if r[2] is not None]
        line = lambda r: [r[0], cut(name_of(r[0])), round(r[1], 2), r2(r[2])]
        by_pct = sorted(mv, key=lambda r: (-r[2], r[0]))
        act = sorted((r for r in R if r[3]), key=lambda r: (-r[3], r[0]))[:TOP_N]
        his = sorted((r for r in R if r[4]), key=lambda r: (-(r[2] or 0), r[0]))
        los = sorted((r for r in R if r[5]), key=lambda r: ((r[2] or 0), r[0]))
        n200 = sum(1 for r in R if r[8])
        rec = {
            "d": di, "prev": iso(prev_of[d]) if prev_of[d] else None,
            "idx": [], "vix": None, "sec": [],
            "br": {"n": len(R), "adv": sum(1 for r in mv if r[2] > 0), "dec": sum(1 for r in mv if r[2] < 0),
                   "unch": sum(1 for r in mv if r[2] == 0), "hi": len(his), "lo": len(los),
                   "n52": sum(1 for r in R if r[6]),
                   "a200": (round(100.0 * sum(1 for r in R if r[7]) / n200, 1) if n200 else None), "n200": n200},
            "up": [line(r) for r in by_pct[:TOP_N] if r[2] > 0],
            "dn": [line(r) for r in reversed(by_pct[-TOP_N:]) if r[2] < 0],
            "act": [line(r) + [round(r[3], 1)] for r in act],
            "hiL": [line(r) for r in his[:LIST_N]], "loL": [line(r) for r in los[:LIST_N]],
            "fii": fii.get(di),
        }
        for k in HEAD:
            x = idx_row(k, di)
            rec["idx"].append([k, HEAD_NAMES[k]] + ([None] * 5 if not x else
                              [round(x[0], 2), r2(x[1]), r2(x[2]), r2(x[3]), r2(x[4])]))
        v = idx_row(VIX, di)
        if v:
            rec["vix"] = [round(v[0], 2), r2(v[1])]
        sec = [(nm, idx_row(k, di)) for k, nm in sect]
        rec["sec"] = [[nm, r2(x[1])] for nm, x in sorted((s for s in sec if s[1]), key=lambda s: (-s[1][1], s[0]))]
        days.append(rec)

    if not days:
        sys.exit("ABORT: no trading day with %d+ member bars — refusing to write an empty wrap" % MIN_OBS)
    out = {"updated": end_iso, "n": "Nifty 500 (members on each date)",
           "source": "Our own price store (NSE bhavcopy closes, corp-action adjusted), index open/high/low/close files, "
                     "provisional FII/DII cash figures",
           "days": days}
    tmp = args.out + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(out, f, separators=(",", ":"), ensure_ascii=False)
    os.replace(tmp, args.out)
    t = days[0]
    print("Wrote %s (%.0f KB, %d days %s..%s)" % (args.out, os.path.getsize(args.out) / 1024.0, len(days), days[-1]["d"], t["d"]))
    print("latest %s: members %d adv/dec/unch %d/%d/%d  52w hi/lo %d/%d (n52 %d)  above 200-DMA %s%% (n %d)  "
          "indices with a bar %d/%d  sectors %d  fii %s" %
          (t["d"], t["br"]["n"], t["br"]["adv"], t["br"]["dec"], t["br"]["unch"], t["br"]["hi"], t["br"]["lo"],
           t["br"]["n52"], t["br"]["a200"], t["br"]["n200"], sum(1 for x in t["idx"] if x[2] is not None), len(HEAD),
           len(t["sec"]), t["fii"]))


if __name__ == "__main__":
    main()
