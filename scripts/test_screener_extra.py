#!/usr/bin/env python3
"""Offline guard for scripts/build_screener_extra.py (runbook §214j). No network, no data files.
Run: python3 scripts/test_screener_extra.py   (exit 1 on any failure)"""
import datetime
import math
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import build_screener_extra as B  # noqa: E402

FAILS = []


def ok(name, cond, got=None):
    print(("  ok   " if cond else "  FAIL ") + name + ("" if cond else "  got %r" % (got,)))
    if not cond:
        FAILS.append(name)


def near(a, b, tol=1e-6):
    return a is not None and abs(a - b) <= tol


def series(start, n, f):
    """n calendar days from `start`, weekdays only; close = f(k) for the k-th bar."""
    d, c, day, k = [], [], start, 0
    while len(d) < n:
        if day.weekday() < 5:
            d.append(day.year * 10000 + day.month * 100 + day.day)
            c.append(f(k))
            k += 1
        day += datetime.timedelta(days=1)
    return d, c


# 1. a flat 100 for 6 years that doubles on the last bar
d, c = series(datetime.date(2020, 1, 1), 1560, lambda k: 100.0)
c[-1] = 200.0
end = B._dt(d[-1])
o = {"d": d, "c": c, "h": [x * 1.01 for x in c], "l": [x * 0.99 for x in c], "v": [500000] * len(d), "vw": [x - 1 for x in c]}
r = B.price_ratios(o, end)
ok("close is the last bar", near(r["close"], 200.0), r.get("close"))
for k in ("ret_1m", "ret_1y", "ret_3y", "ret_5y"):
    ok(k + " = +100% (base is the bar on or before the same date earlier)", near(r[k], 100.0), r.get(k))
ok("volume in lakh shares", near(r["vol_lakh"], 5.0), r.get("vol_lakh"))
ok("vwap of the last bar", near(r["vwap"], 199.0), r.get("vwap"))
ok("20-day average", near(r["dma20"], (19 * 100 + 200) / 20.0), r.get("dma20"))
ok("200-day average", near(r["dma200"], (199 * 100 + 200) / 200.0), r.get("dma200"))
ok("52-week high is the intraday high", near(r["hi52"], 202.0), r.get("hi52"))
ok("52-week low is the intraday low", near(r["lo52"], 99.0), r.get("lo52"))
ok("all-time high / low", near(r["ath"], 202.0) and near(r["atl"], 99.0), (r.get("ath"), r.get("atl")))
ok("annualised volatility = daily x sqrt(250)", near(r["volat_a"], r["volat_d"] * math.sqrt(250)), r.get("volat_a"))

# 2. a stock listed 40 sessions ago: no 1-year return, no 200-day average, no volatility
d2, c2 = series(end - datetime.timedelta(days=55), 40, lambda k: 50.0 + k)
r2 = B.price_ratios({"d": d2, "c": c2}, B._dt(d2[-1]))
ok("new listing: 1-year return is empty, never 0", r2.get("ret_1y") is None, r2.get("ret_1y"))
ok("new listing: no 200-day average", "dma200" not in r2, r2.get("dma200"))
ok("new listing: no volatility under %d sessions" % B.VOL_MIN, "volat_d" not in r2, r2.get("volat_d"))
ok("no high/low arrays: the close stands in", near(r2["hi52"], c2[-1]) and near(r2["lo52"], c2[0]), (r2.get("hi52"), r2.get("lo52")))

# 3. a stock that stopped trading is left out whole
r3 = B.price_ratios(o, end + datetime.timedelta(days=B.STALE_DAYS + 1))
ok("stale stock returns nothing", r3 == {}, r3)

# 4. a base bar too far before the target date is not used
d4 = d[:1200] + d[-30:]
c4 = c[:1200] + c[-30:]
r4 = B.price_ratios({"d": d4, "c": c4}, end)
ok("a %d-day hole before the base date: 1-year return is empty" % B.GAP_DAYS, r4.get("ret_1y") is None, r4.get("ret_1y"))

# 5. same calendar date earlier clamps at month ends
ok("29 Feb one year back is 28 Feb", B._back(datetime.date(2024, 2, 29), years=1) == datetime.date(2023, 2, 28))
ok("31 Mar one month back is 28/29 Feb", B._back(datetime.date(2026, 3, 31), months=1) == datetime.date(2026, 2, 28))

# 6. trailing profit: four contiguous quarters, consolidated first
fund = {"X": [[20251231, 1, "", 10, ""], [20260331, 1, "", 20, ""], [20260630, 1, "", 30, ""], [20260930, 1, "", 40, ""]],
        "Y": [[20251231, 1, "", 10, ""], [20260630, 1, "", 30, ""], [20260930, 1, "", 40, ""]]}
ok("trailing profit sums the last four quarters", near(B.pat_ttm(fund, {}, "X") or 0, 100.0), B.pat_ttm(fund, {}, "X"))
ok("a missing quarter gives no trailing profit", B.pat_ttm(fund, {}, "Y") is None, B.pat_ttm(fund, {}, "Y"))

print("\n%d failed" % len(FAILS) if FAILS else "\nall passed")
sys.exit(1 if FAILS else 0)
