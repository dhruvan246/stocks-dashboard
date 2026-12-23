#!/usr/bin/env python3
"""Offline tests for scripts/xcheck/nse_mcp.py (runbook §214c): the comparison, the rotation and the tool-down path.
  python3 scripts/test_xcheck_nse_mcp.py"""
import json, os, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from xcheck import nse_mcp as M

def row(d, c, s="EQ"): return {"date": d, "close": c, "series": s}
LO, HI = 20211223, 20261223
EVS = {20241028: [("split/bonus", 0.5)], 20230720: [("demerger", 0.9)]}
ACTS = [{"exDate": "2024-10-28", "actionType": "BONUS", "purpose": "Bonus 1:1", "adjustmentFactor": 0.5},
        {"exDate": "2023-07-20", "actionType": "OTHER", "purpose": "Demerger", "adjustmentFactor": 1.0},
        {"exDate": "2024-08-19", "actionType": "DIVIDEND", "purpose": "Dividend", "adjustmentFactor": 1.0}]
n = 0
def ok(cond, what):
    global n; n += 1
    if not cond: sys.exit("FAIL: " + what)

# factors applied to a bar: only events AFTER the bar
ok(abs(M.cum_factor(EVS, 20230719) - 0.45) < 1e-9 and M.cum_factor(EVS, 20230720) == 0.5 and M.cum_factor(EVS, 20241028) == 1.0, "cum_factor")
ok(M.cum_factor({}, 20240101) == 1.0 and M.cum_factor(None, 20240101) == 1.0, "cum_factor empty")
ok(M.cum_factor({20250101: [("demerger", None)]}, 20240101) == 1.0, "cum_factor None factor")
# a clean stock: raw 2000 before the bonus = 1000 adjusted; after = raw
store = {20241025: 1000.0, 20241028: 1010.0, 20230719: 450.0}
rows = [row("2024-10-25", 2000.0), row("2024-10-28", 1010.0), row("2023-07-19", 1000.0)]
c, a, F, w = M.compare_stock("X", EVS, store, rows, ACTS, LO, HI)
ok((c, a, F, w) == (4, 4, [], 0), "clean stock: %r" % ((c, a, F, w),))
# a wrong stored price is listed once, with our close and the ratio, never NSE's figure
c, a, F, w = M.compare_stock("X", EVS, {**store, 20241025: 2000.0}, rows, ACTS, LO, HI)
ok(c == 4 and a == 3 and len(F) == 1 and F[0]["shape"] == "price" and F[0]["a"] == 2000.0 and F[0]["ratio"] == 2.0 and "b" not in F[0], "wrong price")
# rounding: one paisa or 0.02 % passes, 0.05 % does not
ok(M.close_enough(10.34, 10.3384) and M.close_enough(259.97, 259.9853) and not M.close_enough(1000.5, 1000.0), "tolerance")
# a bond / block-deal row for the share's ticker is counted, not compared, and is not a missing bar
c, a, F, w = M.compare_stock("X", EVS, store, [row("2024-10-25", 1156.57, "N5"), row("2024-10-28", 1010.0)], ACTS, LO, HI)
ok(c == 2 and a == 2 and w == 1 and not F, "bond row")
ok(M.only_ours("X", store, [(20241020, 20241030, {20241025, 20241028})], LO, HI) == [], "bond row date is not 'only ours'")
# factor cells
c, a, F, w = M.compare_stock("X", EVS, {}, [], [], LO, HI)
ok(c == 1 and a == 0 and F[0]["shape"] == "factor" and F[0]["nse"] is None, "split only in our ledger")
c, a, F, w = M.compare_stock("X", {}, {}, [], ACTS, LO, HI)
ok(c == 1 and a == 0 and F[0]["ours"] is None and F[0]["nse"] == 0.5, "split only at NSE")
c, a, F, w = M.compare_stock("X", {20241028: [("split/bonus", 0.25)]}, {}, [], ACTS, LO, HI)
ok(c == 1 and a == 0 and F[0]["ours"] == 0.25, "factor differs")
split_bonus = [{"exDate": "2024-04-04", "actionType": "SPLIT", "adjustmentFactor": 0.1}, {"exDate": "2024-04-04", "actionType": "BONUS", "adjustmentFactor": 0.5}]
c, a, F, w = M.compare_stock("X", {20240404: [("split/bonus", 0.05)]}, {}, [], split_bonus, LO, HI)
ok((c, a, F) == (1, 1, []), "same-day split + bonus is one event")
c, a, F, w = M.compare_stock("X", EVS, store, rows, None, LO, HI)
ok(c == 3 and a == 3, "action list unreadable: prices still compared, no factor cells")
# bars on one side only
c, a, F, w = M.compare_stock("X", {}, {}, [row("2024-10-25", 5.0)], [], LO, HI)
ok(c == 0 and F[0]["shape"] == "bar only in NSE", "bar only in NSE")
f = M.only_ours("X", {20250201: 781.35, 20250203: 790.0}, [(20250120, 20250210, {20250203})], LO, HI)
ok(len(f) == 1 and f[0]["explained"], "1-Feb-2025 is a known tool gap")
f = M.only_ours("X", {20250205: 5.0}, [(20250120, 20250210, {20250203})], LO, HI)
ok(len(f) == 1 and "explained" not in f[0], "another missing bar stays open")
# scope: outside the tool's window, after the store's end, or while not a member -> not judged
ok(M.compare_stock("X", EVS, store, rows, ACTS, 20250101, HI)[0] == 0, "before the window")
ok(M.compare_stock("X", EVS, store, rows, ACTS, LO, 20230101)[0] == 0, "after the last shared session")
ok(M.compare_stock("X", EVS, store, rows, ACTS, LO, HI, lambda s, d: False)[0] == 0, "not a member")
# empty / malformed input
ok(M.compare_stock("X", {}, {}, [], [], LO, HI) == (0, 0, [], 0), "empty")
ok(M.compare_stock("X", {}, {20241025: 1.0}, [{"date": None}, {"close": "x", "date": "2024-10-25"}, {}], [], LO, HI)[0] == 0, "malformed rows")
ok(M._payload(None).get("_err") is not None and M._payload({"error": {"m": 1}}).get("_err") and M._payload({"result": {"content": [{"text": "Symbol not found: X"}]}}).get("_err"), "tool errors")
ok(M._payload({"result": {"content": [{"text": "{\"a\": 1}"}]}}) == {"a": 1} and M._payload({"result": {"structuredContent": {"b": 2}}}) == {"b": 2}, "tool payload")
# rotation: never-read first, then oldest reading
ok(M.pick(["A", "B", "C", "D"], {"A": {"on": "2026-12-20"}, "C": {"on": "2026-12-01"}}, 3) == ["B", "D", "C"], "rotation")
ok(M.pick(["A"], {}, 0) == [] and M.pick([], {}, 5) == [], "rotation edges")
# tool unreachable: the previous readings are reported unchanged and the check does not raise
with tempfile.TemporaryDirectory() as td:
    p = os.path.join(td, "x.json")
    st = {"AAA": {"on": "2026-12-01", "cmp": 10, "ok": 9, "f": [{"key": "AAA|price|20260101", "sym": "AAA", "shape": "price", "weight": 1.0}]}}
    json.dump({"checks": {"px_nse_mcp": {"state": st}}}, open(p, "w"))
    os.environ["XCHECK_MCP_STATE"] = p; os.environ["XCHECK_MCP_PACE"] = "0"
    real = M.URL; M.URL = "http://127.0.0.1:9/none"
    k = M.PxNseMcp(); k.run(); r = k.report({})
    M.URL = real
    ok(r["compared"] == 10 and r["agree"] == 9 and r["n_open"] == 1 and r["state"] == st and any("unreachable" in x for x in r["notes"]), "tool down keeps the last readings")
    r2 = M.PxNseMcp(); r2.state = {}; ok(r2._load_state() == st, "state read back")
    os.environ["XCHECK_MCP_STATE"] = os.path.join(td, "missing.json"); ok(M.PxNseMcp()._load_state() == {}, "no previous report")
    open(p, "w").write("{broken"); os.environ["XCHECK_MCP_STATE"] = p; ok(M.PxNseMcp()._load_state() == {}, "broken previous report")
print("test_xcheck_nse_mcp: %d checks PASS" % n)
