# -*- coding: utf-8 -*-
"""Tests for the three-piece SME → main-board migration-year rule (runbook §213d):
H1 (Apr-Sep half-year) + Q3 (Oct-Dec quarter) + Q4 (Jan-Mar quarter) == FY, each period the filing's own context.
Synthetic files only (no network, no cache):   python3 scripts/test_sme_three_piece.py
"""
import os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import fetch_bse_results_xbrl as F
import build_row_periods as R

CODE = "599999"


def xml(basis, cols):
    """cols: {"OneD": (start, end, rev, pat[, owners]), "FourD": (...)} in rupees."""
    out = ['<xbrli:xbrl>']
    for cid, c in cols.items():
        out.append('<xbrli:context id="%s"><xbrli:entity/><xbrli:period><xbrli:startDate>%s</xbrli:startDate>'
                   '<xbrli:endDate>%s</xbrli:endDate></xbrli:period></xbrli:context>' % (cid, c[0], c[1]))
    out.append('<in-bse-fin:ScripCode contextRef="OneD">%s</in-bse-fin:ScripCode>' % CODE)
    out.append('<in-bse-fin:NatureOfReportStandaloneConsolidated contextRef="OneD">%s</in-bse-fin:NatureOfReportStandaloneConsolidated>'
               % ("Consolidated" if basis == "C" else "Standalone"))
    for cid, c in cols.items():
        t = lambda tag, v: out.append('<in-bse-fin:%s contextRef="%s" unitRef="INR" decimals="-3">%d</in-bse-fin:%s>' % (tag, cid, v, tag))
        t("RevenueFromOperations", c[2]); t("Income", c[2]); t("Expenses", c[2] - c[3]); t("ProfitLossForPeriod", c[3])
        if len(c) > 4 and c[4] is not None:
            t("ProfitOrLossAttributableToOwnersOfParent", c[4])
    out.append('</xbrli:xbrl>')
    return "".join(out)


def sep(basis, x, ann=20201109, name="sep.xml"):
    f = F.sme_read(x, CODE); f.update(fname=name, xml=x, ann=ann); return f


def mar(basis, x, ann=20210616, name="mar.xml"):
    f = F.sme_read(x, CODE); f.update(fname=name, xml=x, ann=ann); return f


def dec(x, ann=20210209, name="dec.xml"):
    f = F.sme_read_q3(x, CODE)
    if f:
        f.update(fname=name, xml=x, ann=ann)
    return f


H1 = ("2020-04-01", "2020-09-30"); Q3 = ("2020-10-01", "2020-12-31"); Q4 = ("2021-01-01", "2021-03-31"); FY = ("2020-04-01", "2021-03-31")
K = 1000                                                     # figures rounded to ₹ thousand


def year(basis="S", h1=(2_535_099, 60_001), q3=(2_470_424, 55_002), q4=(2_474_402, 44_003), fy=None, h1_ctx=H1, q3_ctx=Q3,
         q4_ctx=Q4, fy_ctx=FY, h1_col="OneD", own=True, fy_off=0, pat_off=0):
    """Files of one migration year. fy defaults to the exact sum (+ offsets, in ₹ thousand)."""
    fy = fy or (h1[0] + q3[0] + q4[0] + fy_off, h1[1] + q3[1] + q4[1] + pat_off)
    o = (lambda p: (p[1],) if (basis == "C" and own) else ())
    s = sep(basis, xml(basis, {h1_col: h1_ctx + tuple(v * K for v in h1) + tuple(v * K for v in o(h1))}))
    d = dec(xml(basis, {"OneD": q3_ctx + tuple(v * K for v in q3) + tuple(v * K for v in o(q3))}))
    m = mar(basis, xml(basis, {"OneD": q4_ctx + tuple(v * K for v in q4) + tuple(v * K for v in o(q4)),
                               "FourD": fy_ctx + tuple(v * K for v in fy) + tuple(v * K for v in o(fy))}))
    return s, d, m


def decide(s, d, m, stored=None):
    return {(r["qe"], r["basis"]): r for r in F.sme_decide([s, m], stored, [d] if d else None)}


n = [0]


def check(name, cond):
    n[0] += 1
    if not cond:
        print("FAIL:", name); sys.exit(1)


# 1. the year closes on revenue and profit → Sep = 6-month half with the proof, Dec and Mar = quarters
s, d, m = year()
r = decide(s, d, m)
check("half stored", r[(20200930, "S")]["how"] == "half" and r[(20200930, "S")]["rev"] == 2_535_099 * K)
pf = r[(20200930, "S")]["pf"]
check("pf", pf["how"] == "h1q3q4" and pf["f"] == ["sep.xml", "dec.xml", "mar.xml"] and len(pf["pat"]) == 4
      and abs(pf["h1"] + pf["q3"] + pf["q4"] - pf["fy"]) < 1e-9 and "h2" not in pf)
check("pf ctx", pf["ctx"] == {"h1": list(H1), "q3": list(Q3), "q4": list(Q4), "fy": list(FY)})
check("dec quarter", r[(20201231, "S")]["how"] == "quarter" and r[(20201231, "S")]["rev"] == 2_470_424 * K)
check("mar quarter", r[(20210331, "S")]["how"] == "quarter" and r[(20210331, "S")]["rev"] == 2_474_402 * K
      and r[(20210331, "S")]["one_is_row"])
# 2. without the Dec file (or without q3 passed) nothing changes: both rows held exactly as before
r = decide(s, None, m)
check("no dec → hold", r[(20200930, "S")]["how"] == "hold" and r[(20210331, "S")]["how"] == "hold" and (20201231, "S") not in r)
# 3. the half's column is labelled Jul-Sep (not a true Apr-Sep context) → hold
r = decide(*year(h1_ctx=("2020-07-01", "2020-09-30")))
check("H1 ctx Jul-Sep → hold", r[(20200930, "S")]["how"] == "hold")
# 4. the Dec file's OneD is the nine months → not a Q3 file at all
s, d, m = year(q3_ctx=("2020-04-01", "2020-12-31"))
check("9-month Dec not read", d is None and decide(s, d, m)[(20200930, "S")]["how"] == "hold")
# 5. the Mar OneD is Oct-Mar / the FourD is not Apr-Mar → hold
check("Mar OneD Oct-Mar → hold", decide(*year(q4_ctx=("2020-10-01", "2021-03-31")))[(20200930, "S")]["how"] == "hold")
check("FY ctx wrong → hold", decide(*year(fy_ctx=("2020-10-01", "2021-03-31")))[(20200930, "S")]["how"] == "hold")
# 6. tolerance = closes()'s own 1.5 units (₹1,000 figures → ₹1,500): off by 1 passes, off by 2 holds; profit likewise
check("rev off 1 unit closes", decide(*year(fy_off=1))[(20200930, "S")]["how"] == "half")
check("rev off 2 units holds", decide(*year(fy_off=2))[(20200930, "S")]["how"] == "hold")
check("pat off 2 units holds", decide(*year(pat_off=2))[(20200930, "S")]["how"] == "hold")
check("closes3 == closes allowance", F.closes3(1000, 1000, 1000, 4500) and not F.closes3(1000, 1000, 1000, 4501)
      and F.closes(2000, 1000, 4500) and not F.closes(2000, 1000, 4501))
# 7. consolidated: owners' share must be printed in every column
check("con with owners", decide(*year(basis="C"))[(20200930, "C")]["how"] == "half")
check("con without owners → hold", decide(*year(basis="C", own=False))[(20200930, "C")]["how"] == "hold")
# 8. a zero / empty Q3 is never a three-piece year (H1 + Mar OneD = FY then closes by the OLD two-filing arithmetic)
check("zero Q3 not three-piece", (decide(*year(q3=(0, 0), fy=(2_535_099 + 2_474_402, 104_004)))[(20200930, "S")].get("pf") or {})
      .get("how") != "h1q3q4")
# 9. the half in FourD (Apr-Sep) beside a Jul-Sep OneD quarter-labelled column with other figures: FourD is the half
x = xml("S", {"OneD": ("2020-07-01", "2020-09-30", 1_200_000 * K, 30_000 * K), "FourD": H1 + (2_535_099 * K, 60_001 * K)})
s2 = sep("S", x); _s, d, m = year()
r = decide(s2, d, m)
check("FourD half", r[(20200930, "S")]["how"] == "half" and r[(20200930, "S")]["rev"] == 2_535_099 * K
      and r[(20200930, "S")]["one_is_row"] is False and r[(20200930, "S")]["pf"]["ctx"]["h1"] == list(H1))
# 10. an ordinary half-yearly year (H1 + H2 = FY) is decided by the old proof even when a Dec file is on hand
s = sep("S", xml("S", {"OneD": H1 + (500 * K, 50 * K)}))
m = mar("S", xml("S", {"OneD": ("2020-10-01", "2021-03-31", 700 * K, 70 * K), "FourD": FY + (1200 * K, 120 * K)}))
d = dec(xml("S", {"OneD": Q3 + (300 * K, 30 * K)}))
r = decide(s, d, m)
check("pair year unchanged", r[(20200930, "S")]["pf"]["how"] == "pair" and r[(20210331, "S")]["how"] == "half"
      and (20201231, "S") not in r)
# 11. the original Mar filing wins over a later revision that also closes
s, d, m = year(); m2 = dict(m, fname="mar_rev.xml", ann=20210901)
r = {(x["qe"], x["basis"]): x for x in F.sme_decide([s, m2, m], None, [d])}
check("original Mar wins", r[(20200930, "S")]["pf"]["f"][2] == "mar.xml" and r[(20210331, "S")]["src"]["fname"] == "mar.xml")
# 12. handle_sme end to end (files on disk): the Sep record is a half with pf, Dec / Mar are plain quarters
import tempfile


class _NoNse:
    @staticmethod
    def resolve(_a, _b):
        return None


td = tempfile.mkdtemp()
s, d, m = year()
dl = []
for f in (s, d, m):
    p = os.path.join(td, f["fname"]); open(p, "w").write(f["xml"]); dl.append((p, f["fname"], ""))
F.detail = lambda *a, **k: None                              # the detail parser needs real taxonomy files
got, held = F.handle_sme(CODE, None, dl, {CODE: None}, _NoNse, stored={})
by = {g["qe"]: g for g in got}
check("handle_sme rows", sorted(by) == [20200930, 20201231, 20210331] and not held)
check("handle_sme half", by[20200930]["half"] and by[20200930]["pf"]["how"] == "h1q3q4" and by[20200930]["rev_s"] == 253.51
      and by[20200930]["pat_s"] == 6.0 and by[20200930]["kind"] == "bse")
check("handle_sme quarters", not by[20201231]["half"] and "pf" not in by[20201231] and by[20201231]["rev_s"] == 247.04
      and not by[20210331]["half"] and by[20210331]["rev_s"] == 247.44)
# 13. build_row_periods re-checks the carried proof, never the flag
cell = {"rev": 253.51, "pat": 6.0, "basis": "S", "h": 1, "pf": by[20200930]["pf"]}
check("pf3_ok", R.pf3_ok(20200930, cell) and not R.pf_ok(20200930, cell))
bad = lambda **k: dict(cell, pf=dict(cell["pf"], **k))
check("pf3 wrong sum", not R.pf3_ok(20200930, bad(q3=100.0)))
check("pf3 wrong ctx", not R.pf3_ok(20200930, bad(ctx=dict(cell["pf"]["ctx"], h1=["2020-07-01", "2020-09-30"]))))
check("pf3 no ctx", not R.pf3_ok(20200930, bad(ctx=None)))
check("pf3 pat open", not R.pf3_ok(20200930, bad(pat=[6.0, 5.5, 4.4, 99.0])))
check("pf3 stored rev is not h1", not R.pf3_ok(20200930, dict(cell, rev=247.04)))
check("pf3 only on Sep", not R.pf3_ok(20210331, cell))
check("old proofs untouched", R.pf_ok(20200930, {"rev": 5.0, "pf": {"how": "pair", "h1": 5.0, "h2": 7.0, "fy": 12.0}})
      and not R.pf3_ok(20200930, {"rev": 5.0, "pf": {"how": "pair", "h1": 5.0, "h2": 7.0, "fy": 12.0}}))
# 14. the year's Dec quarter-end
check("year_dec", F.year_dec(20200930) == 20201231 and F.year_dec(20210331) == 20201231 and F.year_dec(20201231) is None)
# 15. Q2 = H1 - Q1 (q2_from_h1): the June quarter is on file → the Sep row is the derived Jul-Sep quarter, not a half
Q1C = ("2020-04-01", "2020-06-30"); Q2C = ("2020-07-01", "2020-09-30")


def jun(basis="S", q1=(1_000_000, 25_000), ctx=Q1C, own=True, ann=20200814, name="jun.xml"):
    o = (q1[1] * K,) if (basis == "C" and own) else ()
    x = xml(basis, {"OneD": ctx + (q1[0] * K, q1[1] * K) + o})
    f = F.sme_read_q1(x, CODE)
    if f:
        f.update(fname=name, xml=x, ann=ann)
    return f


def decide4(s, d, m, j):
    return {(r["qe"], r["basis"]): r for r in F.sme_decide([s, m], None, [d] if d else None, [j] if j else None)}


s, d, m = year()
r = decide4(s, d, m, jun())
g = r[(20200930, "S")]
check("q2 quarter", g["how"] == "quarter" and g.get("derived") == 1 and g["rev"] == (2_535_099 - 1_000_000) * K
      and g["pat"] == (60_001 - 25_000) * K and g["one_is_row"] is False)
check("q2 pf", g["pf"]["how"] == "h1-q1" and g["pf"]["f"] == ["jun.xml", "sep.xml", "dec.xml", "mar.xml"]
      and abs(sum(g["pf"]["q"]) - g["pf"]["fy"]) < 1e-9 and abs(sum(g["pf"]["pat"][:4]) - g["pf"]["pat"][4]) < 1e-9
      and g["pf"]["ctx"]["q1"] == list(Q1C) and g["pf"]["ctx"]["h1"] == list(H1))
check("q2 Dec / Mar still quarters", r[(20201231, "S")]["how"] == "quarter" and r[(20210331, "S")]["how"] == "quarter")
check("no June file → half as before", decide4(s, d, m, None)[(20200930, "S")]["how"] == "half")
check("June ctx not Apr-Jun → not read", jun(ctx=("2020-05-01", "2020-06-30")) is None)
check("q2 needs the year to close", decide4(*year(fy_off=2), jun())[(20200930, "S")]["how"] == "hold")
check("Q1 >= H1 → hold, no half", decide4(s, d, m, jun(q1=(2_600_000, 25_000)))[(20200930, "S")]["how"] == "hold")
sc, dc, mc = year(basis="C")
check("q2 con with owners", decide4(sc, dc, mc, jun(basis="C"))[(20200930, "C")]["how"] == "quarter")
check("q2 con June without owners → hold", decide4(sc, dc, mc, jun(basis="C", own=False))[(20200930, "C")]["how"] == "hold")
check("q2 other basis June ignored", decide4(s, d, m, jun(basis="C"))[(20200930, "S")]["how"] == "half")
# 16. MISLABELLED JAN-MAR QUARTER (q4_mislabel_proof): Jun / Sep / Dec quarters by their own contexts and a Mar file whose
#     OneD is labelled Oct-Mar but holds the Jan-Mar quarter: Q1 + Q2 + Q3 + OneD == FourD → the Mar row is that quarter
QV = [(1_840_123, -13_881), (3_300_457, -13_483), (2_770_219, -11_877), (1_921_063, 5_009)]


def qyear(q4_ctx=("2020-10-01", "2021-03-31"), fy_off=0, pat_off=0, basis="S", q4=None, own=True):
    q4 = q4 or QV[3]
    o = (lambda p: (p[1] * K,) if (basis == "C" and own) else ())
    fy = (sum(v[0] for v in QV[:3]) + q4[0] + fy_off, sum(v[1] for v in QV[:3]) + q4[1] + pat_off)
    j = F.sme_read_q1(xml(basis, {"OneD": Q1C + (QV[0][0] * K, QV[0][1] * K) + o(QV[0])}), CODE)
    j.update(fname="jun.xml", xml=xml(basis, {"OneD": Q1C + (QV[0][0] * K, QV[0][1] * K) + o(QV[0])}), ann=20200814)
    sx = xml(basis, {"OneD": Q2C + (QV[1][0] * K, QV[1][1] * K) + o(QV[1]),
                     "FourD": H1 + ((QV[0][0] + QV[1][0]) * K, (QV[0][1] + QV[1][1]) * K) + o((0, QV[0][1] + QV[1][1]))})
    s = sep(basis, sx)
    dd = dec(xml(basis, {"OneD": Q3 + (QV[2][0] * K, QV[2][1] * K) + o(QV[2])}))
    mm = mar(basis, xml(basis, {"OneD": q4_ctx + (q4[0] * K, q4[1] * K) + o(q4), "FourD": FY + (fy[0] * K, fy[1] * K) + o(fy)}))
    return s, dd, mm, j


s, d, m, j = qyear()
r = decide4(s, d, m, j)
g = r[(20210331, "S")]
check("q4 quarter", g["how"] == "quarter" and g["rev"] == QV[3][0] * K and g["pat"] == QV[3][1] * K and g["one_is_row"])
check("q4 pf", g["pf"]["how"] == "q1q2q3q4" and g["pf"]["f"] == ["jun.xml", "sep.xml", "dec.xml", "mar.xml"]
      and g["pf"]["ctx"]["q4"] == ["2020-10-01", "2021-03-31"] and abs(sum(g["pf"]["q"]) - g["pf"]["fy"]) < 1e-9
      and "wrong" in g["pf"]["note"])
check("q4 without June → hold as before", decide4(s, d, m, None)[(20210331, "S")]["how"] == "hold")
check("q4 rev off 1 unit closes", decide4(*qyear(fy_off=1))[(20210331, "S")]["how"] == "quarter")
check("q4 rev off 2 units holds", decide4(*qyear(fy_off=2))[(20210331, "S")]["how"] == "hold")
check("q4 pat off 3 units holds", decide4(*qyear(pat_off=3))[(20210331, "S")]["how"] == "hold")
check("closes_n allowance", F.closes_n([1000, 1000, 1000, 1000], 5500) and not F.closes_n([1000, 1000, 1000, 1000], 5501))
check("q4 OneD truly Jan-Mar → not this branch", (decide4(*qyear(q4_ctx=Q4))[(20210331, "S")].get("pf") or {}).get("how") != "q1q2q3q4")
# a true Oct-Mar OneD (Q3 + Q4 figures) closes Q1 + Q2 + OneD == FY, never Q1 + Q2 + Q3 + OneD
tv = (QV[2][0] + QV[3][0], QV[2][1] + QV[3][1])
s_, d_, m_, j_ = qyear(q4=tv, fy_off=-QV[2][0], pat_off=-QV[2][1])
check("true Oct-Mar half not a quarter", decide4(s_, d_, m_, j_)[(20210331, "S")]["how"] != "quarter")
check("q4 con without owners → hold", decide4(*qyear(basis="C", own=False))[(20210331, "C")]["how"] == "hold")
check("q4 con with owners", decide4(*qyear(basis="C"))[(20210331, "C")]["how"] == "quarter")
# 17. handle_sme end to end: the derived Q2 record carries the derived figures, pf, kind and no P&L detail source
td2 = tempfile.mkdtemp()
s, d, m = year(); j = jun()
dl = []
for f in (j, s, d, m):
    p = os.path.join(td2, f["fname"]); open(p, "w").write(f["xml"]); dl.append((p, f["fname"], ""))
got, held = F.handle_sme(CODE, None, dl, {CODE: None}, _NoNse, stored={})
by = {g["qe"]: g for g in got}
check("handle_sme q2 record", not by[20200930]["half"] and by[20200930]["rev_s"] == 153.51 and by[20200930]["pat_s"] == 3.5
      and by[20200930]["pf"]["how"] == "h1-q1" and by[20200930]["kind"] == "bse" and by[20200930]["op_s"] is None)
check("handle_sme q2 June row not emitted", 20200630 not in by)
# 18. handle_sme end to end for the mislabelled Jan-Mar quarter: figures are the OneD column (the parsers reject the
#     six-month label and once returned None for MCCHRLS-B Mar-25)
td3 = tempfile.mkdtemp()
s, d, m, j = qyear()
dl = []
for f in (j, s, d, m):
    p = os.path.join(td3, f["fname"]); open(p, "w").write(f["xml"]); dl.append((p, f["fname"], ""))
got, held = F.handle_sme(CODE, None, dl, {CODE: None}, _NoNse, stored={})
by = {g["qe"]: g for g in got}
check("handle_sme q4 record", 20210331 in by and not by[20210331]["half"] and by[20210331]["pf"]["how"] == "q1q2q3q4"
      and by[20210331]["rev_s"] == round(QV[3][0] * K / 1e7, 2) and by[20210331]["pat_s"] == round(QV[3][1] * K / 1e7, 2)
      and by[20210331]["rev_s"] is not None)
print("ok — %d checks" % n[0])
