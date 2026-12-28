#!/usr/bin/env python3
"""Guard for scripts/fetch_named_holders.py (runbook §214i). Offline: parses three real NSE shareholding filings kept
in scripts/tests/ (their PAN facts replaced by the sentinel ZZZZZ9999Z before they were committed) and checks that

  1. the three layouts still read as recorded when the parser was built (2026-12-28):
       new   JSWSTEEL Sep-2026  2025+ taxonomy: one context per row, percentages filed as fractions, pledge tags
       old   JSWSTEEL Dec-2024  older taxonomy: promoters with the combined pledged-or-encumbered figure
       2ctx  BSE Sep-2024       older taxonomy: name and numbers in two contexts, "Category" sub-total rows,
                                and a whole-company share count that is NOT the base of the percentages
  2. no PAN reaches the parse result or the per-stock file (the sentinel must be nowhere in either);
  3. merging quarters keeps one row per holder and the newest quarter last.
Exit 1 on any failure - refresh-named-holders.yml runs this before it reads anything."""
import os, sys, gzip, json
import xml.etree.ElementTree as ET

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import fetch_named_holders as N

BAD = []


def check(ok, what):
    print(("  ok   " if ok else "  FAIL ") + what)
    if not ok: BAD.append(what)


def load(name):
    return N.parse_named(ET.fromstring(gzip.open(os.path.join(HERE, "tests", name)).read()))


def row(rows, name):
    return next((r for r in rows if r["n"] == name), None)


new = load("named_holders_new_JSWSTEEL_2026-09-30.xml.gz")
old = load("named_holders_old_JSWSTEEL_2024-12-31.xml.gz")
two = load("named_holders_old2ctx_BSE_2024-09-30.xml.gz")

print("new format (JSWSTEEL Sep-2026)")
check(new["total"] == 2445453966 and new["newfmt"], "share base 2,445,453,966, 2025+ format detected")
check(len(new["prom"]) == 52 and len(new["pub"]) == 7, "52 promoter rows, 7 public rows (got %d, %d)" % (len(new["prom"]), len(new["pub"])))
check(sum(r["sh"] for r in new["prom"]) == 1083214750, "promoter shares 1,083,214,750 (44.30%)")
check(sum(r.get("en") or 0 for r in new["prom"]) == 132730505 and sum(r.get("pl") or 0 for r in new["prom"]) == 132730505,
      "promoter encumbered = pledged = 132,730,505 shares (5.43%)")
r = row(new["prom"], "JSW TECHNO PROJECTS MANAGEMENT LTD")
check(bool(r) and r["sh"] == 264605920 and r["p"] == 10.82 and r["pl"] == 55466244, "JSW Techno: 264,605,920 shares, 10.82%, 55,466,244 pledged")
r = row(new["pub"], "JFE STEEL INTERNATIONAL EUROPE B.V.")
check(bool(r) and r["p"] == 15.0 and r["c"] == "Foreign direct investment", "fraction 0.15 read as 15.00% (JFE Steel, foreign direct investment)")
check(not new["unknown"] and not new["warn"], "no table without a rule, no note")

print("older format (JSWSTEEL Dec-2024)")
check(len(old["prom"]) == 46 and len(old["pub"]) == 6 and not old["newfmt"], "46 promoter rows, 6 public rows, older format")
check(sum(r["sh"] for r in old["prom"]) == 1096707992, "promoter shares 1,096,707,992 (44.85%)")
check(sum(r.get("en") or 0 for r in old["prom"]) == 154290002 and all(r.get("pl") is None for r in old["prom"]),
      "combined pledged-or-encumbered 154,290,002 shares; no pledge-alone figure in this format")

print("two-context rows (BSE Sep-2024)")
check(len(two["pub"]) == 8 and not two["prom"], "8 named public holders, no promoter; 'Category' sub-totals dropped")
check(two["stated"] == 9340917 and abs(two["total"] - 135350000) < 400000, "filing's own total 9,340,917 rejected; base taken from the rows (about 135.3 million)")
r = row(two["pub"], "Siddharth Balachandran")
check(bool(r) and r["sh"] == 5000000 and r["p"] == 3.69 and r["c"] == "Non-resident Indian", "Siddharth Balachandran 5,000,000 shares 3.69% (trailing ' .' removed)")

print("no PAN")
doc = {"s": "JSWSTEEL", "q": [], "src": {}, "pub": [], "prom": [], "promN": [], "promP": [], "ent": [], "plt": []}
doc = N.merge_quarter(doc, "2026-09-30", "2026-10-16", "new.xml", new)
doc = N.merge_quarter(doc, "2024-12-31", "2025-01-17", "old.xml", old)
blob = json.dumps([new, old, two, doc])
check("ZZZZZ9999Z" not in blob, "the PAN sentinel is in neither the parse result nor the stock file")
check(not any("pan" in k.lower() or "permanent" in k.lower() for k in N.WANT), "the allow-list holds no PAN tag")

check(N.clean_name("ZZZZZ9999Z") == "" and N.clean_name("abcde1234f Holdings Ltd") == "Holdings Ltd" and N.clean_name("JSW STEEL LTD") == "JSW STEEL LTD",
      "PAN-shaped text typed into a name field is removed; ordinary names are untouched")

print("merge")
check(doc["q"] == ["2024-12-31", "2026-09-30"], "quarters oldest first")
check(doc["promN"] == [46, 52] and doc["promP"] == [44.85, 44.3], "promoter count and total per quarter: %s %s" % (doc["promN"], doc["promP"]))
check(doc["ent"] == [6.31, 5.43] and doc["plt"] == [None, 5.43], "encumbered %% of company %s, pledge alone %s" % (doc["ent"], doc["plt"]))
names = [N.name_key(r["n"]) for r in doc["prom"]]
check(len(names) == len(set(names)), "one row per promoter name")
r = row(doc["prom"], "JSW TECHNO PROJECTS MANAGEMENT LTD")
check(bool(r) and r["p"] == [10.82, 10.82], "'... MANAGEMENT LIMITED' and '... MANAGEMENT LTD' joined into one row")
again = N.merge_quarter(doc, "2026-09-30", "2026-10-16", "new.xml", new)
check(json.dumps(again, sort_keys=True) == json.dumps(doc, sort_keys=True), "re-reading a quarter changes nothing")

print("\n%s" % ("ALL PASS" if not BAD else "%d FAILED" % len(BAD)))
sys.exit(1 if BAD else 0)
