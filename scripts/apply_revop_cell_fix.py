#!/usr/bin/env python3
"""Apply scripts/revop_cell_fix.json — REVIEWED revenue value corrections — to the revop JSONs.

The revop analogue of apply_fund_cell_fix.py. Writes docs/sf_revop.json AND the build ledger
scripts/revop_fundamentals.json, so the next incremental build_revop keeps the corrected value.
Basis names map to row slots: std/con = revenue 0/1 (the original pair), op_std/op_con = 2/3,
pat_std/pat_con = 4/5 (the §70 PAT MIRROR — authority for net profit stays sf_fundamentals;
a pat_* entry here only syncs the mirror to a fund_cell_fix heal, added 2026-08-24 SYNGENE).

Guarded on `was`: idempotent, and refuses to overwrite a cell someone else has since moved (that
case is reported and left alone, never forced). Dry run by default.

Usage:  apply_revop_cell_fix.py            # report only
        apply_revop_cell_fix.py --apply    # write
"""
import json, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
LEDGER = os.path.join(HERE, "revop_cell_fix.json")
TARGETS = [os.path.join(ROOT, "docs", "sf_revop.json"),
           os.path.join(HERE, "revop_fundamentals.json")]
SLOT = {"std": 0, "con": 1, "op_std": 2, "op_con": 3, "pat_std": 4, "pat_con": 5,
        "ebit_std": 7, "ebit_con": 8}   # 7/8 added 2026-08-30 (LODHA 20220331 scale row)
TOL = 0.01      # `was` guard only: a stored value within a paisa-crore of `was` is the cell the entry was written against
# "already correct" is EXACT (after a 6-dp round that only removes binary-float noise): the old `abs(cur - fixed) <= 0.01`
# test called a one-paisa-crore correction (ABHISHEK 20250630 op_std -0.09 -> -0.08) already applied, and because
# -0.09 - -0.08 is 0.00999... but -0.22 - -0.21 is 0.01000...1 in binary floating point, it skipped one slot of a pair
# and wrote the other (2026-12-13).
def _same(a, b):
    return round(a - b, 6) == 0


def main():
    apply = "--apply" in sys.argv
    fixes = json.load(open(LEDGER))["fixes"]
    print("ledger: %d reviewed revenue corrections" % len(fixes))
    for path in TARGETS:
        if not os.path.exists(path):
            print("  (skip, absent) %s" % os.path.relpath(path, ROOT))
            continue
        d = json.load(open(path))
        rel = os.path.relpath(path, ROOT)
        towrite = already = absent = moved = 0
        for f in fixes:
            sym, qe, slot = f["sym"], str(f["qe"]), SLOT[f["basis"]]
            row = (d.get(sym) or {}).get(qe)
            if row is None or len(row) <= slot:
                absent += 1
                continue
            cur = row[slot]
            if cur is not None and _same(cur, f["fixed"]):
                already += 1
                continue
            if cur is None or round(abs(cur - f["was"]), 6) > TOL:
                moved += 1
                print("  MOVED-ON %s %s %s: stored %s != was %s — left alone"
                      % (sym, qe, f["basis"], cur, f["was"]))
                continue
            print("  %s %s %s: %s -> %s" % (sym, qe, f["basis"], cur, f["fixed"]))
            if apply:
                row[slot] = f["fixed"]
                d[sym][qe] = row
            towrite += 1
        print("  [%s] to-write %d | already-correct %d | cell-absent %d | moved-on %d"
              % (rel, towrite, already, absent, moved))
        if apply and towrite:
            json.dump(d, open(path, "w"), separators=(",", ":"))
            print("  wrote %s" % rel)
    if not apply:
        print("\n(dry run — pass --apply to write)")


if __name__ == "__main__":
    main()
