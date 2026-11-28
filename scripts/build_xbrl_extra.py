# -*- coding: utf-8 -*-
"""DEEP offline re-parse of the NSE XBRL cache — the ~200 tags per filing the other
builders never read. Phase 2 of the stock-page upgrade (memory: project-stocks-stockpage-v2).

Same cache, same conventions as build_revop.py (READ THAT FIRST — file→(symbol,quarter)
mapping, OneD/FourD current-quarter contexts, NatureOfReport basis detection, rupees→crore,
scale_fix ledger, latest-filing-wins). This builder adds, per (symbol, quarter, basis):

  P&L detail   eps_b/eps_d (₹ per share), oi, fc, dep, tax, tax_c, tax_d, exc, pbt, pbet,
               emp, mat, oci
  Balance sheet (instant context OneI/FourI, present in half-yearly/annual filings)
               assets, eq (owners, falls back to Equity), borr (cur+noncur), cash, invnt,
               rec, pay, ppe, cwip, invst
  Cash flow    cfo, cfi, cff, capex, divp + cf_d (the tagged period's length in DAYS —
               filers tag CF against quarter, H1 or FY periods; consumers must read cf_d,
               never assume the quarter)
  Segments     seg: [[name, revenue, result], …] (result = SegmentProfitLossBeforeTaxAnd-
               FinanceCosts, falls back to SegmentProfitBeforeTax)
  Banking      gnpa_pct, nnpa_pct, cet1, car, roa (ratios as filed), dep_amt, adv, int_exp
  Meta         aud 'A'/'U', qual 1 when the auditor declaration mentions a qualification

CONTEXT RULES (the part that bit the first attempt):
  - Quarter facts live ONLY in OneD/FourD (validated 3-month duration). Other quarter-length
    contexts (TwoD/ThreeD…) are the COMPARATIVE quarters — reading them would file year-ago
    numbers under the current quarter. Never scan "any quarter-length context".
  - Balance sheet facts live in the instant contexts OneI/FourI; the instant date must equal
    the matching D-context's endDate.
  - Cash-flow facts may be tagged to OneD/FourD or to a longer YTD context ending at the
    same quarter end; the LONGEST such period wins and its day-count is stored as cf_d.
  - Segment facts live in OneSegment<n>D / FourSegment<n>D (same naming family as the NBFC
    OtherRevenueFromOperations components in build_revop).

Output: scripts/xbrl_extra.json = { SYM: { "QE": {"s": {...}, "c": {...}}, ... } }
        (₹ crore, EPS in ₹, ratios in %; latest filing wins per FIELD, so a corrigendum
        that re-tags only two lines can't null out the rest)

Run:  python -X utf8 scripts/build_xbrl_extra.py [--limit N] [--fresh]
Resumable: checkpoints to scripts/_xtra_progress.json every 10k files.
"""
import os, re, sys, json, datetime, concurrent.futures, html as html_lib
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scale_fix
import xbrl_symbol
import bse_resolve
import xtra_fc_fix
import xtra_cell_fix

HERE = os.path.dirname(os.path.abspath(__file__))
# XBRL_CACHE override: the nightly top-up routine runs from its OWN worktree (one writer per
# tree) but reads the single 5.9-GB (104k-file) cache that lives in the main checkout — see xtra_nightly.py.
CACHE = os.environ.get("XBRL_CACHE") or os.path.join(HERE, "_xbrl_cache")
OUT = os.path.join(HERE, "xbrl_extra.json")
PROG = os.path.join(HERE, "_xtra_progress.json")
SEEN = os.path.join(HERE, "_xtra_seen.json")
REVOP = os.path.join(HERE, "revop_fundamentals.json")

# MIN_QE was 20180101 — but a filing uses the taxonomy current when it was SUBMITTED, and the
# results list carries real XBRL URLs for 374 quarters of 2017 and 2 of 2016 (late / revised
# filings submitted in 2018+). Scoping by period threw those away (memory:
# feedback-xbrl-taxonomy-follows-submission). The cache itself starts at 2018 filenames.
MIN_QE, MAX_QE = 20160101, 20261231
CR = 1e7
NS = r"in-(?:bse-fin|capmkt)"
# Provenance: a basis-cell WITHOUT a `src` key is XBRL-parsed by this builder. Cells written by
# the archive-HTML route (xtra_nse_html.py, `src: nse-html:…`) or the Moneycontrol route
# (xtra_mc.py, `src: mc:…`) carry one; this builder outranks both and replaces such a cell whole
# when the same (symbol, quarter, basis) shows up in a cache file, and a full rebuild seeds itself
# from them so a --fresh run cannot drop the pre-2018 block.
SRC_KEY = "src"
# Filenames fetched from NSE's SME board (index=sme) by fetch_sme_xbrl.py (§148). Older SME
# "Yearly" files carry NO DateOfStartOfReportingPeriod fact and a context block that says Jan-Mar
# while OneD holds the 6-month H2 — so for these files a Half-yearly/Yearly filing is BS-only.
SME_FILES_PATH = os.path.join(HERE, "xbrl_sme_files.json")
try:
    SME_FILES = set(json.load(open(SME_FILES_PATH)))
except (OSError, ValueError):
    SME_FILES = set()

RE_SYM = re.compile(r'<xbrli:identifier scheme="http://www\.nseindia\.com/NSESymbol">([^<]+)</xbrli:identifier>')
RE_SYM2 = re.compile(r'<' + NS + r':Symbol contextRef="OneD"[^>]*>([^<]+)<')
RE_TS = re.compile(r"(\d{12,14})")
RE_CTX_BLOCK = re.compile(r'<xbrli:context id="([^"]+)"[^>]*>(.*?)</xbrli:context>', re.DOTALL)
RE_INSTANT = re.compile(r"<xbrli:instant>(\d{4}-\d{2}-\d{2})<")
RE_STARTEND = re.compile(r"<xbrli:startDate>(\d{4}-\d{2}-\d{2})</xbrli:startDate>\s*<xbrli:endDate>(\d{4}-\d{2}-\d{2})<", re.DOTALL)
# older INDAS files carry the period as facts instead of inside the context block
RE_DATE = {c: {b: re.compile(r"DateOf" + b + r'OfReportingPeriod contextRef="' + c + r'"[^>]*>(\d{4}-\d{2}-\d{2})')
               for b in ("Start", "End")} for c in ("OneD", "FourD")}
RE_NAT = re.compile(r'NatureOfReportStandaloneConsolidated contextRef="([^"]+)"[^>]*>([^<]+)<')
# BANKING-taxonomy period declaration (no context block, no start date — see parse_file)
RE_RQ = re.compile(r'ReportingQuarter contextRef="OneD"[^>]*>([^<]+)<')
RE_FYSTART = re.compile(r'DateOfStartOfFinancialYear contextRef="OneD"[^>]*>(\d{4}-\d{2}-\d{2})<')
RE_AUD = re.compile(r'WhetherResultsAreAuditedOrUnaudited contextRef="[^"]+"[^>]*>([^<]+)<')
RE_QUAL = re.compile(r"DeclarationOfUnmodifiedOpinionOrStatementOnImpactOfAuditQualification[^>]*>[^<]{0,300}?[Qq]ualif")
# Segment facts live in per-segment contexts named (One|Four)Reportable<seg><col>D (or
# ...Segment<n>D in some vintages). The <col> variants carry comparative periods too, so a
# segment context only counts when its period EQUALS the OneD current quarter.
RE_SEGCID = re.compile(r"^(One|Four)(?:Reportable|Segment)\d+D$")

# ---- tag tables: short key -> XBRL local names to try, in order ------------------------------
PNL = {  # quarter money, ₹ -> cr
    "oi": ["OtherIncome"], "fc": ["FinanceCosts"],
    # trailing name = the NON-Ind-AS spelling (NSE "NONINDAS" files — every SME half-year / quarter,
    # older small filers — and BSE's "NonBanking" / "IFOtherthan" SME files); same rule as below,
    # it only applies where the Ind-AS tag is absent (build_revop.metrics_for reads both, §205)
    "dep": ["DepreciationDepletionAndAmortisationExpense", "DepreciationAndAmortisationExpense"],
    "tax": ["TaxExpense"], "tax_c": ["CurrentTax"], "tax_d": ["DeferredTax"],
    # trailing names are the BANKING-taxonomy spellings (measured on KTKBANK/HDFCBANK files
    # 2026-09-05); facts_by_ctx takes the first name that has any facts, so they only apply
    # where the Ind-AS tag is absent
    "exc": ["ExceptionalItemsBeforeTax", "ExceptionalItems"],
    "pbt": ["ProfitBeforeTax", "ProfitLossBeforeTax", "ProfitOrLossBeforeTax",
            "ProfitLossFromOrdinaryActivitiesBeforeTax"],
    # non-Ind-AS: "Profit before exceptional and extraordinary items and tax" — the pre-exceptional line
    "pbet": ["ProfitBeforeExceptionalItemsAndTax", "ProfitBeforeExceptionalAndExtraordinaryItemsAndTax"],
    "emp": ["EmployeeBenefitExpense", "EmployeesCost"], "mat": ["CostOfMaterialsConsumed"],
    "oci": ["OtherComprehensiveIncomeNetOfTaxes"],
    "assoc": ["ShareOfProfitLossOfAssociatesAndJointVenturesAccountedForUsingEquityMethod"],
    "nci": ["ProfitOrLossAttributableToNonControllingInterests",
            "ProfitLossAttributableToNonControllingInterests"],
    "dep_amt": ["Deposits"], "adv": ["Advances"], "int_exp": ["InterestExpended"],
}
EPS = {  # quarter, ₹ per share — NOT crore-scaled
    "eps_b": ["BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
              "BasicEarningsPerShareAfterExtraordinaryItems",
              "BasicEarningsPerShareBeforeExtraordinaryItems"],
    "eps_d": ["DilutedEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
              "DilutedEarningsPerShareAfterExtraordinaryItems",
              "DilutedEarningsPerShareBeforeExtraordinaryItems"],
}
RATIO = {  # quarter, % / ratio as filed
    "gnpa_pct": ["PercentageOfGrossNpa"], "nnpa_pct": ["PercentageOfNpa"],
    "cet1": ["CET1Ratio"], "car": ["CapitalAdequacyRatio"], "roa": ["ReturnOnAssets"],
}
BS = {  # instant, ₹ -> cr; tuple entries are summed when at least one part is present
    "assets": ["Assets"], "eq": ["EquityAttributableToOwnersOfParent", "Equity", "ShareholdersFunds"],
    "sc": ["EquityShareCapital", "ShareCapital"],        # Screener "Equity Capital"
    "oeq": ["OtherEquity", "ReservesAndSurplus"],        # Screener "Reserves"
    "cash": ["CashAndCashEquivalents"], "invnt": ["Inventories"],
    # trailing names = the NON-Ind-AS (in-bse-fin "NONINDAS") spellings SME and older small
    # filers use (runbook §148) — facts_by_ctx takes the first name with any facts, so they only
    # apply where the Ind-AS tag is absent
    "ppe": ["PropertyPlantAndEquipment", "TangibleAssets"],
    "cwip": ["CapitalWorkInProgress", "TangibleAssetsCapitalWorkInProgress",
             "PropertyPlantAndEquipmentCapitalWorkInProgress"],   # INTEGRATED non-Ind-AS spelling
    "gw": ["Goodwill"], "intg": ["OtherIntangibleAssets", "IntangibleAssets"],
    "iuad": ["IntangibleAssetsUnderDevelopment", "IntangibleAssetsUnderDevelopmentOrWorkInProgress"],
    # Screener's "Fixed Assets" = PP&E + Investment Property + Goodwill + Other Intangibles (measured
    # 2026-09-23 against screener on DBREALTY/OBEROIRLTY/PHOENIXLTD/DLF/INA/TCS/RELIANCE, runbook §148c)
    "invprop": ["InvestmentProperty"],
    # also inside Screener's Fixed Assets (measured 2026-09-23: LLOYDSENGG FY26 con 355.1 + biological 75.8 =
    # Screener 431; ASPINWALL 84.6 + 4.8 = 89; non-Ind-AS ProducingProperties closes the 5 SME subtotals
    # PropertyPlantAndEquipmentAndIntangibleAssets that our parts missed)
    "bio": ["BiologicalAssetsOtherThanBearerPlants"],
    "prodprop": ["ProducingProperties"],
}
BS_SUM = {
    "borr": ["BorrowingsCurrent", "BorrowingsNoncurrent"],
    "blt": ["BorrowingsNoncurrent"],                     # Screener "Long term Borrowings"
    "bst": ["BorrowingsCurrent"],                        # Screener "Short term Borrowings"
    "rec": ["TradeReceivablesCurrent", "TradeReceivablesNoncurrent"],
    "pay": ["TradePayablesCurrent", "TradePayablesNoncurrent",
            "TradePayablesCurrentMicroAndSmallEnterprises", "TradePayablesCurrentOtherThanMicroAndSmallEnterprises"],
    "invst": ["CurrentInvestments", "NoncurrentInvestments"],
}
# NON-Ind-AS spellings of the BS_SUM groups — used ONLY when no part of the Ind-AS group is
# present in the filing, so a filing carrying both vocabularies can never be double-counted (§148)
BS_SUM_ALT = {
    "borr": ["LongTermBorrowings", "ShortTermBorrowings"],
    "blt": ["LongTermBorrowings"],
    "bst": ["ShortTermBorrowings"],
    "rec": ["TradeReceivables"],
    "pay": ["OutstandingDuesOfMicroEnterprisesAndSmallEnterprises",
            "OutstandingDuesOfCreditorsOtherThanMicroEnterprisesAndSmallEnterprises"],
}
CF = {  # duration ending at the quarter end; ₹ -> cr
    "cfo": ["CashFlowsFromUsedInOperatingActivities"],
    "cfi": ["CashFlowsFromUsedInInvestingActivities"],
    "cff": ["CashFlowsFromUsedInFinancingActivities"],
    "divp": ["DividendsPaidClassifiedAsFinancingActivities"],
    "cf_tax": ["IncomeTaxesPaidRefundClassifiedAsOperatingActivities"],
}
RE_CAPEX = re.compile(r"<" + NS + r':(PurchaseOfPropertyPlantAndEquipment\w*) contextRef="([^"]+)"[^>]*>([-0-9.eE+]+)<')

# LIFE insurers (INTEGRATED_FILING_LI_*, user 2026-11-17, runbook §245): the file tags TWO tax blocks — the
# policyholders' (revenue) account as CurrentTax / DefferedTax [sic] and the SHAREHOLDERS' (P&L) account, the one
# that sits between ProfitLossBeforeTax and the profit after tax, as CurrentTaxes / DefferedTaxes [sic]
# (HDFCLIFE Jun-2025: PBT 563.58 - 15.23 - 0 = PAT 548.35; policyholders' CurrentTax 40.22). tax_c / tax_d = shareholders'.
# tax = the shareholders' total "Provisions for tax" = ProvisionsForTaxes (policyholders' total = ProvisionForTax).
LI_TAX = {"tax": ["ProvisionsForTaxes"], "tax_c": ["CurrentTaxes"], "tax_d": ["DefferedTaxes"]}

ALL_NAMES = sorted({n for d in (PNL, EPS, RATIO, BS, CF, LI_TAX) for names in d.values() for n in names}
                   | {n for d in (BS_SUM, BS_SUM_ALT) for names in d.values() for n in names})
RE_FACT = {n: re.compile(r"<" + NS + r":" + n + r' contextRef="([^"]+)"[^>]*>([-0-9.eE+]+)<') for n in ALL_NAMES}
RE_SEGDESC = re.compile(r'DescriptionOfReportableSegment contextRef="([^"]+)"[^>]*>([^<]+)<')
RE_SEGREV = re.compile(r"<" + NS + r':SegmentRevenue contextRef="([^"]+)"[^>]*>([-0-9.eE+]+)<')
RE_SEGRES = re.compile(r"<" + NS + r':(?:SegmentProfitLossBeforeTaxAndFinanceCosts|SegmentProfitBeforeTax) contextRef="([^"]+)"[^>]*>([-0-9.eE+]+)<')


def ts_key(fname):
    m = RE_TS.search(fname)
    if not m:
        return fname
    d = m.group(1)
    if len(d) == 14:  # DDMMYYYYHHMMSS -> YYYYMMDDHHMMSS
        return d[4:8] + d[2:4] + d[0:2] + d[8:]
    return d


def days_between(s, e):
    a = datetime.date(int(s[:4]), int(s[5:7]), int(s[8:10]))
    b = datetime.date(int(e[:4]), int(e[5:7]), int(e[8:10]))
    return (b - a).days


def facts_by_ctx(xml, names):
    """{ctx: value} for the first tag name in `names` that has any facts."""
    for n in names:
        found = {}
        for ctx, raw in RE_FACT[n].findall(xml):
            try:
                found.setdefault(ctx, float(raw))
            except ValueError:
                pass
        if found:
            return found
    return {}


def bs_sums(xml, icid, row, money):
    """BS_SUM groups at instant context icid; the NON-Ind-AS group only when the Ind-AS one is absent."""
    for key, parts in BS_SUM.items():
        for group in (parts, BS_SUM_ALT.get(key) or []):
            tot, seen = 0.0, False
            for n in group:
                f = facts_by_ctx(xml, [n])
                if icid in f:
                    tot += f[icid]; seen = True
            if seen:
                row[key] = money(tot)
                break



RE_GI = re.compile(r"<" + NS + r":(?:NetPremiumWritten|GrossPremiumsWritten)\b")


def owners_eq(xml, fname, icid, row, basis):
    """eq = OWNERS' net worth (runbook §237). Two taxonomies put another line where the old
    fallback looked, and nothing in the stored cell can tell them apart afterwards:
      - general-insurance files (INTEGRATED_FILING_GI_*): `ShareholdersFunds` is the balance-sheet
        line "Fair value change account - shareholders' funds" (GICRE Mar-2023 con 9,188.74 =
        the PDF's FV-change line; share capital 877.20 + reserves 35,118.79 is the net worth);
      - NBFC-taxonomy CONSOLIDATED files: `Equity` is TOTAL equity incl. non-controlling
        interests — no owners' tag exists (BAJAJFINSV Sep-2023 con: Equity 84,943.40 = owners
        50,872.69 + NCI 34,070.71, all three printed in the result PDF).
    In those files, with no EquityAttributableToOwnersOfParent fact, eq = share capital + other
    equity from the same filing; with a part missing an NBFC eq is dropped (never a wrong line).
    Cells stored before this rule are corrected per cell in xtra_cell_fix.json. Life-insurance
    files are left alone: there ShareholdersFunds is the real total."""
    # a share-capital fact of 0 beside a positive total and other equity is a tagging slip, not a figure
    # (GODIGIT / STARHEALTH / NIVABUPA Sep-2026 GI files: sc 0, while eq - oeq = 925.15 / 588.62 / 1,849.64
    # = the printed share capital = SHP shares x Rs 10) — drop it rather than serve sc 0
    if row.get("sc") == 0 and row.get("oeq") is not None and abs(row["eq"] - row["oeq"]) > 0.5:
        row.pop("sc")
    if icid in facts_by_ctx(xml, ["EquityAttributableToOwnersOfParent"]):
        return
    up = os.path.basename(fname).upper()
    gi = "_GI_" in up or (RE_GI.search(xml) is not None and "_LI_" not in up)
    nbfc_c = "NBFC" in up and basis == "c"
    if not (gi or nbfc_c):
        return
    if row.get("sc") and row.get("oeq") is not None:
        row["eq"] = round(row["sc"] + row["oeq"], 2)
    elif nbfc_c:
        row.pop("eq", None)
    # a GI file with no share-capital fact keeps its eq: the Ind-AS-format insurers (GODIGIT Sep-2026
    # prints Equity 925.15 + Other equity 7,212.24 = Total equity 8,137.39 = eq) tag the real total


def parse_bs_only(xml, fname, sym, ctx, end):
    """A filing whose OWN reporting-period facts span > 100 days (SME half-year / yearly results,
    INTEGRATED half-year statements — runbook §148). Its P&L / cash flow are 6- or 12-month figures
    and must never be filed under a quarter, but its balance sheet is an instant dated at the period
    end and is exactly as valid as a quarterly filer's. Emits ONLY BS fields, from the OneI/FourI
    instants dated `end`; basis from NatureOfReport on the matching D context."""
    qe = int(end.replace("-", ""))
    if not (MIN_QE <= qe <= MAX_QE):
        return None
    nat = {cid: v.strip().lower() for cid, v in RE_NAT.findall(xml)}
    sc = scale_fix.factor(fname) or 1.0
    out = {"sym": sym, "qe": qe, "ts": ts_key(fname), "s": {}, "c": {}, "bso": True}

    def money(v):
        return round(v / sc / CR, 2)

    used = set()
    for dcid in ("OneD", "FourD"):
        icid = dcid[:-1] + "I"
        inst = ctx.get(icid)
        if not (inst and inst[0] == "I" and inst[1] == end):
            continue
        b = "c" if "consol" in nat.get(dcid, nat.get("OneD", "")) else "s"
        if b in used:
            continue                      # same basis twice — the first (OneI) wins
        used.add(b)
        row = out[b]
        if "NONINDAS" in fname.upper():
            row["tx"] = "na"
        for key, names in BS.items():
            f = facts_by_ctx(xml, names)
            if icid in f:
                row[key] = money(f[icid])
        bs_sums(xml, icid, row, money)
        if row.get("eq") is not None:
            owners_eq(xml, fname, icid, row, b)
    # ---- cash flow (2026-11-28): the same rule as a quarterly filing — any plain D context ending at the period end,
    # the LONGEST wins, its length stored as cf_d (a March SME / integrated file tags the YEAR's cash flow on FourD, a
    # September one the Apr-Sep half on OneD). Only for a single-basis file with a balance sheet read above; before this
    # an SME company's yearly cash flow was dropped whenever its OneD was the half (KALYANI-BSE FY25/26, FOCUS-BSE FY24-26).
    if len(used) == 1:
        b = next(iter(used))
        cf_ctx = {cid: days_between(c[1], c[2]) for cid, c in ctx.items()
                  if cid in ("OneD", "FourD") and c[0] == "D" and c[2] == end and days_between(c[1], c[2]) > 0
                  and ("consol" in nat.get(cid, nat.get("OneD", ""))) == (b == "c")}
        capex_by_ctx = {}
        for _tag, ccid, raw in RE_CAPEX.findall(xml):
            try:
                capex_by_ctx.setdefault(ccid, float(raw))
            except ValueError:
                pass
        best = (0, {})
        for key, names in CF.items():
            for ccid, val in facts_by_ctx(xml, names).items():
                d = cf_ctx.get(ccid)
                if not d:
                    continue
                if d > best[0]:
                    best = (d, {})
                if d == best[0]:
                    best[1][key] = money(val)
                    if ccid in capex_by_ctx:
                        best[1]["capex"] = money(capex_by_ctx[ccid])
        if best[1] and out[b]:
            out[b].update(best[1])
            out[b]["cf_d"] = best[0]
    for b in ("s", "c"):
        if out[b] == {"tx": "na"}:
            out[b] = {}
    if not out["s"] and not out["c"]:
        return None
    return out


def parse_file(path, fname, sym_override=None):
    xml = open(path, encoding="utf-8", errors="replace").read()
    sm = RE_SYM.search(xml) or RE_SYM2.search(xml)
    if not sm and not sym_override:
        return None
    # XBRL escapes '&' — upper-casing the RAW capture keyed M&M as "M&AMP;M" (13 ledger keys, 267
    # Nifty-500 quarters invisible; the §115 phantom class, fixed in build_revop but not here).
    # sym_override: the caller already proved the company (fetch_bse_results_xbrl: the file's own ScripCode) —
    # BSE result files carry no NSE symbol ("NOTLISTED"/"NA"/absent).
    sym = sym_override or html_lib.unescape(sm.group(1).strip()).upper()
    sym = sym if sym_override else xbrl_symbol.resolve(sym, xml)          # §177: "NOTLISTED"/"NA" placeholder -> NSE symbol by ISIN, else skip
    if not sym:
        return None
    sym = sym.upper()
    if not sym_override:
        # §203: the site's page for this ticker can be a BSE company of another issuer — KEL is Kotia Enterprises
        # (BSE 539599) since NSE's KEL, Kundan Edifice, stopped trading; that filing is never keyed under it
        mi = xbrl_symbol.RE_ISIN.search(xml)
        if bse_resolve.nse_blocked_under(sym, mi.group(1) if mi else None):
            return None

    # ---- contexts --------------------------------------------------------------------------
    ctx = {}  # cid -> ('I', date) | ('D', start, end)
    for m in RE_CTX_BLOCK.finditer(xml):
        cid, body = m.group(1), m.group(2)
        mi = RE_INSTANT.search(body)
        if mi:
            ctx[cid] = ("I", mi.group(1))
            continue
        ms = RE_STARTEND.search(body)
        if ms:
            ctx[cid] = ("D", ms.group(1), ms.group(2))
    for cid in ("OneD", "FourD"):          # older files: period tagged as facts, not in the block
        if cid not in ctx:
            s = RE_DATE[cid]["Start"].search(xml)
            e = RE_DATE[cid]["End"].search(xml)
            if s and e:
                ctx[cid] = ("D", s.group(1), e.group(1))
    # BANKING taxonomy 2018-2022 (measured 2026-09-05 on BANDHANBNK/SBIN/HDFCBANK/KTKBANK files):
    # NO <xbrli:context> block at all and NO DateOfStartOfReportingPeriod. The quarter is declared
    # by ReportingQuarter ("Third quarter") + DateOfEndOfReportingPeriod, and OneD holds the
    # QUARTER (HDFCBANK Dec-2020 OneD PAT 8,758 cr = the quarter; FourD 22,930 cr = the 9-month
    # YTD, same basis — FourD is YTD in this taxonomy, not the other basis, and has no start date
    # so the 3-month rule below leaves it out). Every bank quarter through 2022 was missing from
    # the ledger because of this (1,500 Nifty-500 quarter-holes, SBIN/HDFCBANK/… 20+ each).
    if "OneD" not in ctx:
        rq = RE_RQ.search(xml)
        e = RE_DATE["OneD"]["End"].search(xml)
        fy = RE_FYSTART.search(xml)
        if rq and e and fy:
            # ReportingQuarter names the FILING, not the slot: "Half yearly" (Sep) and "Yearly"
            # (Mar) files still carry the QUARTER in OneD — KTKBANK Mar-2019 OneD 61.73 = stored
            # std, FourD 477.24 = FY; BANKBARODA Sep-2019 con OneD 853.82 = stored 853.41,
            # FourD 1,679.95 = H1 (measured 2026-09-05).
            q_n = {"first": 1, "second": 2, "half": 2, "third": 3, "fourth": 4,
                   "yearly": 4, "annual": 4}.get(rq.group(1).strip().lower().split()[0])
            end = e.group(1)
            fys = fy.group(1)
            # the end date must sit exactly q_n quarters after the FY start (Apr-1 -> Jun-30 / Sep-30 / Dec-31 / Mar-31)
            if q_n:
                fy_y, fy_m = int(fys[:4]), int(fys[5:7])
                em = fy_m + 3 * q_n - 1
                ey = fy_y + (em - 1) // 12
                em = (em - 1) % 12 + 1
                last = {1: 31, 2: 29 if ey % 4 == 0 else 28, 3: 31, 4: 30, 5: 31, 6: 30, 7: 31, 8: 31, 9: 30, 10: 31, 11: 30, 12: 31}[em]
                if end == "%04d-%02d-%02d" % (ey, em, last):
                    sm_ = em - 2
                    sy = ey + (sm_ - 1) // 12
                    sm_ = (sm_ - 1) % 12 + 1
                    ctx["OneD"] = ("D", "%04d-%02d-01" % (sy, sm_), end)

    # ---- current-quarter bases (OneD/FourD ONLY — everything else is a comparative) --------
    nat = {cid: v.strip().lower() for cid, v in RE_NAT.findall(xml)}
    bases = {}  # cid -> 's'|'c'
    one = ctx.get("OneD")
    # The filing's OWN reporting-period facts outrank the context block: SME half-year files
    # declare OneD as Jul-Sep in the block while DateOf{Start,End}OfReportingPeriod say Apr-Sep
    # and the money is the 6-month figure (measured 2026-09-23, TRUST/GGBL Sep-2024, §148).
    fs_, fe_ = RE_DATE["OneD"]["Start"].search(xml), RE_DATE["OneD"]["End"].search(xml)
    # ...except a start fact that is the block's own start with DAY and MONTH swapped — a typing slip, not a
    # half-year (ICICIPRULI Dec-2025 s/c, HDFCLIFE Dec-2025 c: fact 2025-01-10, block 2025-10-01 -> a 355-day
    # "period" sent the whole quarter's P&L to parse_bs_only; measured 2026-11-19, runbook §245)
    if fs_ and one and one[0] == "D":
        f1, b1 = fs_.group(1), one[1]
        if f1 != b1 and f1[:4] == b1[:4] and f1[5:7] == b1[8:10] and f1[8:10] == b1[5:7]:
            fs_ = None
    if fs_ and fe_ and days_between(fs_.group(1), fe_.group(1)) > 100:
        return parse_bs_only(xml, fname, sym, ctx, fe_.group(1))
    if one and one[0] == "D" and days_between(one[1], one[2]) > 100:
        return parse_bs_only(xml, fname, sym, ctx, one[2])
    if fname in SME_FILES:
        rq = (RE_RQ.search(xml).group(1).strip().lower() if RE_RQ.search(xml) else "")
        if rq.startswith(("half", "yearly", "annual")):
            inst = ctx.get("OneI")
            end = fe_.group(1) if fe_ else (inst[1] if inst and inst[0] == "I" else None)
            return parse_bs_only(xml, fname, sym, ctx, end) if end else None
    if not (one and one[0] == "D" and 0 < days_between(one[1], one[2]) <= 100):
        return None
    qe = int(one[2].replace("-", ""))
    if not (MIN_QE <= qe <= MAX_QE):
        return None
    one_nat = nat.get("OneD", "")
    bases["OneD"] = "c" if "consol" in one_nat else "s"
    four = ctx.get("FourD")
    if four and four[0] == "D" and 0 < days_between(four[1], four[2]) <= 100 and four[2] == one[2]:
        four_nat = nat.get("FourD", "")
        if four_nat:
            bases["FourD"] = "c" if "consol" in four_nat else "s"
        else:
            bases["FourD"] = "s" if bases["OneD"] == "c" else "c"
    if len(bases) == 2 and bases["OneD"] == bases["FourD"]:
        del bases["FourD"]                 # same basis twice — trust OneD

    sc = scale_fix.factor(fname) or 1.0
    # per-share tags keep their filed value unless the entry says the filer scaled them too —
    # 36 of 37 armed filings filed a correct EPS beside x10^k money (scale_fix.eps_factor)
    sc_eps = scale_fix.eps_factor(fname) or 1.0
    out = {"sym": sym, "qe": qe, "ts": ts_key(fname), "s": {}, "c": {}}

    def money(v):
        return round(v / sc / CR, 2)

    na = "NONINDAS" in fname.upper()
    li = "_LI_" in os.path.basename(fname).upper()
    for cid, b in bases.items():
        row = out[b]
        if na:
            row["tx"] = "na"
        for key, names in PNL.items():
            f = facts_by_ctx(xml, names)
            if cid in f:
                row[key] = money(f[cid])
        if li:
            for key, names in LI_TAX.items():
                f = facts_by_ctx(xml, names)
                if cid in f:
                    row[key] = money(f[cid])
                else:
                    row.pop(key, None)      # never leave the policyholders' figure under a shareholders' key
        for key, names in EPS.items():
            f = facts_by_ctx(xml, names)
            if cid in f:
                row[key] = round(f[cid] / sc_eps, 2)
        for key, names in RATIO.items():
            f = facts_by_ctx(xml, names)
            if cid in f:
                v = f[cid]
                if v == 0:
                    continue   # recent bank filings zero these tags and disclose only in the PDF —
                               # a literal 0.00% GNPA/CET1/ROA does not exist; 0 means "not disclosed"
                # Filers tag ratios either as percent (5.84) or as a fraction (0.0584).
                # GNPA/NNPA/CET1/CAR are structurally >1% when quoted as percent, so ≤1 means
                # fraction. Quarterly ROA in percent is itself <1, so its fraction cut is 0.03.
                if key == "roa":
                    if abs(v) < 0.03:
                        v *= 100
                elif abs(v) <= 1:
                    v *= 100
                row[key] = round(v, 2)

        # balance sheet: the matching instant context, dated exactly at this quarter end
        icid = cid[:-1] + "I"              # OneD -> OneI, FourD -> FourI
        inst = ctx.get(icid)
        if inst and inst[0] == "I" and inst[1] == one[2]:
            for key, names in BS.items():
                f = facts_by_ctx(xml, names)
                if icid in f:
                    row[key] = money(f[icid])
            bs_sums(xml, icid, row, money)
            if row.get("eq") is not None:
                owners_eq(xml, fname, icid, row, b)

    # ---- cash flow: any plain D context ending at the quarter end; longest period wins ------
    cf_ctx = {}  # cid -> days
    for cid, c in ctx.items():
        if c[0] == "D" and c[2] == one[2]:
            d = days_between(c[1], c[2])
            if d > 0:
                cf_ctx[cid] = d
    if cf_ctx:
        per_basis = {}  # basis -> (days, {key: val})
        capex_by_ctx = {}
        for tag, ccid, raw in RE_CAPEX.findall(xml):
            try:
                capex_by_ctx.setdefault(ccid, float(raw))
            except ValueError:
                pass
        for key, names in CF.items():
            for ccid, val in facts_by_ctx(xml, names).items():
                if ccid not in cf_ctx:
                    continue
                b = bases.get(ccid)
                if b is None:              # a YTD context: attributable only in single-basis filings
                    if len(bases) != 1:
                        continue
                    b = next(iter(bases.values()))
                d = cf_ctx[ccid]
                cur = per_basis.get(b)
                if cur is None or d > cur[0]:
                    per_basis[b] = (d, {})
                    cur = per_basis[b]
                if d == cur[0]:
                    cur[1][key] = money(val)
                    if ccid in capex_by_ctx:
                        cur[1]["capex"] = money(capex_by_ctx[ccid])
        for b, (d, vals) in per_basis.items():
            if vals:
                out[b].update(vals)
                out[b]["cf_d"] = d

    # ---- segments (only contexts whose period IS the current quarter — cols 2+ are
    #      comparatives with the same segment name and must not shadow the current one) -------
    segdesc = {cid: v.strip() for cid, v in RE_SEGDESC.findall(xml) if RE_SEGCID.match(cid)}
    if segdesc:
        segrev = {c: v for c, v in RE_SEGREV.findall(xml)}
        segres = {c: v for c, v in RE_SEGRES.findall(xml)}
        per_basis = {}
        for cid, name in sorted(segdesc.items()):
            c = ctx.get(cid)
            if not (c and c[0] == "D" and c[1] == one[1] and c[2] == one[2]):
                continue
            b = bases.get(("OneD" if cid.startswith("One") else "FourD"))
            if b is None:
                continue
            try:
                rv = money(float(segrev[cid])) if cid in segrev else None
                rs = money(float(segres[cid])) if cid in segres else None
            except ValueError:
                continue
            if rv is None and rs is None:
                continue
            # revenue and result arrive in PARALLEL context groups (Reportable1xD carries
            # SegmentRevenue, Reportable2xD the result), each re-declaring the segment name —
            # merge by name, never emit a second row for the same segment
            rows = per_basis.setdefault(b, [])
            for r in rows:
                if r[0] == name[:40]:
                    if r[1] is None: r[1] = rv
                    if r[2] is None: r[2] = rs
                    break
            else:
                rows.append([name[:40], rv, rs])
        for b, rows in per_basis.items():
            if rows:
                out[b]["seg"] = rows[:12]

    # ---- audited / qualification flags ------------------------------------------------------
    ma = RE_AUD.search(xml)
    if ma:
        aud = "U" if "un" in ma.group(1).strip().lower()[:2] else "A"
        for b in bases.values():
            out[b]["aud"] = aud
    if RE_QUAL.search(xml):
        for b in bases.values():
            out[b]["qual"] = 1

    for b in ("s", "c"):
        if out[b] == {"tx": "na"}:
            out[b] = {}
    if not out["s"] and not out["c"]:
        return None
    return out


def _worker(fname):
    try:
        return parse_file(os.path.join(CACHE, fname), fname)
    except Exception:
        return None


def seed_from_sources():
    """Non-XBRL basis-cells (those carrying `src`) of the committed ledger — the pre-2018 block
    written by xtra_nse_html.py / xtra_mc.py. Read from the raw file, else the .gz."""
    import gzip
    try:
        if os.path.exists(OUT):
            old = json.load(open(OUT))
        elif os.path.exists(OUT + ".gz"):
            old = json.loads(gzip.decompress(open(OUT + ".gz", "rb").read()))
        else:
            return {}
    except Exception:
        return {}
    data, n = {}, 0
    for sym, qs in old.items():
        for qe, cell in qs.items():
            keep = {b: d for b, d in cell.items() if isinstance(d, dict) and SRC_KEY in d}
            if keep:
                data.setdefault(sym, {})[qe] = keep
                n += len(keep)
    print("seeded %d sourced basis-cells (%d symbols) from the existing ledger" % (n, len(data)))
    return data


def union_committed(data):
    """A FULL rebuild reads only THIS machine's cache. The committed .gz also carries cells the
    cloud nightly (§50) extracted from filings that never reached this cache — measured
    2026-09-05: 2,593 basis-cells, all Jul-Aug 2026 filings, i.e. the newest quarter dropped
    from 97% to 81% Nifty-500 coverage on a local rebuild. Add back every (symbol, quarter,
    basis) the parse did not produce; a cell the parse DID produce keeps the fresh value."""
    import gzip
    p = OUT + ".gz"
    if not os.path.exists(p):
        return
    try:
        old = json.loads(gzip.decompress(open(p, "rb").read()))
    except Exception as e:
        print("union-committed: could not read %s (%s)" % (os.path.basename(p), e))
        return
    migrate_keys(old)
    n = 0
    for sym, qs in old.items():
        for qe, cell in qs.items():
            tgt = data.setdefault(sym, {}).setdefault(qe, {})
            for b, d in cell.items():
                if isinstance(d, dict) and b not in tgt:
                    tgt[b] = d
                    n += 1
    print("union-committed: +%d basis-cells present only in the committed ledger" % n)


def migrate_keys(data):
    """Fold HTML-escaped keys ("M&AMP;M", the §115 phantom class) into their real symbol."""
    for k in [k for k in data if "&AMP;" in k.upper()]:
        real = html_lib.unescape(k.replace("&AMP;", "&amp;")).upper()
        tgt = data.setdefault(real, {})
        for qe, cell in data.pop(k).items():
            tc = tgt.setdefault(qe, {})
            for b, d in cell.items():
                if b not in tc or (SRC_KEY in tc[b] and SRC_KEY not in d):
                    tc[b] = d
        print("migrated ledger key %s -> %s" % (k, real))


def main():
    args = sys.argv[1:]
    limit = int(args[args.index("--limit") + 1]) if "--limit" in args else None
    fresh = "--fresh" in args
    incremental = "--incremental" in args

    files = sorted(os.listdir(CACHE), key=ts_key)      # ascending -> latest filing wins
    files = [f for f in files if ts_key(f)[:4] >= "2018"]
    if limit:
        files = files[-limit:]

    # --incremental (nightly top-up): process exactly the cache files not in the seen-set.
    # A set difference, NOT a count-index resume — a late-arriving filing whose timestamp sorts
    # BEFORE already-processed files would be silently skipped by an index and lost forever.
    seen = None
    if incremental:
        try:
            seen = set(json.load(open(SEEN)))
            data = json.load(open(OUT))
        except Exception:
            sys.exit("ABORT: --incremental needs both %s and %s (seed them from a full run)"
                     % (os.path.basename(SEEN), os.path.basename(OUT)))
        files = [f for f in files if f not in seen]
        total = len(files)
        print("incremental: %d new cache files, %d symbols in ledger" % (total, len(data)))
        if not files:
            nf = xtra_fc_fix.reassert(data) + xtra_cell_fix.reassert(data)
            if nf:
                json.dump(data, open(OUT, "w"), separators=(",", ":"))
                print("nothing new; xtra_fc_fix + xtra_cell_fix re-asserted %d cells" % nf)
            else:
                print("nothing new — ledger unchanged")
            return
        start_i = 0
    else:
        total = len(files)
        data, start_i = {}, 0
        if not fresh and not limit and os.path.exists(PROG):
            try:
                p = json.load(open(PROG))
                data = json.load(open(OUT))
                start_i = p.get("done", 0)
                print("resuming from %d/%d" % (start_i, total))
            except Exception:
                data, start_i = {}, 0
        if not data and not limit:
            # a FULL rebuild starts from the non-XBRL cells of the existing ledger (gz fallback), so
            # the archive-HTML / Moneycontrol block survives a --fresh re-parse of the cache
            data = seed_from_sources()
    migrate_keys(data)

    def accumulate(r):
        if not r:
            return
        cell = data.setdefault(r["sym"], {}).setdefault(str(r["qe"]), {})
        if r.get("bso"):
            # BS-only rows (long-period filings, §148) FILL ONLY: a quarterly filing's value for
            # the same instant always wins — measured 98% identical, and the 2% were filer errors
            # (GULFOILLUB Sep-25 assets x10, CGCL mis-dated period) or restatements
            for b in ("s", "c"):
                for k, v in r[b].items():
                    cell.setdefault(b, {}).setdefault(k, v)
            return
        for b in ("s", "c"):
            if r[b]:
                if cell.get(b, {}).get("pm") == 6:
                    # a PROVEN half-year's P&L lives here (fill_sme_halfyear_pnl.py, runbook §213): the page row is the
                    # six months, so a quarter filing for the same quarter-end only fills what the cell lacks — it never
                    # blends a quarter's lines into the half's
                    for k, v in r[b].items():
                        cell[b].setdefault(k, v)
                    continue
                if SRC_KEY in cell.get(b, {}):
                    cell[b] = {}                   # XBRL outranks an archive-HTML / MC cell: replace whole
                cell.setdefault(b, {}).update(r[b])   # per-field latest-wins (non-null only, by construction)
                # fields Moneycontrol added into an XBRL cell (`src_mc`, xtra_mc.py) yield to the
                # filing once the XBRL supplies them; the list shrinks, and goes when empty
                if "src_mc" in cell[b]:
                    left = [f for f in cell[b]["src_mc"] if f not in r[b]]
                    if left:
                        cell[b]["src_mc"] = left
                    else:
                        del cell[b]["src_mc"]

    todo = files[start_i:]
    processed = 0
    if limit or incremental:                            # small batches: sequential is fine
        for fname in todo:
            accumulate(_worker(fname)); processed += 1
    else:
        workers = min(8, (os.cpu_count() or 4))
        print("parsing %d files with %d workers" % (len(todo), workers), flush=True)
        with concurrent.futures.ProcessPoolExecutor(max_workers=workers) as ex:
            for r in ex.map(_worker, todo, chunksize=64):
                accumulate(r); processed += 1
                if processed % 10000 == 0:
                    json.dump(data, open(OUT, "w"), separators=(",", ":"))
                    json.dump({"done": start_i + processed}, open(PROG, "w"))
                    print("  %d/%d files, %d symbols" % (start_i + processed, total, len(data)), flush=True)

    if not incremental and not limit:
        union_committed(data)
    # §211: the archive cells whose page printed the tax as finance costs carry their proven figure
    # from xtra_fc_fix.json — re-assert it on every build, so a ledger copy from before the heal (a
    # nightly that unpacked the .gz before the heal was pushed) cannot bring the tax back
    nf = xtra_fc_fix.reassert(data)
    if nf:
        print("xtra_fc_fix: re-asserted %d cells" % nf)
    # §214a F3: single cells whose filer XBRL tag is proven wrong (EPS sign / doubled / cash EPS …) — same rule
    nc = xtra_cell_fix.reassert(data)
    if nc:
        print("xtra_cell_fix: re-asserted %d cells" % nc)
    json.dump(data, open(OUT, "w"), separators=(",", ":"))
    if incremental:
        seen.update(files)
        json.dump(sorted(seen), open(SEEN, "w"), separators=(",", ":"))
    elif not limit:
        json.dump({"done": total}, open(PROG, "w"))
        json.dump(sorted(files), open(SEEN, "w"), separators=(",", ":"))   # seed for --incremental
    n_q = sum(len(q) for q in data.values())
    print("Wrote %s: %d symbols, %d symbol-quarters, %d files processed" % (OUT, len(data), n_q, processed))
    validate(data)


def validate(data):
    """Identity check vs revop_fundamentals.json: for industrials, opStd == pbet+fc+dep−oi
    (that is literally how build_revop derives op, so agreement proves the file→(sym,qe,basis)
    mapping and unit handling; disagreement means context confusion)."""
    try:
        revop = json.load(open(REVOP))
    except Exception:
        print("(no revop_fundamentals.json to validate against)"); return
    ok = bad = 0
    examples = []
    for sym, qs in data.items():
        rv = revop.get(sym)
        if not rv:
            continue
        for qe, cell in qs.items():
            rrow = rv.get(qe)
            if not rrow or rrow[6] == 1:               # fin=1: op formula differs — skip
                continue
            for b, opidx in (("s", 2), ("c", 3)):
                d = cell.get(b)
                if not d:
                    continue
                op = rrow[opidx]
                if op is None or d.get("pbet") is None:
                    continue
                mine = d["pbet"] + (d.get("fc") or 0) + (d.get("dep") or 0) - (d.get("oi") or 0)
                if abs(mine - op) <= max(0.05, abs(op) * 0.01):
                    ok += 1
                else:
                    bad += 1
                    if len(examples) < 10:
                        examples.append("%s %s %s: recon %.2f vs revop %.2f" % (sym, qe, b, mine, op))
    tot = ok + bad
    print("op-identity validation vs revop: %d/%d within 1%% (%.1f%%)" % (ok, tot, 100.0 * ok / tot if tot else 0))
    for ex in examples:
        print("   MISMATCH", ex)


if __name__ == "__main__":
    main()
