# -*- coding: utf-8 -*-
"""Strict statement reader for HAND runs over older SME prospectuses (runbook §232b).

Used only by fetch_new_listing_financials.py --symbols-file; the daily job never imports it.
Why a second reader: on 20 trial prospectuses the daily gates passed five wrong figures (a joint-venture share printed
after "profit for the year", a previous-year tax after the first profit row, a 9-month stub dated as a year, a firm's
"combined" column, a wrapped profit-before-tax label). Here every profit figure is WALKED from total income:

    total income - total expenses = first profit row; every later profit row = the one before it +/- the printed lines
    between them (one set of signs for all columns); profit before tax = the profit row standing when the first tax
    line appears; net profit = the LAST profit row before earnings per share / other comprehensive income.

Further gates: a cash-flow statement's first row (profit before tax) must equal the P&L's; a column whose header says
"from" (or carries two dates) is a stub unless it spans a full year; a column that starts before the company's
incorporation (CIN year / certificate date) or sits on a "combined" page is held; a balance sheet is stored only when
its two grand totals are equal; a page with no unit line gets a unit only when the document proves it, never a guess.
Each page is read twice (word positions, then the plain text stream); where both read a column they must agree.
"""
import collections, datetime, itertools, re

import fitz

import ipo_statement_reader as R

PROFIT = re.compile(r"^(net\s+|restated\s+|total\s+|adjusted\s+)*(profit|loss|\(loss\)|surplus|earnings? before|pb[ditas]+\b|pat\b|ebit)", re.I)
NOT_PROFIT = re.compile(r"share (of|in)|attributable|minority|owners|non[- ]controlling|discontinu|on (sale|disposal)|per share", re.I)
TOTALISH = re.compile(r"^(\W*\w{0,4}\W+)?(total|sub-?total|net current tax|net tax)\b", re.I)
EXP_ROW = re.compile(r"^total (expenses?|expenditure)\b", re.I)
END_ROW = re.compile(r"earnings? per|\beps\b|^basic\b|^diluted\b|other comprehensive|comprehensive income|remeasurements?\b|reclassified to profit|^paid[- ]up|^notes? ", re.I)   # OCI lines end the walk even when their heading row was dropped (APRAMEYA p153)
TAX_LINE = re.compile(r"\btax|\bmat\b", re.I)
NOT_TAX = re.compile(r"net of tax|share (of|in)\b|associate|joint venture|equity method", re.I)      # "share of profit of associates (net of tax)" is not a tax line
GRAND = re.compile(r"^(grand\s+)?total(\s*[\(\[].*[\)\]])?\s*:?$|^total (equity and liabilities|liabilities and equity|equity & liabilities|assets|liabilities)\b", re.I)
COMBINED = re.compile(r"\bcombined\b|pro[- ]?forma|erstwhile|partnership firm|proprietor", re.I)
CIN = re.compile(r"\b[UL]\d{5}[A-Z]{2}((?:19|20)\d{2})[A-Z]{3}\d{6}\b")
FROM = re.compile(r"\bfrom\s+(the\s+)?(date\b|incorporation|\d|1st|(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?\s+\d)", re.I)
MONTH_WORD = re.compile(r"\b(jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\b", re.I)
MONTHS = {k: i + 1 for i, k in enumerate(["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"])}
FY_RANGE = re.compile(r"(?<![\d,.])(20\d\d)\s*[-–/]\s*(\d\d)(?![\d,.])")
YEAR_ENDS = set()          # 31 March year-ends the document itself prints in full ("31st March 2023"); set per document by read_prospectus
TITLE_BASIS = re.compile(r"\b(consolidated|standalone)\s+(?:restated\s+)?(?:summary\s+)?(?:statements?|balance|profit|cash|financial|assets|basis\b)", re.I)   # "... PROFIT AND LOSS ON STANDALONE BASIS" (AESTHETIK p253)
CFPBT = re.compile(r"(profit|loss|surplus).*before.*(tax|extra)|before tax", re.I)


def clean(lab):
    lab = re.sub(r"^[\W_]+", "", lab.lower().strip())
    return re.sub(r"^((\(?[ivxl]{1,5}\)|[ivxl]{1,5}\.|[ivxl]{2,5}\b|[ivxl]{1,5}\s*-|\(?[a-z0-9]\)|[a-z0-9]\.|[a-z]\b(?=\s+(profit|loss|total|net))|i\b)\s*)+", "", lab) or lab


def is_profit(lab):
    return bool(PROFIT.search(lab)) and not NOT_PROFIT.search(lab)


def signed_close(delta, lines, tol):
    """One set of signs for the printed lines must explain the step in EVERY column. delta: [per column], lines: [[per column]]."""
    lines = [l for l in lines if any(abs(x) > 0 for x in l)]
    if not lines: return all(abs(d) <= tol for d in delta)
    if len(lines) > 9: return False
    for signs in itertools.product((1, -1), repeat=len(lines)):
        if all(abs(sum(s * l[c] for s, l in zip(signs, lines)) - delta[c]) <= tol for c in range(len(delta))): return True
    return False


# ---------- two ways to turn a page into rows -------------------------------------------------------------------
def grid_table(page):
    """Word positions (the daily reader's table). -> (heads, rows) or (None, None)."""
    cols, rows = R.table(page)
    if not cols or not rows: return None, None
    heads = R.col_headers(page, cols, rows)
    out = []
    for h in heads:
        if not h: out.append(None); continue
        t = h["txt"].lower()
        d, m = h["d"], h["m"]
        fyr = FY_RANGE.findall(h["txt"])
        if fyr and not R.dates_in(h["txt"]):                                     # "2022-23" is the year ended March 2023, never 2022
            y1, y2 = int(fyr[-1][0]), int(fyr[-1][1])
            d = (y1 + 1) * 10000 + 331 if y2 == (y1 + 1) % 100 and (y1 + 1) * 10000 + 331 in YEAR_ENDS else None
            m = 12 if d else None
        if d and not R.dates_in(h["txt"]):
            # "As at January, 2024" over a bare year: the daily rule would date it 31 March 2024 (FALCONTECH p174); a printed
            # month that is not the date's month leaves the column undated (held)
            mons = {MONTHS[w[:3].lower()] for w in MONTH_WORD.findall(h["txt"])}
            if mons and (d // 100 % 100) not in mons: d, m = None, None
        b = h.get("basis")
        if not b:                                                                # "(Consolidate d)" / "(Standalon e)": the word wrapped inside a narrow column (TEJASCARGO p64)
            tc = re.sub(r"\s+", "", t)
            b = "con" if "consolidated" in tc and "standalone" not in tc else "std" if "standalone" in tc and "consolidated" not in tc else None
        out.append({"d": d, "m": m, "txt": h["txt"], "basis": b, "from": bool(FROM.search(t)), "two": len(R.dates_in(h["txt"])) >= 2})
    n = len(cols)
    return out, fix_wraps([{"text": r["text"], "vals": [r["vals"].get(i) for i in range(n)]} for r in rows])


_MN = r"(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?"
SLOT = re.compile(r"(?P<dt>\d{1,2}(?:st|nd|rd|th)?[\s,.-]*(?:of\s+)?" + _MN + r"[\s,.-]*(?P<y1>(?:19|20)\d{2}))"
                  r"|(?P<dt2>" + _MN + r"\s*(?:\d{1,2}(?:st|nd|rd|th)?)?,?\s*(?P<y2>(?:19|20)\d{2}))"
                  r"|(?P<dt3>\d{1,2}[./-]\d{1,2}[./-](?P<y3>(?:19|20)\d{2}))"
                  r"|(?P<dt4>\d{1,2}[-\s]" + _MN + r"[-\s](?P<y4>\d{2}))(?!\d)"
                  r"|\bFY\s?'?(?P<fy>(?:20)?\d{2})(?![\d,./-])"
                  r"|(?<![\d,./-])(?P<y5>(?:19|20)\d{2})(?![\d,./-])"
                  r"|(?P<per>\bperiod\b)", re.I)
ANCHOR = {"cf": re.compile(r"operating\s+activit", re.I), "pl": re.compile(r"revenue|income from operation|sales", re.I)}


def header_slots(line):
    """The column slots a header line prints, in order: a year, or None for a bare 'period' with no date of its own;
    None for the whole line when it carries any other figure (then it is no plain header)."""
    slots, rest, last = [], line, None
    for m in SLOT.finditer(line):
        g = m.groupdict()
        y = next((g[k] for k in ("y1", "y2", "y3", "y5") if g[k]), None)
        if g["y4"]: y = "20" + g["y4"]
        if g["fy"]: y = g["fy"] if len(g["fy"]) == 4 else "20" + g["fy"]
        if y is None:
            slots.append(None); last = "per"
        else:
            if last == "per" and (g["dt"] or g["dt2"] or g["dt3"] or g["dt4"]): slots.pop()        # "period ended June 30, 2024" is one slot
            slots.append(int(y)); last = "y"
        rest = rest.replace(m.group(0), " ", 1)
    if re.search(r"\d", rest): return None
    return slots


def align_years(page, heads, rows, kind):
    """The header line printed right above the figures outranks dates a column picked up from prose higher on the page:
    a column whose year is not the one printed in its own slot of that line loses its date (MASTER p30: "CARO, 2020
    report" dated the FY2023 column 2020; TRANSTEEL p42; ZEAL p34: an undated 'Period ended' column dated March 2023)."""
    if not heads or not rows: return
    n = len(heads)
    rx = ANCHOR.get(kind)
    row = next((r for r in rows if r["vals"] and sum(v is not None for v in r["vals"]) >= max(1, n - 1) and (rx is None or rx.search(r["text"]))), None)
    if row is None: return
    key = " ".join(re.findall(r"[a-z]+", row["text"].lower())[:3])
    if not key: return
    lines = {}
    for w in page.get_text("words"): lines.setdefault(round((w[1] + w[3]) / 2 / 3), []).append(w)
    texts = [" ".join(x[4] for x in sorted(lines[k], key=lambda x: x[0])) for k in sorted(lines)]
    at = next((i for i, t in enumerate(texts) if " ".join(re.findall(r"[a-z]+", t.lower())[:3]) == key), None)
    if at is None: return
    block, pieces = [], 0
    for t in reversed(texts[max(0, at - 6):at]):
        if re.search(r"\d[\d,]*\.\d", t) or len(t.split()) > 12: return          # a figure row or prose: no header line here
        block.append(t)
        sl = header_slots(t)
        if sl and len(sl) == 1: pieces += 1
        if not sl or len(sl) < 2: continue                                         # a wrapped piece of a header ("January 31,", "2023")
        if pieces and pieces != sl.count(None): return                             # a wrapped year that is no 'Period' slot's (VIJAYPD p66: "2023" under the third column)
        if not (len(sl) == n or (len(sl) == n - 1 and not (heads[0] and heads[0]["d"]))): return   # a part of a header split over lines (SHKSIL p173 "2025 2024")
        off = n - len(sl)
        months = {MONTHS[w[:3].lower()] for w in MONTH_WORD.findall(" ".join(block))}
        for c in range(off, n):
            h = heads[c]
            if not (h and h["d"]): continue
            if sl[c - off] is None:
                # a "Period ended" slot whose date wraps below it: the column's month must be one the header prints
                if months and h["d"] // 100 % 100 not in months: h["d"], h["m"] = None, None
            elif h["d"] // 10000 != sl[c - off]: h["d"], h["m"] = None, None
        return


def _nums(line):
    parts = line.split()
    return [R.to_num(p) for p in parts] if parts and all(R.is_num(p) for p in parts) else None


JOINER = re.compile(r"(\band|&|\bbefore|\bafter|\bof|\bfor|\bthe|\bon|\bin|\bto|\bfrom|,|/)\s*$", re.I)
NOTE_REF = re.compile(r"[IVXL]{1,6}([.\-]\d{1,2})?|\d{1,2}\.\d{1,2}\.\d{1,2}|[A-Z]{1,2}[.\-]?\d{1,2}(\.\d{1,2})?|\d{1,2}[A-Z]|\(?[a-z]\)|(annexure|annx|note)\b.{0,12}", re.I)
TAIL = re.compile(r"^(and\s+)?(tax|taxation|taxes|extra-?ordinary items?|items?)\b.{0,30}$", re.I)


def label_of(lines):
    """The item a run of label lines names: its last line, joined with the lines before it only while they read on."""
    lines = list(lines)
    while len(lines) > 1 and NOTE_REF.fullmatch(lines[-1].strip()): lines.pop()
    if not lines: return "", []
    out = [lines.pop()]
    while lines and len(out) < 3:
        prev, cur = lines[-1], out[0]
        if prev.rstrip().endswith(":"): break
        if JOINER.search(prev) or (re.match(r"[a-z]", cur) and not re.match(r"[a-z]{1,3}[.)]", cur)): out.insert(0, lines.pop())
        else: break
    return " ".join(out), lines


def fragment(lab):
    """The tail of a wrapped label ('operations', 'year', 'a-b)'), not a line of its own."""
    return len(lab.split()) <= 3 and not PROFIT.search(lab) and not TAX_LINE.search(lab) and not TOTALISH.search(lab) \
        and not re.search(r"exceptional|extra-?ordinary|prior period|minority|interest|associate|venture|income|expense|depreciation|basic|diluted", lab)


def fix_wraps(rows):
    """A profit label that wraps onto the line carrying the figures ('Profit before exceptional items and' / 'tax  72.25')."""
    out = []
    for r in rows:
        prev = out[-1] if out else None
        if prev is not None and prev["vals"] is not None and all(v is None for v in prev["vals"]) and r["vals"] is not None and any(v is not None for v in r["vals"]) \
                and is_profit(clean(prev["text"])) and (JOINER.search(prev["text"]) or TAIL.match(clean(r["text"])) or fragment(clean(r["text"]))):
            out[-1] = {"text": prev["text"] + " " + r["text"], "vals": r["vals"]}
        else: out.append(r)
    return out


def stream_table(txt):
    """The page's plain text stream: label lines followed by one number per column. -> (heads, rows) or (None, None)."""
    lines = [l.strip() for l in txt.split("\n") if l.strip()]
    rows, lab, vals, raw = [], [], [], []
    for l in lines:
        v = _nums(l)
        if v is None:
            if vals: rows.append([lab, vals, raw]); lab, vals, raw = [], [], []
            lab.append(l)
        else: vals += v; raw += l.split()
    if vals: rows.append([lab, vals, raw])
    counts = collections.Counter(len(v) for _, v, _ in rows if len(v) >= 2)
    if not counts: return None, None
    n = counts.most_common(1)[0][0]
    full = [rw for _, v, rw in rows if len(v) == n]
    if n >= 3 and sum(1 for rw in full if re.fullmatch(r"\d{1,2}[A-Za-z]?", rw[0])) >= 0.7 * len(full):      # most lines carry a note number first
        n -= 1
    if sum(1 for _, v, _ in rows if len(v) in (n, n + 1)) < 6: return None, None
    out, head = [], None
    for lb, v, rw in rows:
        yrs = sum(1 for x in rw if re.fullmatch(r"(19|20)\d{2}", x))
        years = yrs >= min(2, n) and all(re.fullmatch(r"(19|20)\d{2}|\d{1,2}", x) for x in rw)      # the header's bare years (a note number may trail them)
        if head is None and (years or len(v) < n):                               # still in the header: bare years, a note number
            continue
        label, before = label_of(lb)
        if head is None:
            k = rows.index([lb, v, rw])
            head = "\n".join("\n".join(l2) + "\n" + "\n".join(r2) for l2, _, r2 in rows[:k]) + "\n" + "\n".join(before)
        if len(v) == n + 1 and (re.fullmatch(r"\d{1,2}(\.\d)?[A-Za-z]?", rw[0]) or re.search(r"\b(note|annexure|annx)\b", label, re.I)): v = v[1:]   # a note number before the figures
        if len(v) != n:
            if v and all(x == 0 for x in v): v = [0.0] * n                       # a single dash for a nil line
            elif len(v) == 1 and re.fullmatch(r"\d{1,3}", rw[0]): continue       # a page or note number standing alone
            else: v = None                                                       # cannot be placed in columns
        out.append({"text": label, "vals": v})
    if head is None: return None, None
    return stream_heads(head, n), out


MON = {m: i + 1 for i, m in enumerate("jan feb mar apr may jun jul aug sep oct nov dec".split())}
_M = r"(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?"
_Y = r"((?:19|20)\d{2})"
H_FULL = [re.compile(r"(?<!\d)(\d{1,2})[-./](\d{1,2})[-./]" + _Y + r"(?!\d)"),
          re.compile(r"(?<!\d)(\d{1,2})(?:st|nd|rd|th)?[\s,]*(?:of\s+)?" + _M + r"[ \t,']*" + _Y, re.I),
          re.compile(_M + r"[ \t]*(\d{1,2})(?:st|nd|rd|th)?[ \t,]*" + _Y, re.I)]
H_PART = [re.compile(r"(?<!\d)(\d{1,2})(?:st|nd|rd|th)?[\s,]*(?:of\s+)?" + _M, re.I), re.compile(_M + r"[ \t]*(\d{1,2})(?:st|nd|rd|th)?(?!\d)", re.I)]
H_YEAR = re.compile(r"(?<![\d,./-])" + _Y + r"(?![\d,./-])")


def _md(day, mon):
    day, mon = int(day), (MON[mon[:3].lower()] if not str(mon).isdigit() else int(mon))
    return mon * 100 + day if 1 <= mon <= 12 and 1 <= day <= 31 else None


def stream_heads(head, n):
    """Dates in reading order, one per column. 'June 30, / March 31, / 2019 2019 2018 2017' gives the first year to the
    first phrase and the rest to the last. A column is a year when it ends on the year-end the columns share and the
    header says year (or the column beside it ends a year apart); a part period's length is left to the other reader."""
    work, ev = head, []
    def mask(m): return work[:m.start()] + " " * (m.end() - m.start()) + work[m.end():]
    for k, rx in enumerate(H_FULL):
        for m in list(rx.finditer(work)):
            g = m.groups()
            md = _md(g[0], g[1]) if k < 2 else _md(g[1], g[0])
            if md: ev.append((m.start(), "F", int(g[2]) * 10000 + md)); work = mask(m)
    for k, rx in enumerate(H_PART):
        for m in list(rx.finditer(work)):
            g = m.groups()
            md = _md(g[0], g[1]) if k == 0 else _md(g[1], g[0])
            if md and md % 100 >= 28: ev.append((m.start(), "P", md)); work = mask(m)
    for m in H_YEAR.finditer(work): ev.append((m.start(), "Y", int(m.group(1))))
    ev.sort()
    P = [e for e in ev if e[1] == "P"]; Y = [e for e in ev if e[1] == "Y"]; F = [e for e in ev if e[1] == "F"]
    cols = [(pos, d) for pos, _, d in F]
    if Y:
        if P and len(P) > 1 and P[-1][0] < Y[0][0]:                              # all the phrases, then all the years
            if len(Y) < len(P): return None
            for j, (pos, _, y) in enumerate(Y): cols.append((pos, y * 10000 + P[min(j, len(P) - 1)][2]))
        elif P:
            for pos, _, y in Y:
                before = [q for q in P if q[0] < pos]
                if not before: return None
                cols.append((pos, y * 10000 + before[-1][2]))
        else:
            mds = {d % 10000 for _, d in cols}
            if len(mds) != 1: return None
            for pos, _, y in Y: cols.append((pos, y * 10000 + mds.pop() if False else y * 10000 + next(iter(mds))))
    seq = [d for _, d in sorted(cols)]
    if len(seq) != n or len(set(seq)) != n: return None
    if seq != sorted(seq) and seq != sorted(seq, reverse=True): return None      # columns run newest to oldest or the reverse; anything else is a misreading
    low = head.lower()
    year_word = bool(re.search(r"year|fiscal|\bfy\b", low))
    mds = collections.Counter(d % 10000 for d in seq)
    fy = next((m for m, c in mds.most_common() if m in (331, 1231) and (c >= 2 or n == 1)), None)
    out = []
    for d in seq:
        beside = (d - 10000) in seq or (d + 10000) in seq
        out.append({"d": d, "m": 12 if d % 10000 == fy and (beside or (year_word and n == 1)) else None, "txt": head[-200:], "basis": None, "from": bool(FROM.search(low)), "two": False})
    return out


def reconcile(g, t):
    """The two readers' column headers, column by column: a date they give differently is no date; a length one of them
    could not read is taken from the other."""
    if not g or not t: return
    off = 1 if len(g) == len(t) + 1 and not (g[0] and g[0]["d"]) else 0          # the grid's first column is the note numbers
    if len(g) != len(t) + off: return
    for c in range(len(t)):
        a, b = g[c + off], t[c]
        if a and a["d"] and b and b["d"] and a["d"] != b["d"]: a["d"] = b["d"] = None; continue
        if a and a["d"] and b and b["d"]:
            if a["m"] is None: a["m"] = b["m"]
            elif b["m"] is None: b["m"] = a["m"]
            elif a["m"] != b["m"]: a["d"] = b["d"] = None
        elif b and b["d"] and (a is None or not a["d"]): g[c + off] = dict(b)
        elif a and a["d"] and (b is None or not b["d"]): t[c] = dict(a)


# ---------- statements ------------------------------------------------------------------------------------------
def col(rows, i, c):
    v = rows[i]["vals"]
    return None if v is None else v[c]


def walk_pl(rows, ncol, tol):
    """-> {col: {field: raw}} for the columns whose whole chain closes, {col: why} for the rest."""
    labs = [clean(r["text"]) for r in rows]
    dict_rows = [{"text": r["text"], "vals": {c: v for c, v in enumerate(r["vals"]) if v is not None} if r["vals"] else {}} for r in rows]
    idx = {}
    got = R.pick(dict_rows, R.PL, idx=idx)
    ix = next((i for i, l in enumerate(labs) if EXP_ROW.search(l) and rows[i]["vals"]), None)
    ok, held = {}, {}
    if "rev" not in idx or "ti" not in idx or ix is None or not idx["rev"] < idx["ti"] < ix:
        return {}, {c: "no revenue, total income or total expenses row in order" for c in range(ncol)}
    end = next((i for i in range(ix + 1, len(rows)) if END_ROW.search(labs[i])), len(rows))
    for c in range(ncol):
        rev, ti, exp = got["rev"].get(c), got["ti"].get(c), col(rows, ix, c)
        net = next((i for i in range(idx["rev"] + 1, idx["ti"]) if re.search(r"revenue from operations?\s*\(net\)|^net (revenue|sales)", labs[i]) and col(rows, i, c) is not None), None)
        if net is not None: rev = col(rows, net, c)
        if None in (rev, ti, exp): held[c] = "revenue, total income or total expenses blank"; continue
        if abs(ti - 100.0) <= 0.005 and abs(rev) <= 100.0: held[c] = "a share-of-total column: total income prints as 100.00"; continue   # MAL p244: "Rs in Lakhs (%)" pairs
        mid = [col(rows, i, c) or 0.0 for i in range((net or idx["rev"]) + 1, idx["ti"]) if not TOTALISH.search(labs[i])]
        oi = got.get("oi", {}).get(c)
        if not (abs(rev + sum(mid) - ti) <= tol or (oi is not None and abs(rev + oi - ti) <= tol)): held[c] = "revenue + other lines != total income"; continue
        cur, pend, pbt, pat, seen_tax, nprof, why = ti - exp, [], None, None, False, 0, None
        for i in range(ix + 1, end):
            v = col(rows, i, c)
            if rows[i]["vals"] is None:
                if not all(True for _ in ()): pass
                why = "a line between total expenses and net profit could not be placed in columns"; break
            if v is None: continue
            lab = labs[i]
            prof = is_profit(lab)
            if not prof and not pend and abs(v) > tol and abs(v - cur) <= tol and not TAX_LINE.search(lab): prof = True      # a subtotal whose label wrapped away
            if not prof and (not lab or not re.search(r"[a-z]{3}", lab)) and pend and signed_close([v - cur], [[p] for p, tot in pend if not tot], tol): prof = True   # unlabelled profit row
            if prof:
                steps = [p for p, tot in pend if not tot]
                tots = [p for p, tot in pend if tot]
                subs = [j for j in range(1, len(steps)) if abs(steps[j]) > tol and signed_close([steps[j]], [[p] for p in steps[:j]], tol)]      # a sum of the lines above it, its label wrapped away
                if not (signed_close([v - cur], [[p] for p in steps], tol) or any(abs(abs(v - cur) - abs(t)) <= tol for t in tots)
                        or any(signed_close([v - cur], [[p] for p in steps[:j] + steps[j + 1:]], tol) for j in subs)):
                    why = "profit row %r does not follow from the lines above it" % lab[:40]; break
                if seen_tax and pbt is None: pass
                cur, pend, nprof = v, [], nprof + 1
                if seen_tax: pat = v
                continue
            if TOTALISH.search(lab): pend.append((v, True)); continue
            if TAX_LINE.search(lab) and not NOT_TAX.search(lab) and not seen_tax:
                seen_tax = True
                if pend and any(abs(p) > tol for p, tot in pend if not tot): why = "lines stand between the last profit row and the first tax line"; break
                pbt = cur
            pend.append((v, False))
        if why is None and (pbt is None or pat is None): why = "no tax line or no profit row after tax"
        if why is None and nprof == 0: why = "no profit row"
        if why is None and any(abs(p) > tol for p, tot in pend if not tot) : why = "lines after the last profit row"
        if why: held[c] = why; continue
        rec = {"rev": rev, "ti": ti, "exp": exp, "pbt": pbt, "pat": pat}
        if oi is not None and abs(rev + oi - ti) <= tol: rec["oi"] = oi
        for f in ("tax", "ctax", "dtax"):
            if got.get(f, {}).get(c) is not None: rec[f] = got[f][c]
        gap = pbt - pat
        if "tax" in rec and abs(rec["tax"] - gap) > tol: rec.pop("tax")
        ln = [f for f in ("ctax", "dtax") if f in rec]
        if ln and abs(sum(rec[f] for f in ln) - gap) > tol:
            for f in ln: rec.pop(f)
        idx2 = dict(idx); idx2["exp"] = ix
        if R.expense_lines_ok(dict_rows, idx2, c, tol):
            for f in R.DETAIL:
                if got.get(f, {}).get(c) is not None and abs(got[f][c]) <= abs(exp): rec[f] = got[f][c]
        for f in ("eps_b", "eps_d"):
            if got.get(f, {}).get(c) is not None: rec["_" + f] = got[f][c]
        ok[c] = rec
    return ok, held


def walk_cf(rows, ncol, tol):
    labs = [clean(r["text"]) for r in rows]
    dict_rows = [{"text": r["text"], "vals": {c: v for c, v in enumerate(r["vals"]) if v is not None} if r["vals"] else {}} for r in rows]
    idx = {}
    got = R.pick(dict_rows, R.CF, idx=idx)
    ok, held = {}, {}
    first = next((i for i, l in enumerate(labs[:idx.get("cfo", 0) or 12]) if CFPBT.search(l) and rows[i]["vals"]), None)
    for c in range(ncol):
        v = {f: got.get(f, {}).get(c) for f in ("cfo", "cfi", "cff", "netc")}
        if None in v.values(): held[c] = "a cash-flow total is not printed"; continue
        if abs(v["cfo"] + v["cfi"] + v["cff"] - v["netc"]) > tol * 2: held[c] = "cfo + cfi + cff != net change"; continue
        rec = dict(v)
        if got.get("capex", {}).get(c) is not None: rec["capex"] = got["capex"][c]
        if first is not None and col(rows, first, c) is not None: rec["_cfpbt"] = col(rows, first, c)
        ok[c] = rec
    return ok, held


def walk_bs(rows, ncol, tol):
    """Both layouts: 'Total assets' / 'Total equity and liabilities', or the Indian GAAP sheet with a bare 'Total' twice."""
    labs = [clean(r["text"]) for r in rows]
    dict_rows = [{"text": r["text"], "vals": {c: v for c, v in enumerate(r["vals"]) if v is not None} if r["vals"] else {}} for r in rows]
    got = R.pick(dict_rows, R.BS)
    grand = [i for i, l in enumerate(labs) if GRAND.search(l) and rows[i]["vals"]]
    ok, held = {}, {}
    for c in range(ncol):
        vals = [(i, col(rows, i, c)) for i in grand if col(rows, i, c)]
        if len(vals) < 2: held[c] = "two grand totals not printed"; continue
        last = vals[-1][1]
        if not any(abs(v - last) <= tol for _, v in vals[:-1]): held[c] = "the two sides do not balance"; continue
        rec = {"assets": last, "tel": last}
        for f in ("sc", "oeq", "nci", "ppe", "cwip", "gw", "invnt", "rec", "cash", "borr_x"):
            x = got.get(f, {}).get(c)
            if x is not None and abs(x) <= abs(last) + tol: rec[f.replace("_x", "")] = x
        ok[c] = rec
    return ok, held


WALK = {"pl": walk_pl, "cf": walk_cf, "bs": walk_bs}


def kind_of(txt):
    k = R.kind_of(txt)
    if k: return k
    t = txt.lower()
    if re.search(r"equity and liabilities|liabilities and equity|sources of funds", t) and re.search(r"share\s+capital", t) and re.search(r"current assets|fixed assets|property,? plant", t): return "bs"
    if re.search(r"(revenue|income) from operation", t) and re.search(r"total (expenses|expenditure)", t) and re.search(r"before\s+tax|before\s+taxation", t) and not re.search(r"investing\s+activities", t): return "pl"
    return None


def incorporation(texts):
    """(CIN year, certificate date or None) of the issuer: the CIN printed most often in the first pages."""
    cins = collections.Counter(m.group(0) for t in texts[:12] for m in CIN.finditer(t))
    if not cins: return None, None
    cin = cins.most_common(1)[0][0]
    year = int(CIN.search(cin).group(1))
    dates = []
    for t in texts[:40]:
        for m in re.finditer(r"certificate of incorporation[^.]{0,160}?dated\s+([^.;]{6,40})", t.replace("\n", " "), re.I):
            for _, d in R.dates_in(m.group(1)):
                if d // 10000 == year: dates.append(d)
    return year, (min(dates) if dates else None)


def period_start(d, m):
    y, mo = d // 10000, d // 100 % 100
    mo2 = mo - m + 1
    while mo2 <= 0: mo2 += 12; y -= 1
    return y * 10000 + mo2 * 100 + 1


def column_gate(h, kind, inc_year, inc_date, page_combined):
    """-> (key, None) or (None, why)."""
    if not h or not h["d"]: return None, "no date over the column"
    m = 0 if kind == "bs" else h["m"]
    if m is None: return None, "period length not printed"
    if kind != "bs" and h["from"]: return None, "header says 'from': a stub or a part period"
    if kind != "bs" and h.get("two") and m != 12: return None, "two dates over the column"
    if not R.period_fits(h["d"], m): return None, "not a month-end period"
    if page_combined: return None, "page says combined / pro forma / firm"
    if inc_year:
        if kind == "bs":
            if h["d"] < (inc_date or (inc_year * 10000 + 1231)): return None, "balance sheet dated before incorporation (%s)" % (inc_date or inc_year)
        else:
            st = period_start(h["d"], m)
            if st < (inc_date or ((inc_year + 1) * 10000 + 101)): return None, "period starts before incorporation (%s)" % (inc_date or inc_year)
    return "%d|%d" % (h["d"], m), None


def read_page(page, txt, kind, inc_year, inc_date):
    """-> {key: raw rec}, [(key or col, why)], flags. Both readers; a column both read must agree."""
    toks = re.findall(r"(?<![\w.,/-])\(?\d[\d,]*(?:\.\d+)?\)?(?![\w.,/%-])", txt)
    dec = sum(1 for w in toks if re.search(r"\.\d\d\)?$", w))
    whole = sum(1 for w in toks if "." not in w and len(re.sub(r"\D", "", w)) >= 5)
    tol = 0.06 if dec >= whole else 2.5                                          # two-decimal figures, else whole rupees
    combined = bool(COMBINED.search(re.sub(r"\s+", " ", txt[:900])))
    res, helds = [], []
    built = (("grid", grid_table(page)), ("stream", stream_table(txt)))
    g0, t0 = built[0][1][0], built[1][1][0]
    dated = "both" if g0 and t0 and len(g0) - len(t0) in (0, 1) else "grid" if g0 else "stream"      # whose column dates: both readers agreed, or one alone
    reconcile(g0, t0)
    for heads, rows in (built[0][1], built[1][1]): align_years(page, heads, rows, kind)
    for name, (heads, rows) in built:
        if not heads or not rows: continue
        n = len(heads)
        rows = [r for r in rows if r["vals"] is None or len(r["vals"]) == n]
        ok, held = WALK[kind](rows, n, tol)
        out = {}
        dup = collections.Counter((h["d"], h["m"]) for h in heads if h and h["d"])
        for c, rec in ok.items():
            key, why = column_gate(heads[c], kind, inc_year, inc_date, combined)
            if key and dup[(heads[c]["d"], heads[c]["m"])] > 1: key, why = None, "two columns carry the same date"
            if key:
                if heads[c].get("basis"): rec["_b"] = heads[c]["basis"]
                out[key] = rec
            else: helds.append((name, "col %d %s" % (c, (heads[c] or {}).get("d")), why))
        for c, why in held.items(): helds.append((name, "col %d %s" % (c, (heads[c] or {}).get("d")), why))
        res.append((name, out))
    final = {}
    keys = {k for _, o in res for k in o}
    if kind != "bs":
        by_date = collections.defaultdict(set)
        for k in keys: by_date[k.split("|")[0]].add(k)
        for d, ks in by_date.items():
            if len(ks) > 1:
                for k in ks: helds.append(("both", k, "the two readers give the column different lengths")); keys.discard(k)
    for k in keys:
        recs = [o[k] for _, o in res if k in o]
        main = {"pl": ("rev", "pbt", "pat"), "cf": ("cfo", "netc"), "bs": ("assets",)}[kind]
        if len(recs) == 2 and any(abs(recs[0][f] - recs[1][f]) > tol for f in main):
            helds.append(("both", k, "the two readers disagree")); continue
        rec = recs[0]
        rec["_by"] = (next(nm for nm, o in res if k in o) if len(recs) == 1 else "both") + "/dates " + dated
        if len(recs) == 2:
            for f in list(rec):
                if f in recs[1] and isinstance(rec[f], float) and abs(rec[f] - recs[1][f]) > tol: rec.pop(f)       # a detail line they place differently
            rec["_two"] = 1
        final[k] = rec
    # columns marked both ways on this page ("Consolidated | Standalone" over the dates): an unmarked column has no basis of its
    # own, even when the marked columns failed their checks (SJLOGISTIC p49: FY22 standalone was taken as consolidated)
    hb = {h.get("basis") for _, (heads, _r) in built if heads for h in heads if h} - {None}
    if len(hb) > 1:
        for k in [k for k, r in final.items() if not r.get("_b")]:
            helds.append(("both", k, "the page marks its columns standalone and consolidated; this column has no mark")); final.pop(k)
    return final, helds, tol


def fmt_variants(v):
    s = "%.2f" % v
    whole, dec = s.split(".")
    west = "{:,}".format(int(whole))
    ind = whole if len(whole) <= 3 else re.sub(r"(\d)(?=(\d\d)+$)", r"\1,", whole[:-3]) + "," + whole[-3:]
    return {whole + "." + dec, west + "." + dec, ind + "." + dec}


def printed(v, texts, skip, unit):
    """Is this figure (two decimals) printed on a page that states `unit`?"""
    forms = fmt_variants(v)
    return any(j != skip and R.unit_of(t) == unit and any(re.search(r"(?<![\d,.])" + re.escape(f) + r"(?![\d,])", t) for f in forms) for j, t in enumerate(texts))


def prove_unit(pg, pages, texts):
    """A page with no unit line. Its unit is proven only by the document itself:
    - whole numbers: rupees, when the same figures divided by a lakh (or a crore) are printed on a page that says lakhs (crores);
    - decimals: the same figures printed on another page that states its unit, every such page agreeing;
    - a cash flow whose first row equals the profit before tax of a P&L page takes that page's unit.
    Nothing proven -> None (the page is held)."""
    f = {"pl": "rev", "cf": "_cfpbt", "bs": "assets"}[pg["kind"]]
    mine = {k: r[f] for k, r in pg["raw"].items() if r.get(f)}
    if not mine: return None
    for other in pages:
        if other is pg or not other["unit"]: continue
        of = "pbt" if (pg["kind"] == "cf" and other["kind"] == "pl") else f if other["kind"] == pg["kind"] else None
        if not of: continue
        shared = [k for k in mine if other["raw"].get(k, {}).get(of) is not None]
        if len(shared) >= min(2, len(mine)) and all(abs(mine[k] - other["raw"][k][of]) <= pg["tol"] for k in shared): return other["unit"]
    need = min(2, len(mine))
    if pg["kind"] == "cf": return None
    if pg["tol"] > 1:
        if min(abs(v) for v in mine.values()) < 1e5: return None
        if sum(1 for v in mine.values() if printed(v / 1e5, texts, pg["i"], 0.01)) >= need: return 1e-7
        if sum(1 for v in mine.values() if abs(v) >= 1e9 and printed(v / 1e7, texts, pg["i"], 1.0)) >= need: return 1e-7
        return None
    units = collections.Counter()
    for v in mine.values():
        if abs(v) < 100: continue                                              # a small figure can repeat by chance
        hit = {R.unit_of(t) for j, t in enumerate(texts) if j != pg["i"] and R.unit_of(t) and any(re.search(r"(?<![\d,.])" + re.escape(x) + r"(?![\d,])", t) for x in fmt_variants(v))}
        if len(hit) > 1: return None                                           # the same figure under two units
        if hit: units[hit.pop()] += 1
    return next(iter(units)) if len(units) == 1 and sum(units.values()) >= need else None


SCALE_SKIP = ("_eps_b", "_eps_d", "_b", "_two", "_by")


def top_lines(page, n=14):
    rows = {}
    for w in page.get_text("words"): rows.setdefault(round((w[1] + w[3]) / 2 / 3), []).append(w)
    return " ".join(" ".join(x[4] for x in sorted(r, key=lambda x: x[0])) for _, r in sorted(rows.items())[:n])


STUB_WORDS = re.compile(r"\b(three|six|nine|3|6|9)\s*-?\s*months?(?:\s+(?:financial\s+)?period)?\s+(?:ended|ending)\b|\b(half)[\s-]*year(?:ly)?(?:\s+period)?\s+(?:ended|ending)\b|\b(quarter)(?:\s+period)?\s+(?:ended|ending)\b", re.I)
STUB_PAREN = re.compile(r"(?:ended|ending)\b[^()]{4,26}\(\s*(three|six|nine|3|6|9)\s*months?\s*\)?", re.I)
STUB_FROM = re.compile(r"period\s+from\s+(.{6,22}?)\s+(?:to|till|upto|up to)\s+(.{6,22}?\d{4})", re.I)
STUB_N = {"three": 3, "3": 3, "six": 6, "6": 6, "nine": 9, "9": 9, "half": 6, "quarter": 3}


# only "restated standalone" / "standalone restated": a bare "consolidated financial statements" is auditor boilerplate
# ("nor should this report be construed as an opinion on any of the Consolidated financial statements", SNEHAA p291)
SECT_STD = re.compile(r"restated\s+standalone|standalone\s+restated", re.I)
SECT_CON = re.compile(r"restated\s+consolidated|consolidated\s+restated", re.I)


def section_basis(texts, i, back=8):
    """Basis named by the nearest earlier page (up to `back` pages) that names one: 'std', 'con', or None (none, or both)."""
    for j in range(i - 1, max(-1, i - 1 - back), -1):
        s, c = bool(SECT_STD.search(texts[j])), bool(SECT_CON.search(texts[j]))
        if s or c: return None if s and c else "std" if s else "con"
    return None


def stub_lengths(texts):
    """{yyyymmdd: Counter(months)} from the document's own words: 'three months period ended June 30, 2024', 'half year ended ...'."""
    out = {}
    for t in texts:
        t = re.sub(r"\s+", " ", t)
        for mt in STUB_WORDS.finditer(t):
            n = STUB_N[(mt.group(1) or mt.group(2) or mt.group(3)).lower()]
            ds = R.dates_in(re.sub(r"^\s*(on|the)\s+", "", t[mt.end():mt.end() + 30]))
            if ds and ds[0][0] <= 6: out.setdefault(ds[0][1], collections.Counter())[n] += 1
        for mt in STUB_PAREN.finditer(t):   # "For the period ended 30 June, 2024 (3 Months)" (PRANIK p73/p235)
            n = STUB_N[mt.group(1).lower()]
            ds = R.dates_in(t[mt.start():mt.end()])
            if ds: out.setdefault(ds[-1][1], collections.Counter())[n] += 1
        for mt in STUB_FROM.finditer(t):    # "for the period from April 01, 2023 to December 31, 2023" (QUESTLAB p101/p262)
            a, z = R.dates_in(mt.group(1)), R.dates_in(mt.group(2))
            if len(a) == 1 and len(z) == 1 and a[0][1] % 100 == 1:
                n = (z[0][1] // 10000 - a[0][1] // 10000) * 12 + (z[0][1] // 100 % 100 - a[0][1] // 100 % 100) + 1
                if n in (3, 6, 9): out.setdefault(z[0][1], collections.Counter())[n] += 1
    return out


def set_year_ends(texts):
    YEAR_ENDS.clear()
    for t in texts:
        for m in re.finditer(r"31(?:st)?\s*(?:,|of)?\s*march\s*,?\s*(20\d\d)|march\s*31\s*(?:st)?\s*,?\s*(20\d\d)|31\s*[./-]\s*0?3\s*[./-]\s*(20\d\d)", t, re.I):
            YEAR_ENDS.add(int(next(g for g in m.groups() if g)) * 10000 + 331)


def read_prospectus(path):
    """Same return shape as the daily reader's read_prospectus, plus flags: (res, held, used, flags)."""
    import fetch_new_listing_financials as F
    doc = fitz.open(path)
    texts = [doc[i].get_text() for i in range(len(doc))]
    set_year_ends(texts)
    alltext = re.sub(r"[ \t]+", " ", "\n".join(texts))
    inc_year, inc_date = incorporation(texts)
    stub_len = stub_lengths(texts)
    whole_con =sum(len(re.findall(r"restated\s+consolidated|consolidated\s+restated", t, re.I)) for t in texts)
    whole_std = sum(len(re.findall(r"restated\s+standalone|standalone\s+restated", t, re.I)) for t in texts)
    flags = {"cin_year": inc_year, "inc_date": inc_date, "combined_pages": [], "pages": len(doc),
             "text_pages": sum(1 for t in texts if len(t) > 200),
             "isins": [x for x, _ in collections.Counter(m for t in texts for m in re.findall(r"\bINE[0-9A-Z]{9}\b", t)).most_common(4)]}
    pages, held = [], []
    for i, txt in enumerate(texts):
        kind = kind_of(txt)
        if not kind: continue
        raw, helds, tol = read_page(doc[i], txt, kind, inc_year, inc_date)
        head = re.sub(r"\s+", " ", txt[:900])
        headc = re.sub(r"\s+", "", txt[:900])                                    # a basis word wrapped inside a column still counts as stated (TEJASCARGO p64)
        if COMBINED.search(head): flags["combined_pages"].append(i + 1)
        prev = re.sub(r"\s+", " ", texts[i - 1][-500:]) if i else ""
        bsrc = "page"
        top = {m.lower() for m in TITLE_BASIS.findall(top_lines(doc[i]))}          # the title as it sits on the page (the text stream can carry it last)
        if len(top) == 1: basis = "con" if "consolidated" in top else "std"
        elif re.search(r"standalone", head, re.I) and not re.search(r"consolidated", headc, re.I): basis = "std"
        elif re.search(r"consolidated", head, re.I) and not re.search(r"standalone", headc, re.I): basis = "con"
        elif re.search(r"consolidated", prev, re.I) and not re.search(r"standalone", prev, re.I): basis = "con"
        elif len({m.lower() for m in TITLE_BASIS.findall(head[:700])}) == 1: basis = "con" if TITLE_BASIS.search(head[:700]).group(1).lower() == "consolidated" else "std"   # the statement's own title
        else: basis, bsrc = ("con" if whole_con > max(5, whole_std) else "std"), "count %d/%d" % (whole_con, whole_std)
        for name, where, why in helds: held.append({"p": i + 1, "kind": kind, "basis": basis, "period": where, "why": [why], "by": name})
        need = 1 if kind == "bs" else 2
        if len(raw) < need and not (raw and inc_year and any("incorporation" in w for _, _, w in helds)): continue
        rank = 0 if re.search(r"summary", head[:400], re.I) or i < len(doc) * 0.25 else 1
        pages.append({"i": i, "kind": kind, "basis": basis, "raw": raw, "unit": R.unit_of(txt), "tol": tol, "rank": rank, "bsrc": bsrc, "proven": False})
    for pg in sorted(pages, key=lambda q: q["kind"] == "cf"):                     # P&L and balance sheet first: a cash flow can lean on them
        if not pg["unit"]:
            pg["unit"] = prove_unit(pg, pages, texts)
            pg["proven"] = bool(pg["unit"])
            if not pg["unit"]:
                held.append({"p": pg["i"] + 1, "kind": pg["kind"], "basis": pg["basis"], "period": "*", "why": ["no unit line and no proof of the unit in the document"]})
    scaled = []
    for pg in pages:
        if not pg["unit"]: continue
        u = pg["unit"]
        ok = {}
        for k, rec in pg["raw"].items():
            ok[k] = {f: (v if f in SCALE_SKIP else round(v * u, 2)) for f, v in rec.items()}
            for f in ("_eps_b", "_eps_d"):
                if f in ok[k]: ok[k][f[1:]] = ok[k].pop(f)
        marks = {r.get("_b") for r in ok.values()} - {None}
        for b in (marks if len(marks) > 1 else [pg["basis"]]):
            part = {k: {f: x for f, x in r.items() if f != "_b"} for k, r in ok.items() if len(marks) < 2 or r.get("_b") == b}
            for r in part.values(): r["_m"] = {"by": r.pop("_by", None), "unit": "proven" if pg["proven"] else "printed", "basis": pg["bsrc"] if len(marks) < 2 else "column"}
            scaled.append({"i": pg["i"], "kind": pg["kind"], "basis": b, "ok": part, "rank": pg["rank"], "stated": pg["bsrc"] == "page" or len(marks) > 1})
    # the same figures printed under different dates on two pages: one header is misprinted, so neither date is safe
    # (SAROJA p34 prints "2023 2021 2020" over the FY2023/FY2022/FY2021 balance sheet that p145 dates 2023/2022/2021)
    SAME = {"bs": ("assets", "oeq"), "pl": ("rev", "pat"), "cf": ("cfo", "cfi")}
    # where more pages give the figures one date than any other, only the odd page is held (AVANA p262, an MD&A table
    # dating the FY2023 column 2025, against p72 and p226)
    clash = set()
    for e in scaled:
        fs = SAME[e["kind"]]
        for k, r in e["ok"].items():
            if fs[0] not in r or abs(r[fs[0]]) < 0.05: continue
            dates = collections.Counter()
            for o in scaled:
                if o["kind"] != e["kind"]: continue
                for ko, ro in o["ok"].items():
                    if fs[0] in ro and all(abs(r[f] - ro[f]) <= 0.01 for f in fs if f in r and f in ro): dates[ko] += 1
            if len(dates) < 2: continue
            top = dates.most_common()
            if top[0][1] > top[1][1] and k == top[0][0]: continue
            other = [x for x, _ in top if x != k][0]
            j = next(o["i"] for o in scaled if o["kind"] == e["kind"] and other in o["ok"] and fs[0] in o["ok"][other] and abs(o["ok"][other][fs[0]] - r[fs[0]]) <= 0.01)
            clash.add((e["i"], k, other, j))
    for i_, k_, other, j_ in sorted(clash):
        for e in scaled:
            if e["i"] == i_ and k_ in e["ok"]:
                e["ok"].pop(k_)
                held.append({"p": i_ + 1, "kind": e["kind"], "basis": e["basis"], "period": k_, "why": ["the same figures are dated %s on p%d" % (other, j_ + 1)]})
    # a page that does not say standalone or consolidated: where the document has pages that do, it takes the basis of the
    # stated page whose figures it repeats; with nothing to compare it is held when the document states both bases
    MAIN = {"pl": "rev", "bs": "assets", "cf": "cfo"}
    stated = [e for e in scaled if e["stated"]]
    if stated:
        keep = []
        for e in scaled:
            if e["stated"]: keep.append(e); continue
            f = MAIN[e["kind"]]; fits = []
            for b in ("con", "std"):
                pairs = [(r[f], o["ok"][k][f]) for o in stated if o["basis"] == b and o["kind"] == e["kind"] for k, r in e["ok"].items() if k in o["ok"] and f in r and f in o["ok"][k]]
                if pairs and all(abs(x - y) <= max(0.02, abs(y) * 0.002) for x, y in pairs): fits.append(b)
            both = len({o["basis"] for o in stated}) == 2
            if len(fits) == 1: e["basis"] = fits[0]; how = "repeats the %s page" % fits[0]
            elif not fits and not both and not any(o["kind"] == e["kind"] for o in stated) and \
                    not re.search("standalone" if stated[0]["basis"] == "con" else "consolidated", texts[e["i"]], re.I):
                # ESCONET p50: the heading names no basis, but the page's own note says "Restated Standalone" -> never the other basis
                e["basis"] = stated[0]["basis"]; how = "the document's only stated basis"
            else:
                held.append({"p": e["i"] + 1, "kind": e["kind"], "basis": "?", "period": "*", "why": ["page does not say standalone or consolidated and repeats no page that does"]}); continue
            sect = section_basis(texts, e["i"])
            if sect and sect != e["basis"]:
                # the section this page sits in names the other basis (TECHLABS p137/p138 follow the auditor's report on the
                # "restated Standalone statement of profit and loss", p132-134, but were taken as consolidated)
                held.append({"p": e["i"] + 1, "kind": e["kind"], "basis": e["basis"], "period": "*", "why": ["%s, but the section it sits in is %s" % (how, sect)]}); continue
            for r in e["ok"].values(): r["_m"]["basis"] = how
            keep.append(e)
        scaled = keep
    res, used = {"con": {}, "std": {}}, []
    for pg in F.same_entity_pages(scaled, held):
        for key, rec in pg["ok"].items():
            slot = res[pg["basis"]].setdefault(key, {})
            if slot and slot.get("_rank", -1) > pg["rank"]: continue
            if any(f in slot for f in rec if f[0] != "_") and slot.get("_rank") == pg["rank"]:
                # the same statement printed again: it must repeat the stored figures, else the column is not safe
                if any(f in slot and isinstance(v, float) and f in ("rev", "pbt", "pat", "assets", "cfo") and abs(slot[f] - v) > max(0.02, abs(v) * 0.002) for f, v in rec.items()): slot["_clash"] = pg["i"] + 1
                continue
            meta = rec.pop("_m", {})
            slot.update(rec); slot["_rank"] = pg["rank"]; slot["_p"] = pg["i"] + 1
            slot.setdefault("_pp", {})[pg["kind"]] = pg["i"] + 1
            slot.setdefault("_meta", {})[pg["kind"]] = meta
        used.append(pg["i"] + 1)
    # cross-checks on the merged columns
    for b, per in res.items():
        for key in list(per):
            rec = per[key]
            rec.pop("_rank", None)
            if rec.pop("_clash", None):
                held.append({"p": rec.get("_p"), "kind": "*", "basis": b, "period": key, "why": ["printed twice with different figures"]}); per.pop(key); continue
            m = int(key.split("|")[1])
            said = stub_len.get(int(key[:8]))
            if m == 12 and said:
                ye = collections.Counter(k[4:8] for bb in res.values() for k in bb if k.endswith("|12") and k != key)
                if ye and key[4:8] != ye.most_common(1)[0][0]:
                    # a "year" column ending on a date the document calls a stub, off the document's year-end (RBS p197, SYLVANPLY p245,
                    # VISAMAN p208 "year ended December 31, 2023", WINSOL p218): the 9-month figures, not a year
                    held.append({"p": rec.get("_p"), "kind": "*", "basis": b, "period": key, "why": ["12-month column ending %s, a date the document calls a %s-month period" % (key[:8], dict(said))]}); per.pop(key); continue
            if m in (3, 6, 9) and said and said[m] <= max([v for n, v in said.items() if n != m] or [0]):
                # the document's own words give this period another length at least as often (SATECH: MD&A "half year ended June 30, 2024", statements "three months")
                held.append({"p": rec.get("_p"), "kind": "*", "basis": b, "period": key, "why": ["the document calls the period ending %s %s months" % (key[:8], dict(said))]}); per.pop(key); continue
            cfp = rec.pop("_cfpbt", None)
            if rec.get("pbt") is not None and cfp is not None:
                cands = [rec["pbt"], rec["pbt"] + (rec.get("assoc") or 0)]
                if not any(abs(cfp - x) <= max(0.02, abs(x) * 0.002) for x in cands):
                    # the cash flow may start from profit before exceptional / after the associate share: the walk's other rows are not kept, so hold
                    held.append({"p": rec.get("_p"), "kind": "pl", "basis": b, "period": key, "why": ["cash-flow profit before tax %s != P&L %s" % (cfp, rec["pbt"])]})
                    per.pop(key); continue
                rec["_x"] = 1                                                   # P&L profit before tax confirmed by the cash flow
    # how each stored column was proven goes to the run's state file, not into the published record
    cols = {}
    for b, per in res.items():
        for key, rec in per.items():
            rec.pop("_two", None); rec.pop("_m", None); rec.pop("_by", None)
            cols.setdefault(b, {})[key] = {"pages": rec.pop("_pp", {}), "how": rec.pop("_meta", {}), "cf_pbt": bool(rec.pop("_x", 0))}
    flags["cols"] = cols
    return res, held, sorted(set(used)), flags
