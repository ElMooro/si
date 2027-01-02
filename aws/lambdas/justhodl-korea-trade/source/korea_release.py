"""The figures of one monthly "exports and imports" release of Korea's trade ministry, read from its lines.

The ministry (산업통상부) publishes each month's trade on the 1st of the next month. Whatever shape the release came
in (the article page's own text, a .hwpx or a .hwp attachment - see hangul_docs), it reaches this module as a list of
lines. Read here: the month's exports, imports and balance; exports of each major product with the change on the
year (semiconductors first among them); exports to each major region; and the memory contract prices the ministry
quotes. Amounts are in the release's own unit, 억 달러 (a hundred million dollars), and are handed on in billions.

A figure is only taken from where the release states it; a table whose cells do not pair up is refused, never guessed.
"""
import re

READER = "3"              # the reader's edition: a month the bank gave up on is tried again when this changes
TITLE = re.compile(r"(\d{4})\s*년.*?(\d{1,2})\s*월.*수출입\s*동향")
OTHER = ("정보통신", "ICT", "소재", "부품", "중소", "전망", "점검", "농수산", "방산")
MINUS = "△▵▽−–-"
SIGNS = "△▵▽−–\\-"                                                           # the same marks, for a character class
PAIR = re.compile(r"^([\d,]+(?:\.\d+)?)\(([+%s]?)([\d,]+(?:\.\d+)?)\)$" % SIGNS)
CHANGE = re.compile(r"^\(([+%s]?)([\d,]+(?:\.\d+)?)\)$" % SIGNS)
NUMBER = re.compile(r"^[\d,]+(?:\.\d+)?$")
BARE = re.compile(r"^([+%s])([\d,]+(?:\.\d+)?)$" % SIGNS)
ENGLISH = {
    "반도체": ("semiconductors", "Semiconductors"), "디스플레이": ("displays", "Displays"), "무선통신기기": ("wireless", "Wireless devices"),
    "무선통신": ("wireless", "Wireless devices"), "컴퓨터": ("computers", "Computers"), "자동차": ("autos", "Autos"), "자동차부품": ("auto_parts", "Auto parts"),
    "차부품": ("auto_parts", "Auto parts"), "선박": ("ships", "Ships"), "석유제품": ("petroleum", "Petroleum products"), "석유화학": ("petrochemicals", "Petrochemicals"),
    "이차전지": ("batteries", "Rechargeable batteries"), "일반기계": ("machinery", "General machinery"), "전기기기": ("electrical", "Electrical equipment"),
    "철강": ("steel", "Steel"), "비철금속": ("nonferrous", "Non-ferrous metals"), "농수산식품": ("food", "Agricultural and marine food"),
    "화장품": ("cosmetics", "Cosmetics"), "생활용품": ("household", "Household goods"), "섬유": ("textiles", "Textiles"), "가전": ("appliances", "Home appliances"),
    "바이오헬스": ("biohealth", "Bio-health"), "바이오": ("biohealth", "Bio-health"),
}
REGIONS = {
    "중국": ("china", "China"), "미국": ("us", "United States"), "일본": ("japan", "Japan"), "인도": ("india", "India"), "아세안": ("asean", "ASEAN"),
    "EU(27)": ("eu", "European Union"), "EU": ("eu", "European Union"), "중남미": ("latin_america", "Latin America"), "중동": ("middle_east", "Middle East"),
    "CIS": ("cis", "CIS"), "베트남": ("vietnam", "Vietnam"),
}
TOTAL = ("총수출액", "총수출", "전체", "합계")
SAME = r"(?:(?!다\.).)"   # any character that does not end the sentence
SHARE = (7.0, 75.0)       # semiconductors have been 12 to 52 percent of Korea's exports; a figure outside this band is a part or a slip


class Shape(ValueError):
    """The release does not hold what a monthly release holds, where it holds it."""


def month_of(title):
    """'YYYY-MM' for the title of a monthly release, None for any other release (the ICT one, outlooks, meetings)."""
    title = str(title or "")
    m = TITLE.search(title)
    if not m or any(word in title for word in OTHER):
        return None
    year, month = int(m.group(1)), int(m.group(2))
    return "%04d-%02d" % (year, month) if 2000 <= year <= 2100 and 1 <= month <= 12 else None


def number(text):
    return float(str(text).replace(",", ""))


def signed(sign, text):
    return -number(text) if sign and sign in MINUS else number(text)


def squeeze(lines):
    """Every line joined with no white space at all: for sentences, whose spacing differs from shape to shape."""
    return re.sub(r"\s+", "", " ".join(lines))


def tokens(lines):
    """The lines as tokens, a figure and the change beside it made one token ('630 (+265)' -> '630(+265)')."""
    text = " ".join(lines)
    text = re.sub(r"\(\s+", "(", text)
    text = re.sub(r"\s+\)", ")", text)
    text = re.sub(r"([+%s])\s+(?=\d)" % SIGNS, r"\1", text)
    text = re.sub(r"(?<=\d)\s+\((?=[+%s\d])" % SIGNS, "(", text)
    text = re.sub(r"(?<=\d)\s+(?=[.,]\d)", "", text)
    text = text.replace("총 수출액", "총수출액").replace("구 분", "구분")
    return text.split()


LEAD = r"(?:전년(?:동월|동기|같은월)?(?:\([^()]{0,24}\))?(?:대비|비))?"    # 'compared with the same month a year earlier', in any of its wordings


def _amount(text):
    return number(text), "." in text


def totals(flat, month):
    """Exports, imports and the balance of the month, from the sentences that state them. Each figure is taken only
    where it is the month's own: right after the month ('12월 수출은 ...'), or in the clause that follows the month's
    exports ('..., 수입은 ...'), so the year's totals of an annual release are never taken for the month's. Of the
    places that state a figure, one to a decimal is taken over one in whole numbers."""
    want, out = int(month[5:]), {}

    def month_before(pos):
        m = re.search(r"(\d{1,2})월$", flat[max(0, pos - 4):pos])
        return bool(m) and int(m.group(1)) == want

    def best(found):
        exact = [f for f in found if f[2]]
        return (exact or found or [None])[0]

    exports, ends = [], []
    for m in re.finditer(r"(\d{1,2})월수출은" + LEAD + r"([+%s]?)([\d.]+)%%(증가|감소)한(?:역대\d위)?([\d,]+(?:\.\d+)?)억달러" % SIGNS, flat):
        if int(m.group(1)) != want:
            continue
        amount, exact = _amount(m.group(5))
        exports.append((amount, float(m.group(3)) * (1 if m.group(4) == "증가" else -1), exact))
        ends.append(m.end())
    got = best(exports)
    if got:
        out["exports_usd_bn"], out["exports_yoy_pct"] = round(got[0] / 10, 3), round(got[1], 2)
    imports, after = [], []
    for m in re.finditer(r"수입은" + LEAD + r"([+%s]?)([\d.]+)%%(증가|감소)한([\d,]+(?:\.\d+)?)억달러" % SIGNS, flat):
        if month_before(m.start()) or any(0 <= m.start() - e <= 2 for e in ends):
            amount, exact = _amount(m.group(4))
            imports.append((amount, float(m.group(2)) * (1 if m.group(3) == "증가" else -1), exact))
            after.append(m.end())
    got = best(imports)
    if got:
        out["imports_usd_bn"], out["imports_yoy_pct"] = round(got[0] / 10, 3), round(got[1], 2)
    balance = []
    for m in re.finditer(r"무역수지는(?:전년(?:동월|동기|같은월)?대비[+%s]?[\d,.]+억달러(?:증가|감소|개선|악화)[한된])?([+%s]?)([\d,]+(?:\.\d+)?)억달러(흑자|적자)" % (SIGNS, SIGNS), flat):
        if month_before(m.start()) or any(0 <= m.start() - e <= 2 for e in after):
            amount, exact = _amount(m.group(2))
            balance.append((amount * (1 if m.group(3) == "흑자" else -1), None, exact))
    got = best(balance)
    if got:
        out["balance_usd_bn"] = round(got[0] / 10, 3)
    return out


def pair_at(toks, i):
    """((amount, change), tokens used) for a figure with its change at i - '630(+265)' or '1,153' '+94' - else None."""
    m = PAIR.match(toks[i])
    if m:
        return (number(m.group(1)), signed(m.group(2), m.group(3))), 1
    if NUMBER.match(toks[i]) and i + 1 < len(toks):
        m = BARE.match(toks[i + 1])
        if m:
            return (number(toks[i]), signed(m.group(1), m.group(2))), 2
    return None


def table(toks, start):
    """Groups of names followed by as many figure-and-change tokens, from `start`; [(name, amount, change)]."""
    out, i = [], start
    while i < len(toks):
        names = []
        while i < len(toks) and pair_at(toks, i) is None and len(names) < 12:
            if not re.search(r"[가-힣A-Za-z]", toks[i]) or len(toks[i]) > 12 or "【" in toks[i] or "(" in toks[i] or toks[i].endswith(("다.", "다")):
                names = None
                break
            names.append(toks[i])
            i += 1
        if not names:
            break
        pairs = []
        while i < len(toks) and len(pairs) < len(names):
            got = pair_at(toks, i)
            if got is None:
                break
            pairs.append(got[0])
            i += got[1]
        if len(pairs) != len(names):
            if out:
                break
            raise Shape("a table whose names and figures do not pair up: %d names, %d figures" % (len(names), len(pairs)))
        out.extend((n, a, c) for n, (a, c) in zip(names, pairs))
        if any(n in TOTAL for n in names):
            break
    return out


def items(lines, month):
    """Exports by major product: [{key, name, ko, usd_bn, yoy_pct}], the total left out; [] when the release has no such table."""
    toks = tokens(lines)
    want = str(int(month[5:]))
    start = None
    for i, tok in enumerate(toks):
        joined = "".join(toks[i:i + 14])
        if re.match(r"【?%s월\d+대주요품목별수출액" % want, joined):
            for j in range(i, min(i + 20, len(toks))):
                if "】" in toks[j]:
                    start = j + 1
                    break
            if start is not None:
                break
    if start is None:
        return [], None
    rows = table(toks, start)
    out, total = [], None
    for name, amount, change in rows:
        if name in TOTAL:
            total = {"usd_bn": round(amount / 10, 3), "yoy_pct": change}
            continue
        key, english = ENGLISH.get(name, (None, None))
        out.append({"key": key or name, "name": english or name, "ko": name, "usd_bn": round(amount / 10, 3), "yoy_pct": change, "rounded": True})
    return out, total


def precise(flat, rows):
    """Where a sentence states a product's exports to a decimal, take that over the table's rounded figure."""
    for row in rows:
        m = re.search(r"%s(?:수출)?\(([\d,]+\.\d+)억달러,([+%s]?)([\d,]+(?:\.\d+)?)%%?\)" % (re.escape(row["ko"]), SIGNS), flat)
        if m:
            amount, change = number(m.group(1)) / 10, signed(m.group(2), m.group(3))
            if abs(amount - row["usd_bn"]) <= 0.06 and abs(change - row["yoy_pct"]) <= 0.6:
                row.update(usd_bn=round(amount, 3), yoy_pct=round(change, 2), rounded=False)
    return rows


PARTS = ("메모리", "시스템", "차세대", "비메모리")       # a word before 반도체 that makes it a part of the product, not the product


def stated(text, name):
    """A product's exports where a sentence states them outright - '반도체 수출(448.2억 달러, +199.5%)' - as
    (billions, change), from the lines joined with single spaces; None when no sentence does. A part of the product
    ('메모리 반도체 (94.7억 달러, ...)') is not the product."""
    pattern = re.compile(r"%s\s*(?:수출)?\s*\(\s*([\d,]+\.\d+)\s*억\s*달러\s*,\s*([+%s]?)\s*([\d,]+(?:\.\d+)?)\s*%%?\s*\)" % (re.escape(name), SIGNS))
    for m in pattern.finditer(text):
        lead = text[max(0, m.start() - 8):m.start()].rstrip()
        if lead.endswith(PARTS) or (lead and re.match(r"[가-힣A-Za-z]", lead[-1]) and text[m.start() - 1] != " "):
            continue                                    # '메모리 반도체', or the tail of a longer word such as 자동차부품
        return round(number(m.group(1)) / 10, 3), round(signed(m.group(2), m.group(3)), 2)
    return None


def listed(flat):
    """Products an older release lists with figures after '증가품목 ... (억 달러, %) :' - [(name, amount, change, to a decimal)]."""
    m = re.search(r"(?:증가품목수출액?·증감률|수출증가품목|증가품목)\(억달러,%%\):((?:[가-힣A-Za-z·]{1,10}[\d,]+(?:\.\d+)?\([+%s]?[\d,]+(?:\.\d+)?\),?)+)" % SIGNS, flat)
    if not m:
        return []
    return [(n, number(a), signed(s, c), "." in a) for n, a, s, c in re.findall(r"([가-힣A-Za-z·]{1,10}?)([\d,]+(?:\.\d+)?)\(([+%s]?)([\d,]+(?:\.\d+)?)\)" % SIGNS, m.group(1))]


def year_line(flat, month, what):
    """The year's month-by-month line of an older release, for exports ('exports') or semiconductors ('chips'):
    {'YYYY-MM': (usd_bn, yoy_pct)} through the release's own month; {} when the release has no such line."""
    head = r"반도체(?:월별)?수출추이\(억달러,%\)" if what == "chips" else r"년수출추이\(억달러,전년(?:동월)?대비%\)"
    m = re.search(head + r":(?:※역대순위:.{0,90}?(?=1월\d))?((?:\d{1,2}월[\d,]+(?:\.\d+)?\([^()]{1,24}\)→?)+)", flat)
    if not m:
        return {}
    out, year, last = {}, int(month[:4]), int(month[5:])
    for mon, amount, sign, change in re.findall(r"(\d{1,2})월([\d,]+(?:\.\d+)?)\(([+%s]?)([\d,]+(?:\.\d+)?)" % SIGNS, m.group(1)):
        if 1 <= int(mon) <= last:
            out["%04d-%02d" % (year, int(mon))] = (round(number(amount) / 10, 3), signed(sign, change))
    return out if out and max(out) == month else {}


SIGNED = re.compile(r"^\(?([+%s]?)([\d,]+(?:\.\d+)?)\)?$" % SIGNS)


def columns(lines, month, what):
    """A table of the older layouts, one cell a line, by columns: '구분' and the names, '수출액' and an amount for each,
    '증감률' and a change for each, sometimes a row of ranks; the products in two such blocks. `what` is '품목'
    (products) or '지역' (regions). The month's own table only: a heading that names another month, or a year, is
    passed over. -> ([(name, amount, change, to a decimal)], total or None); ([], None) when there is none."""
    want = int(month[5:])
    cells = [re.sub(r"\s+", "", x) for x in lines]
    for i, cell in enumerate(cells):
        m = re.match(r"^【?(?:(\d{1,2})월)?\d+대주요%s별수출액" % what, cell)
        if not m or (m.group(1) and int(m.group(1)) != want):
            continue
        rows, total, j = [], None, i + 1
        while True:
            k = next((k for k in range(j, min(j + 14, len(cells))) if cells[k] == "구분"), None)
            if k is None or any(len(cells[x]) > 8 for x in range(j, k)):
                break
            names, j = [], k + 1
            while j < len(cells) and cells[j] != "수출액" and len(names) < 14:
                names.append(cells[j])
                j += 1
            if j >= len(cells) or not names or any(len(n) > 10 or not re.search(r"[가-힣A-Za-z]", n) for n in names):
                break
            amounts = lines[j + 1:j + 1 + len(names)]
            j += 1 + len(names)
            if len(amounts) != len(names) or not all(NUMBER.match(a.strip()) for a in amounts) or j >= len(cells) or cells[j] != "증감률":
                break
            changes = [SIGNED.match(c) for c in cells[j + 1:j + 1 + len(names)]]
            j += 1 + len(names)
            if len(changes) != len(names) or not all(changes):
                break
            for name, amount, change in zip(names, amounts, changes):
                row = (name, number(amount.strip()), signed(change.group(1), change.group(2)), "." in amount)
                if name in TOTAL:
                    total = row
                else:
                    rows.append(row)
            if total:
                break
        if rows and total:
            return rows, total
    return [], None


def regions(lines, month):
    """Exports by major region: [{key, name, ko, usd_bn, yoy_pct}]; [] when the release has no such table in this layout."""
    toks = tokens(lines)
    want = str(int(month[5:]))
    for i, tok in enumerate(toks):
        if not re.match(r"【?%s월\d+대주요지역별수출액" % want, "".join(toks[i:i + 14])):
            continue
        j = next((k for k in range(i, min(i + 20, len(toks))) if "】" in toks[k]), None)
        if j is None:
            continue
        j += 1
        if j < len(toks) and toks[j] == "구분":
            j += 1
        names = []
        while j < len(toks) and toks[j] != "수출액" and len(names) < 14:
            names.append(toks[j])
            j += 1
        if j >= len(toks) or not names:
            continue
        j += 1
        amounts = []
        while j < len(toks) and NUMBER.match(toks[j]) and len(amounts) < len(names):
            amounts.append(number(toks[j]))
            j += 1
        if j < len(toks) and toks[j] == "증감률":
            j += 1
        changes = []
        while j < len(toks) and CHANGE.match(toks[j]) and len(changes) < len(names):
            m = CHANGE.match(toks[j])
            changes.append(signed(m.group(1), m.group(2)))
            j += 1
        if not (len(names) == len(amounts) == len(changes)):
            continue                                    # a table of another layout (an annex): not this one
        out = []
        for name, amount, change in zip(names, amounts, changes):
            if name in TOTAL:
                continue
            key, english = REGIONS.get(name, (None, None))
            out.append({"key": key or name, "name": english or name, "ko": name, "usd_bn": round(amount / 10, 3), "yoy_pct": change})
        return out
    return []


def annex(lines, month):
    """{region name: (usd_bn, yoy_pct)} from the annex table '② 주요 지역별 수출 추이 (백만달러, 전년동기대비%)': a row per
    region with last year's total and thirteen months in millions of dollars, then the same fourteen changes. The
    release's own month is the table's last column; {} when the table is not there or its last month is another."""
    want = "%d월" % int(month[5:])
    cells = [re.sub(r"\s+", "", x) for x in lines]
    for i, cell in enumerate(cells):
        if not (cell.startswith("②") and cell.endswith("주요지역별수출추이")):
            continue
        j, labels = i + 1, []
        while j < len(cells) and j < i + 40 and cells[j] not in REGIONS:
            if re.fullmatch(r"\d{1,2}월", cells[j]):
                labels.append(cells[j])
            j += 1
        if len(labels) < 2 or labels[-1] != want:
            continue
        n, out = len(labels) + 1, {}
        while j + 2 * n < len(cells) and cells[j] in REGIONS:
            amounts, changes = cells[j + 1:j + 1 + n], cells[j + 1 + n:j + 1 + 2 * n]
            if not all(NUMBER.match(a) for a in amounts) or not all(CHANGE.match(c) for c in changes):
                break
            last = CHANGE.match(changes[-1])
            out[cells[j]] = (round(number(amounts[-1]) / 1000, 3), signed(last.group(1), last.group(2)))
            j += 1 + 2 * n
        return out
    return {}


def others(lines, flat, month, places):
    """The regions an older release leaves out of its six-region table but states elsewhere: the annex's region table
    (exact, in millions; see annex), else a footnote '기타지역
    '23.7월 수출액 : (일본)23.5억달러(△5.9%), (인도)14.3억달러(△39.5%)', or the regional detail section's line
    '일본 수출액/증감률(억달러):('22.7)25.0(△2.7%)→('23.7)23.5(△5.9%)'. The release's own month only; a region the
    table already has is left as the table gives it."""
    have = {p["key"] for p in places} | {"vietnam"}          # the nine markets the later releases tabulate; Vietnam is in ASEAN
    yy, mm = month[2:4], str(int(month[5:]))
    out = []

    def add(name, amount, sign, change):
        key, english = REGIONS.get(name, (None, None))
        if key and key not in have:
            have.add(key)
            out.append({"key": key, "name": english, "ko": name, "usd_bn": round(number(amount) / 10, 3), "yoy_pct": signed(sign, change)})

    for name, (usd_bn, change) in annex(lines, month).items():
        key, english = REGIONS.get(name, (None, None))
        if key and key not in have:
            have.add(key)
            out.append({"key": key, "name": english, "ko": name, "usd_bn": usd_bn, "yoy_pct": change, "from": "the annex's region table"})
    names = "|".join(re.escape(k) for k in REGIONS if not k.startswith("EU"))
    for note in re.finditer(r"기타지역[\'‘’]?(\d{2})\.(\d{1,2})월?수출액:(.{0,240}?)(?=\*|$|□|【)", flat):
        if (note.group(1), str(int(note.group(2)))) != (yy, mm):
            continue
        for m in re.finditer(r"\((%s)\)([\d.]+)억달러\(([+%s]?)([\d.]+)%%\)" % (names, SIGNS), note.group(3)):
            add(m.group(1), m.group(2), m.group(3), m.group(4))
    for m in re.finditer(r"(%s)수출액/증감률\(억달러\):\([\'‘’]\d{2}\.\d{1,2}\)[\d.]+\([^()]*\)→\([\'‘’](\d{2})\.(\d{1,2})\)([\d.]+)\(([+%s]?)([\d.]+)%%\)" % (names, SIGNS), flat):
        if (m.group(2), str(int(m.group(3)))) == (yy, mm):
            add(m.group(1), m.group(4), m.group(5), m.group(6))
    return out


def memory(flat, month):
    """The memory contract prices the release quotes: {'dram': {label, months, usd}, 'nand': {...}} or {}."""
    m = re.search(r"메모리고정가격추이\(\$,(.{4,80}?)\):\(DDR(\d)(\d+)Gb\)([\d.→]+),\(NAND(\d+)Gb\)([\d.→]+)", flat)
    if not m:
        return {}
    labels = [x for x in re.split(r"→", m.group(1)) if x]
    year, months = None, []
    for label in labels:
        y = re.search(r"(\d{2})\.(\d{1,2})월", label)
        if y:
            year, mon = 2000 + int(y.group(1)), int(y.group(2))
        else:
            only = re.search(r"(\d{1,2})월", label)
            if not only or year is None:
                return {}
            mon = int(only.group(1))
            if months and mon < int(months[-1][5:]):
                year += 1
        months.append("%04d-%02d" % (year, mon))
    dram = [number(x) for x in m.group(4).split("→") if x]
    nand = [number(x) for x in m.group(6).split("→") if x]
    if not months or months[-1] != month or len(dram) != len(months) or len(nand) != len(months):
        return {}
    return {"dram": {"label": "DDR%s %sGb" % (m.group(2), m.group(3)), "months": months, "usd": dram},
            "nand": {"label": "NAND %sGb" % m.group(5), "months": months, "usd": nand}}


def read(lines, month):
    """One release's figures: {'month', totals, 'items', 'regions', 'memory', 'chips'}; raises Shape when it is not one."""
    if not isinstance(lines, list) or not all(isinstance(x, str) for x in lines):
        raise Shape("lines expected")
    if not re.fullmatch(r"\d{4}-\d{2}", str(month)):
        raise Shape("a month expected")
    flat = squeeze(lines)
    out = {"month": month}
    out.update(totals(flat, month))
    rows, total = items(lines, month)
    if not rows:                                        # the older layouts: the month's products table by columns
        found, last = columns(lines, month, "품목")
        for name, amount, change, exact in found:
            key, english = ENGLISH.get(name, (None, None))
            rows.append({"key": key or name, "name": english or name, "ko": name, "usd_bn": round(amount / 10, 3), "yoy_pct": change, "rounded": not exact})
        total = {"usd_bn": round(last[1] / 10, 3), "yoy_pct": last[2]} if last else None
    rows = precise(flat, rows)
    places = regions(lines, month)
    if not places:
        found, _ = columns(lines, month, "지역")
        for name, amount, change, exact in found:
            key, english = REGIONS.get(name, (None, None))
            places.append({"key": key or name, "name": english or name, "ko": name, "usd_bn": round(amount / 10, 3), "yoy_pct": change})
    if places:
        places = places + others(lines, flat, month, places)
    out["items"], out["regions"], out["memory"] = rows, places, memory(flat, month)
    if total and "exports_usd_bn" not in out:
        out["exports_usd_bn"], out["exports_yoy_pct"] = total["usd_bn"], total["yoy_pct"]
    if total and "exports_usd_bn" in out and abs(total["usd_bn"] - out["exports_usd_bn"]) > 0.11:
        raise Shape("the products table's total (%s) is not the month's exports (%s)" % (total["usd_bn"], out["exports_usd_bn"]))
    text = re.sub(r"\s+", " ", " ".join(lines))
    if not rows:
        for name, amount, change, exact in listed(flat):
            key, english = ENGLISH.get(name, (None, None))
            rows.append({"key": key or name, "name": english or name, "ko": name, "usd_bn": round(amount / 10, 3), "yoy_pct": change, "rounded": not exact})
        if not rows:                                    # the layout that states each product in a sentence and gives no table
            seen = set()
            for name in sorted(ENGLISH, key=len, reverse=True):
                key, english = ENGLISH[name]
                got = stated(text, name)
                if got and key not in seen:
                    seen.add(key)
                    rows.append({"key": key, "name": english, "ko": name, "usd_bn": got[0], "yoy_pct": got[1], "rounded": False})
            rows.sort(key=lambda r: -r["usd_bn"])
        out["items"], out["items_listed_only"] = rows, bool(rows)
    out["year_lines"] = {"exports": year_line(flat, month, "exports"), "chips": year_line(flat, month, "chips")}
    chips = next((r for r in rows if r["key"] == "semiconductors"), None)
    if chips is None or chips.get("rounded"):
        said = stated(text, "반도체")
        m = None if said else re.search(r"반도체수출은" + SAME + r"{0,220}?([\d,]+\.\d+)억달러\(([+%s]?)([\d,]+(?:\.\d+)?)%%\)를기록" % SIGNS, flat)
        if m:
            said = (number(m.group(1)) / 10, signed(m.group(2), m.group(3)))
        elif not said:
            m = re.search(r"반도체수출은" + SAME + r"{0,160}?([+%s]?)([\d,]+(?:\.\d+)?)%%(증가|감소)한([\d,]+\.\d+)억달러" % SIGNS, flat)
            if m:
                said = (number(m.group(4)) / 10, signed(m.group(1), m.group(2)) * (1 if m.group(3) == "증가" else -1))
        if said and (chips is None or (abs(said[0] - chips["usd_bn"]) <= 0.06 and abs(said[1] - chips["yoy_pct"]) <= 0.6)):
            if chips is None:
                chips = {"key": "semiconductors", "name": "Semiconductors", "ko": "반도체"}
            chips.update(usd_bn=round(said[0], 3), yoy_pct=round(said[1], 2), rounded=False)
    if chips is None and out["year_lines"]["chips"].get(month):
        amount, change = out["year_lines"]["chips"][month]
        chips = {"key": "semiconductors", "name": "Semiconductors", "ko": "반도체", "usd_bn": amount, "yoy_pct": change, "rounded": True}
    if chips is None or "exports_usd_bn" not in out:
        raise Shape("no exports total or no semiconductor figure in the release")
    share = 100 * chips["usd_bn"] / out["exports_usd_bn"] if out["exports_usd_bn"] > 0 else 0
    if not (SHARE[0] <= share <= SHARE[1]):
        raise Shape("the semiconductor figure found (%s) is %.1f%% of the month's exports: not the product's total" % (chips["usd_bn"], share))
    out["chips"] = {"usd_bn": chips["usd_bn"], "yoy_pct": chips["yoy_pct"], "rounded": chips.get("rounded", False),
                    "share_pct": round(100 * chips["usd_bn"] / out["exports_usd_bn"], 2)}
    return out
