"""Taiwan's monthly company revenue as the exchanges publish it: the reading of one month's file, and the bank's panel.

Every company listed in Taiwan files last month's revenue by the 10th. The Market Observation Post System hands each
month out as one CSV per market (listed = sii, over the counter = otc), with the same fields as the exchanges' open-data
feeds (Open Government Data License, version 1.0):

    出表日期,資料年月,公司代號,公司名稱,產業別,營業收入-當月營收,營業收入-上月營收,營業收入-去年當月營收,...,備註
    "115/12/06","114/10","2330","台積電","半導體業","367473051",...

Years are in the Republic of China calendar (115 = 2026). Revenue is in thousands of New Taiwan dollars.
"""
import csv
import hashlib
import io
import json
import re

VERSION = "1.0.0"
FIRST = "2013-01"                         # the first month the CSV download answers for (ops 7287)
MARKETS = ("sii", "otc")
MARKET_NAMES = {"sii": "Taiwan Stock Exchange", "otc": "Taipei Exchange"}
URL = "https://mopsov.twse.com.tw/server-java/FileDownLoad?step=9&functionName=show_file2&filePath=/t21/%s/&fileName=t21sc03_%d_%d.csv"
F_REPORTED, F_MONTH, F_CODE, F_NAME, F_INDUSTRY = "出表日期", "資料年月", "公司代號", "公司名稱", "產業別"
F_REVENUE, F_PREV, F_YEAR_AGO, F_YTD, F_YTD_AGO, F_NOTE = "營業收入-當月營收", "營業收入-上月營收", "營業收入-去年當月營收", "累計營業收入-當月累計營收", "累計營業收入-去年累計營收", "備註"
REQUIRED = (F_MONTH, F_CODE, F_NAME, F_REVENUE, F_YEAR_AGO)
CODE = re.compile(r"^\d{4,6}[A-Z]?$")
ROW = ["market", "revenue", "year_ago", "prev_month", "ytd", "ytd_year_ago", "table_date"]


def url(market, month):
    return URL % (market, int(month[:4]) - 1911, int(month[5:7]))


def month_before(month, k=1):
    y, m = int(month[:4]), int(month[5:7])
    n = y * 12 + (m - 1) - k
    return "%04d-%02d" % (n // 12, n % 12 + 1)


def months(first, last):
    out, m = [], last
    while m >= first:
        out.append(m)
        m = month_before(m)
    return out[::-1]


def roc_month(text):
    """'114/10' or '11410' -> '2025-10'; None when it is not a month."""
    t = str(text or "").strip()
    try:
        y, m = t.split("/") if "/" in t else (t[:-2], t[-2:])
        y, m = int(y), int(m)
    except ValueError:
        return None
    return "%04d-%02d" % (y + 1911, m) if 1 <= m <= 12 and 1 <= y <= 300 else None


def roc_day(text):
    """'115/12/06' or '1151206' -> '2026-12-06'; None when it is not a day."""
    t = str(text or "").strip()
    try:
        y, m, d = t.split("/") if "/" in t else (t[:-4], t[-4:-2], t[-2:])
        y, m, d = int(y), int(m), int(d)
    except ValueError:
        return None
    return "%04d-%02d-%02d" % (y + 1911, m, d) if 1 <= m <= 12 and 1 <= d <= 31 and 1 <= y <= 300 else None


def whole(text):
    t = str(text if text is not None else "").strip().replace(",", "")
    if not t or t in ("-", "--"):
        return None
    try:
        return int(float(t))
    except ValueError:
        return None


def read_csv(raw, month):
    """The companies of one month's file: [{code, name, industry, revenue, year_ago, prev_month, ytd, ytd_year_ago, table_date, note}]
    (table_date is the day the exchange produced the table, the same for every row - not the day a company filed).
    [] when the answer is no table (nothing filed yet). ValueError when it is a table of another shape or another month."""
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("big5", "replace")
    lines = list(csv.reader(io.StringIO(text)))
    at = next((i for i, row in enumerate(lines) if F_CODE in [c.strip() for c in row]), None)
    if at is None:
        if any(len(row) > 8 for row in lines):
            raise ValueError("a table without the company-code column")
        return []
    head = [c.strip() for c in lines[at]]
    missing = [f for f in REQUIRED if f not in head]
    if missing:
        raise ValueError("the file no longer has the fields %s" % missing)
    ix = {f: head.index(f) for f in head}

    def cell(row, f):
        i = ix.get(f)
        return row[i].strip() if i is not None and i < len(row) else ""

    out, seen, other = [], set(), 0
    for row in lines[at + 1:]:
        code = cell(row, F_CODE)
        if not CODE.match(code) or code in seen:
            continue
        if roc_month(cell(row, F_MONTH)) != month:
            other += 1
            continue
        revenue = whole(cell(row, F_REVENUE))
        if revenue is None:
            continue
        seen.add(code)
        out.append({"code": code, "name": cell(row, F_NAME), "industry": cell(row, F_INDUSTRY), "revenue": revenue, "year_ago": whole(cell(row, F_YEAR_AGO)),
                    "prev_month": whole(cell(row, F_PREV)), "ytd": whole(cell(row, F_YTD)), "ytd_year_ago": whole(cell(row, F_YTD_AGO)),
                    "table_date": roc_day(cell(row, F_REPORTED)), "note": cell(row, F_NOTE)})
    if other and not out:
        raise ValueError("the file answers for another month than %s" % month)
    return out


def signature(rows):
    body = sorted((r["code"], r["revenue"], r["year_ago"], r["ytd"]) for r in rows)
    return hashlib.sha256(json.dumps(body, separators=(",", ":")).encode()).hexdigest()[:24]


def month_rows(market, rows):
    return {r["code"]: [market, r["revenue"], r["year_ago"], r["prev_month"], r["ytd"], r["ytd_year_ago"], r["table_date"]] for r in rows}


def new_panel():
    return {"schema": "taiwan-revenue-panel.v1", "unit": "thousand New Taiwan dollars", "months": [], "revenue": {}}


def panel_merge(panel, changes):
    """The panel with whole months set at once. changes: {month: {code: revenue}} - a month given here is replaced whole
    (a company it no longer names loses that month's figure); every other month is kept as held."""
    old = list(panel.get("months") or [])
    all_months = sorted(set(old) | set(changes))
    held = panel.get("revenue") or {}
    codes = set(held)
    for values in changes.values():
        codes |= set(values)
    made = {}
    for code in codes:
        was = dict(zip(old, held.get(code) or []))
        for month, values in changes.items():
            was[month] = values.get(code)
        row = [was.get(m) for m in all_months]
        if any(v is not None for v in row):
            made[code] = row
    return {"schema": "taiwan-revenue-panel.v1", "unit": "thousand New Taiwan dollars", "months": all_months, "revenue": made}
