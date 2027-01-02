"""The People's Bank of China's monthly statistics tables, read as it publishes them. No network here.

The bank's Survey and Statistics Department keeps one page a year ("YYYY年统计数据"); under it a section for money and
banking (货币统计概览) and one for aggregate financing (社会融资规模); each section lists its tables as a label followed by
three links (htm, xls, pdf). The htm address changes at every monthly update, so it is always looked up, never kept.

Three tables are read (shapes as served 2026-12-07, checked back to 2016; ops 7309):

  Money Supply (货币供应量), unit 100 million yuan
      项目 Item | 2026.01 | ... | 2026.12
      货币和准货币（M2） | ...            the label sits in the first, second or third cell (M2, M1, M0)
      [later blocks: the bank's own comparable figures after it changed a definition]

  Aggregate Financing to the Real Economy (Flow) (社会融资规模增量统计表), unit 100 million yuan
      社会融资规模增量 | 人民币贷款 | ...      one row of column names
      2026.01 | 72185 | 49016 | ...        one row a month; only the FIRST block is read

  Aggregate Financing to the Real Economy (Stock) (社会融资规模存量统计表), unit trillion yuan
      | 2026.1 | 2026.2 | ...              months, each over two columns
      社会融资规模存量 AFRE(stock) | 449.11 | 8.2 | 451.40 | 8.2 | ...   stock, growth %, month by month

A cell that is not a number is no figure: it is left out, never read as zero.
"""
import math
import re
import urllib.parse

ROOT_PAGE = "https://www.pbc.gov.cn/diaochatongjisi/116219/116319/index.html"
HOST = "www.pbc.gov.cn"
SECTIONS = {"money": "货币统计概览", "afre": "社会融资规模"}
# table key -> (section, the label the section page gives the table)
TABLES = {"money": ("money", "货币供应量"), "afre_flow": ("afre", "社会融资规模增量统计表"), "afre_stock": ("afre", "社会融资规模存量统计表")}
NOT_THESE = ("地区",)                                   # the by-province quarterly tables carry the same words
MONEY_ROWS = (("m2", "货币和准货币"), ("m1", "货币(M1)"), ("m0", "流通中货币"))
# the bank's Chinese name for a component (as it starts) -> the key kept; order = most specific first
COMPONENTS = (("total", "社会融资规模增量"), ("total", "社会融资规模存量"), ("rmb_loans", "人民币贷款"), ("fx_loans", "外币贷款"),
              ("entrusted_loans", "委托贷款"), ("trust_loans", "信托贷款"), ("bankers_acceptances", "未贴现银行承兑汇票"),
              ("corporate_bonds", "企业债券"), ("government_bonds", "政府债券"), ("local_special_bonds", "地方政府专项债券"),
              ("equity", "非金融企业境内股票"), ("asset_backed", "存款类金融机构资产支持证券"), ("written_off", "贷款核销"))
ENGLISH = {"total": "Aggregate financing to the real economy", "rmb_loans": "RMB loans", "fx_loans": "Foreign-currency loans",
           "entrusted_loans": "Entrusted loans", "trust_loans": "Trust loans", "bankers_acceptances": "Undiscounted bankers' acceptances",
           "corporate_bonds": "Corporate bonds", "government_bonds": "Government bonds", "local_special_bonds": "Local government special bonds",
           "equity": "Equity financing by non-financial companies", "asset_backed": "Asset-backed securities of depository institutions",
           "written_off": "Loans written off", "m2": "Broad money (M2)", "m1": "Narrow money (M1)", "m0": "Currency in circulation (M0)"}
_MONTH = re.compile(r"^((?:19|20)\d\d)[.年/-]\s*(\d{1,2})月?$")


class Shape(ValueError):
    """The page or table is not in the shape this reader knows: nothing is taken from it."""


def text(body):
    """A page's bytes as text (the site serves UTF-8; older files are GB18030)."""
    if isinstance(body, str):
        return body
    for enc in ("utf-8", "gb18030"):
        try:
            return body.decode(enc)
        except UnicodeDecodeError:
            continue
    return body.decode("utf-8", "ignore")


def plain(label):
    """A label without white space, with full-width brackets and colons folded to plain ones."""
    out = re.sub(r"\s+|&nbsp;", "", label or "")
    return out.replace("（", "(").replace("）", ")").replace("：", ":").replace("&amp;", "&")


def anchors(html, base):
    out = []
    for m in re.finditer(r"<a\b([^>]*)>(.*?)</a>", html, re.I | re.S):
        href = re.search(r"href\s*=\s*[\"']([^\"'#]+)", m.group(1), re.I)
        if href:
            out.append((urllib.parse.urljoin(base, href.group(1).strip()), re.sub(r"<[^>]+>|&nbsp;|\s+", " ", m.group(2)).strip()))
    return out


def on_host(url):
    return urllib.parse.urlparse(url).netloc.lower() == HOST and urllib.parse.urlparse(url).scheme == "https"


def year_pages(html, base=ROOT_PAGE):
    """{year: address} from the statistics root."""
    out = {}
    for url, label in anchors(html, base):
        m = re.match(r"^((?:19|20)\d\d)年统计数据$", plain(label))
        if m and on_host(url):
            out.setdefault(int(m.group(1)), url)
    if not out:
        raise Shape("the statistics root lists no year")
    return out


def section_pages(html, base):
    """{"money": address, "afre": address} from a year's page."""
    out = {}
    for url, label in anchors(html, base):
        for key, name in SECTIONS.items():
            if key not in out and plain(label).startswith(name) and on_host(url):
                out[key] = url
    return out


def table_files(html, base):
    """[(label, htm address)] from a section page: each table is its label followed by an 'htm' link."""
    html = re.sub(r"<script.*?</script>|<style.*?</style>|<!--.*?-->", " ", html, flags=re.S | re.I)
    html = re.sub(r"<a\b[^>]*?href\s*=\s*[\"']([^\"']+)[\"'][^>]*>", lambda m: '<a href="%s">' % m.group(1).strip(), html, flags=re.I)
    html = re.sub(r"(&nbsp;|\s)+", " ", re.sub(r"<(?!a href=|/a>)[^>]*>", " ", html))
    out = []
    for m in re.finditer(r'([^<>]{2,200}?)\s*<a href="([^"]+?\.html?)">\s*htm\s*</a>', html):
        url = urllib.parse.urljoin(base, m.group(2))
        if on_host(url):
            out.append((m.group(1).strip(), url))
    return out


def pick(files, key):
    """The address of one of the three tables among a section's files, or None."""
    name = TABLES[key][1]
    for label, url in files:
        if plain(label).startswith(name) and not any(w in label for w in NOT_THESE):
            return url
    return None


def cells(html):
    """The table's rows as lists of cell text."""
    rows = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", html, re.I | re.S):
        row = [re.sub(r"<[^>]+>|&nbsp;|\s+", " ", c).strip() for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.I | re.S)]
        if any(row):
            rows.append(row)
    return rows


def number(cell):
    """A figure, or None. Thousands marks and a percent sign are taken off; anything else is not a figure."""
    if not isinstance(cell, str):
        return None
    s = cell.replace(",", "").replace("，", "").replace("%", "").replace("％", "").replace("−", "-").strip()
    if not re.fullmatch(r"[-+]?(\d+\.?\d*|\.\d+)", s):
        return None
    v = float(s)
    return v if math.isfinite(v) else None


def month(cell):
    """"2026.01", "2026.1" -> "2026-01"; anything else None."""
    m = _MONTH.match(plain(cell)) if isinstance(cell, str) else None
    if not m or not 1 <= int(m.group(2)) <= 12:
        return None
    return "%s-%02d" % (m.group(1), int(m.group(2)))


def _label(row):
    """(index, text) of a row's first cell with text."""
    for i, c in enumerate(row):
        if c:
            return i, c
    return None, ""


def _months_in(row):
    return [(i, month(c)) for i, c in enumerate(row) if month(c)]


def _component(label):
    p = plain(label)
    if p.startswith("其中:"):
        p = p[3:]
    for key, name in COMPONENTS:
        if p.startswith(name):
            return key
    return None


def parse_money(html):
    """{"unit", "months", "series": {m2|m1|m0: {month: 100 million yuan}}, "comparable": {...}, "comparable_growth": {...}}.

    `comparable` is the bank's own restated balance for months of an earlier year, given when it changes a definition
    (narrow money from January 2025); `comparable_growth` its restated growth, percent on the year."""
    rows = cells(html)
    out = {"unit": "100 million yuan", "months": [], "series": {k: {} for k, _ in MONEY_ROWS}, "comparable": {}, "comparable_growth": {}}
    block, months, about = 0, [], None
    for row in rows:
        found = _months_in(row)
        if len(found) >= 6:
            block += 1
            months = [m for _, m in found]
            if block == 1:
                out["months"] = months
            continue
        at, label = _label(row)
        if at is None:
            continue
        p = plain(label)
        if block == 0:
            continue
        values = [number(c) for c in row[at + 1:at + 1 + len(months)]]
        if not any(v is not None for v in values):
            if "M1" in p or "狭义货币" in p:
                about = "m1"
            elif "M2" in p or "广义货币" in p:
                about = "m2"
            continue
        if block == 1:
            for key, name in MONEY_ROWS:
                if p.startswith(name) and not out["series"][key]:
                    out["series"][key] = {m: v for m, v in zip(months, values) if v is not None}
        else:
            which = "m2" if p.startswith("M2") else "m1" if p.startswith("M1") else about
            if which is None:
                continue
            if p.startswith("余额") or p.startswith("Balance"):
                out["comparable"].setdefault(which, {}).update({m: v for m, v in zip(months, values) if v is not None})
            elif p.startswith("同比增速") or p.startswith("M2") or p.startswith("M1"):
                out["comparable_growth"].setdefault(which, {}).update({m: v for m, v in zip(months, values) if v is not None})
    if not out["months"] or not out["series"]["m2"]:
        raise Shape("no Money Supply table: %d rows, no M2 row under a row of months" % len(rows))
    years = {m[:4] for m in out["months"]}
    if len(years) != 1:
        raise Shape("the Money Supply table's months are of %d years" % len(years))
    return out


def parse_flow(html):
    """{"unit", "columns": [keys], "rows": {month: {key: 100 million yuan}}} - the table's first block only."""
    rows = cells(html)
    names, out, begun = None, {}, False
    for row in rows:
        if names is None:
            keys = [_component(c) for c in row]
            if keys and keys[0] == "total" and "rmb_loans" in keys:
                names = keys
            continue
        m = month(row[0]) if row else None
        if m is None:
            if begun:
                break                                         # notes, or a second block with another meaning
            continue
        begun = True
        values = {}
        for key, cell in zip(names, row[1:]):
            v = number(cell)
            if key and v is not None:
                values[key] = v
        if values:
            out[m] = values
    if names is None or not out:
        raise Shape("no flow table: %d rows, %s" % (len(rows), "no row of column names" if names is None else "no month with figures"))
    return {"unit": "100 million yuan", "columns": [k for k in names if k], "rows": out}


def parse_stock(html):
    """{"unit", "months", "rows": {key: {month: {"stock": trillion yuan, "growth": percent on the year}}}}."""
    rows = cells(html)
    months, out = [], {}
    for row in rows:
        if not months:
            found = _months_in(row)
            if len(found) >= 6:
                months = [m for _, m in found]
            continue
        at, label = _label(row)
        if at is None:
            continue
        key = _component(label)
        if key is None:
            if plain(label).startswith("注") and out:
                break
            continue
        if key in out:
            continue
        figures = [number(c) for c in row[at + 1:at + 1 + 2 * len(months)]]
        series = {}
        for i, m in enumerate(months):
            stock = figures[2 * i] if 2 * i < len(figures) else None
            growth = figures[2 * i + 1] if 2 * i + 1 < len(figures) else None
            if stock is not None:
                series[m] = {"stock": stock, "growth": growth}
        if series:
            out[key] = series
    if not months or "total" not in out:
        raise Shape("no stock table: %d rows, %s" % (len(rows), "no row of months" if not months else "no total row"))
    return {"unit": "trillion yuan", "months": months, "rows": out}


PARSERS = {"money": parse_money, "afre_flow": parse_flow, "afre_stock": parse_stock}
