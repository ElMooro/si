"""Pure pieces of the leverage pulse: margin debt (FINRA) and 3x bull and 3x inverse funds (flows and performance).

Khalid, 2026-12-13: "On the side panel post also margin and also how much money is pouring into 3x bullish and bearish
etfs and how the 3x bullish and 3x inverse etfs are performing".
"""
from datetime import datetime, timedelta, timezone
import io
import re
import zipfile

MONTHS = {m: i + 1 for i, m in enumerate(("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"))}

# Market tops that came after a run-up in margin debt, to set today's year change against.
PEAKS = (("2000-03", "dot-com top, March 2000"), ("2007-07", "credit top, July 2007"), ("2018-01", "January 2018 top"),
         ("2021-10", "meme-stock top, late 2021"))


# ---------------------------------------------------------------- FINRA xlsx

def xlsx_rows(blob):
    """Sheet 1 of an xlsx as rows of cells, placed by their column letter (shared, inline and plain cells)."""
    z = zipfile.ZipFile(io.BytesIO(blob))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        sx = z.read("xl/sharedStrings.xml").decode("utf-8", "ignore")
        shared = [re.sub(r"<[^>]+>", "", m) for m in re.findall(r"<si>(.*?)</si>", sx, re.S)]
    name = next((n for n in z.namelist() if re.match(r"xl/worksheets/sheet1\.xml$", n)), None)
    if not name:
        return []
    xml = z.read(name).decode("utf-8", "ignore")
    rows = []
    for rxml in re.findall(r"<row[^>]*>(.*?)</row>", xml, re.S):
        row = {}
        for attrs, body in re.findall(r"<c\b([^>]*?)(?:/>|>(.*?)</c>)", rxml, re.S):
            ref = re.search(r'r="([A-Z]+)\d+"', attrs)
            if not ref:
                continue
            typ = re.search(r't="(\w+)"', attrs)
            typ = typ.group(1) if typ else ""
            v = re.search(r"<v>(.*?)</v>", body or "", re.S)
            t = re.search(r"<t[^>]*>(.*?)</t>", body or "", re.S)
            if typ == "s" and v:
                try:
                    val = shared[int(v.group(1))]
                except (ValueError, IndexError):
                    val = v.group(1)
            elif typ == "inlineStr" and t:
                val = t.group(1)
            elif v:
                val = v.group(1)
            else:
                continue
            col = 0
            for ch in ref.group(1):
                col = col * 26 + (ord(ch) - 64)
            row[col - 1] = val.strip()
        if row:
            rows.append([row.get(i, "") for i in range(max(row) + 1)])
    return rows


def month_of(cell):
    c = str(cell).strip()
    m = re.match(r"([A-Za-z]{3,9})[\s\-/,]*'?(\d{2,4})$", c)
    if m and m.group(1)[:3].lower() in MONTHS:
        y = int(m.group(2))
        y += 2000 if y < 50 else 1900 if y < 100 else 0
        return "%04d-%02d" % (y, MONTHS[m.group(1)[:3].lower()])
    m = re.match(r"(\d{4})-(\d{2})", c)
    if m:
        return "%s-%s" % (m.group(1), m.group(2))
    try:
        n = float(c)
        if 30000 < n < 60000:
            return (datetime(1899, 12, 30) + timedelta(days=n)).strftime("%Y-%m")
    except ValueError:
        pass
    return None


def debit_of(row):
    """The debit balance in a row: the first number in FINRA's band of $100 billion to $3 trillion (in $ millions)."""
    for cell in row:
        try:
            v = float(str(cell).replace(",", "").replace("$", "").strip())
        except ValueError:
            continue
        if 100_000 <= v <= 3_000_000:
            return v
    return None


def shift_month(ym, k):
    y, m = int(ym[:4]), int(ym[5:7])
    m += k
    while m <= 0:
        m += 12
        y -= 1
    while m > 12:
        m -= 12
        y += 1
    return "%04d-%02d" % (y, m)


def finra_months(rows, anchor=None):
    """rows -> {YYYY-MM: debit in $ millions}. Dated rows are read as dated. When the sheet's dates cannot be read,
    the run of debit balances (newest first, one a month) is lined up with the months already banked: the newest
    banked months must match the sheet's first values exactly, or nothing is returned."""
    dated, run = {}, []
    for row in rows:
        d = debit_of(row)
        if d is None:
            continue
        ym = next((month_of(c) for c in row[:3] if month_of(c)), None)
        if ym:
            dated[ym] = d
        run.append(d)
    if len(dated) >= 12:
        return dated, "dated"
    anchor = {k: float(v) for k, v in (anchor or {}).items() if re.match(r"\d{4}-\d{2}$", str(k)) and v}
    if not anchor or len(run) < 12:
        return {}, "no dates and no banked months to line up with"
    months = sorted(anchor, reverse=True)
    for start in range(0, min(6, len(run))):
        for top_shift in range(0, 3):
            top = shift_month(months[0], top_shift)
            seq = [shift_month(top, -i) for i in range(len(run) - start)]
            checks = [(seq[i], run[start + i]) for i in range(min(len(seq), 24)) if seq[i] in anchor]
            if len(checks) >= 6 and all(abs(anchor[m] - v) <= 1.0 for m, v in checks):
                return {seq[i]: run[start + i] for i in range(len(seq))}, "lined up with %d banked months" % len(checks)
    return {}, "sheet did not line up with the banked months"


# ---------------------------------------------------------------- margin summary

def rank_pct(values, x):
    vals = [v for v in values if v is not None]
    if not vals or x is None:
        return None
    return round(100.0 * sum(1 for v in vals if v < x) / len(vals), 1)


def margin_summary(hist):
    """{YYYY-MM: $M} -> today's margin debt, its change over a month and a year, how the year change ranks since
    the series starts, whether it is speeding up or slowing, and what it read at past market tops."""
    months = sorted(k for k, v in hist.items() if v)
    if len(months) < 13:
        return None
    v = {m: float(hist[m]) for m in months}
    last = months[-1]

    def yoy(m):
        p = shift_month(m, -12)
        return round((v[m] / v[p] - 1) * 100, 1) if p in v and v[p] else None

    yoys = {m: yoy(m) for m in months}
    series = [[m, round(v[m] / 1000, 1), yoys[m]] for m in months]
    prev = shift_month(last, -1)
    ago3 = shift_month(last, -3)
    y_now, y_3 = yoys.get(last), yoys.get(ago3)
    if y_now is None:
        pace = None
    elif y_3 is None:
        pace = "growing" if y_now > 0 else "shrinking"
    elif y_now >= 0:
        pace = "growing faster" if y_now > y_3 + 2 else "growing slower" if y_now < y_3 - 2 else "growing at a steady pace"
    else:
        pace = "shrinking faster" if y_now < y_3 - 2 else "shrinking slower" if y_now > y_3 + 2 else "shrinking at a steady pace"
    peak_m = max(months, key=lambda m: v[m])
    peaks = []
    for pm, name in PEAKS:
        if pm in v:
            peaks.append({"month": pm, "name": name, "debt_b": round(v[pm] / 1000, 1), "yoy": yoys.get(pm)})
    yr = rank_pct([yoys[m] for m in months if yoys[m] is not None], y_now)
    words = []
    if y_now is not None:
        words.append("Margin debt $%.0f billion (%s), %s%.1f%% on the year: higher than %s%% of year changes since %s." % (
            v[last] / 1000, last, "+" if y_now > 0 else "", y_now, int(round(yr)) if yr is not None else "?", months[0][:4]))
    hot = [p for p in peaks if p["yoy"] is not None and y_now is not None and y_now >= p["yoy"] * 0.8 and y_now > 20]
    if peaks:
        words.append("At past tops it read " + ", ".join("%s%.0f%% on the year (%s)" % ("+" if p["yoy"] > 0 else "", p["yoy"], p["name"]) for p in peaks if p["yoy"] is not None) + ".")
    if hot:
        words.append("Today's year change is close to what it was before %s." % " and ".join(p["name"] for p in hot))
    level = 0
    if y_now is not None and yr is not None:
        level = 3 if yr >= 97 else 2 if yr >= 92 else 1 if yr >= 85 else 0
    return {
        "month": last, "debt_b": round(v[last] / 1000, 1), "mom_pct": round((v[last] / v[prev] - 1) * 100, 1) if prev in v else None,
        "mom_b": round((v[last] - v[prev]) / 1000, 1) if prev in v else None, "yoy_pct": y_now,
        "yoy_b": round((v[last] - v[shift_month(last, -12)]) / 1000, 1) if shift_month(last, -12) in v else None,
        "yoy_rank": yr, "pace": pace, "level": level, "record": {"month": peak_m, "debt_b": round(v[peak_m] / 1000, 1)},
        "off_record_pct": round((v[last] / v[peak_m] - 1) * 100, 1), "since": months[0], "peaks": peaks, "why": words, "series": series,
    }


# ---------------------------------------------------------------- 3x funds

THREE_X = re.compile(r"(\b3x\b|-3x|3x\b|ultrapro|ultra pro|\b300%|triple)", re.I)
BEAR_WORDS = re.compile(r"\b(bear|short|inverse)\b", re.I)


def is_three_x(name):
    return bool(THREE_X.search(str(name or "")))


def three_x_funds(doc):
    """Smart money footprints' fund table -> the 3x bull and 3x inverse funds with assets, money in or out over 1 day,
    1 week, 1 month and 3 months (creations less redemptions), and flows as a share of assets."""
    cols = doc.get("columns") or []
    ix = {c: i for i, c in enumerate(cols)}
    out = []
    for r in doc.get("rows") or []:
        get = (lambda k: r[ix[k]] if k in ix and ix[k] < len(r) else None)
        name = get("n")
        if not get("lev") or not is_three_x(name):
            continue
        bear = bool(get("bear")) or bool(BEAR_WORDS.search(str(name)))
        out.append({"t": get("t"), "name": name, "side": "bear" if bear else "bull", "cls": get("cls"), "focus": get("focus") or get("cat"),
                    "aum": get("aum"), "d1": get("w1"), "w1": get("w5"), "m1": get("w20"), "m3": get("w60"), "m1_pct": get("p20")})
    return out


def flow_sums(funds):
    sums = {}
    for side in ("bull", "bear"):
        fs = [f for f in funds if f["side"] == side]
        s = {"n": len(fs), "aum_b": round(sum(f["aum"] or 0 for f in fs) / 1e9, 2)}
        for k in ("d1", "w1", "m1", "m3"):
            vals = [f[k] for f in fs if isinstance(f.get(k), (int, float))]
            s[k + "_m"] = round(sum(vals) / 1e6, 1) if vals else None
            s[k + "_n"] = len(vals)
        sums[side] = s
    net = {}
    for k in ("d1", "w1", "m1", "m3"):
        b, s = sums["bull"].get(k + "_m"), sums["bear"].get(k + "_m")
        net[k + "_m"] = round(b - s, 1) if b is not None and s is not None else None
    sums["bull_minus_bear"] = net
    return sums


def returns(bars):
    """[[YYYY-MM-DD, close], ...] oldest first -> % change over a day, a week, a month, three months, the year to date, a year."""
    if not bars or len(bars) < 2:
        return {}
    last_d, last = bars[-1]
    t = datetime.strptime(last_d, "%Y-%m-%d")

    def on_or_before(day):
        v = None
        for d, c in bars:
            if d <= day:
                v = c
            else:
                break
        return v

    spans = {"d1": bars[-2][1], "w1": on_or_before((t - timedelta(days=7)).strftime("%Y-%m-%d")),
             "m1": on_or_before((t - timedelta(days=30)).strftime("%Y-%m-%d")), "m3": on_or_before((t - timedelta(days=91)).strftime("%Y-%m-%d")),
             "ytd": on_or_before("%d-12-31" % (t.year - 1)), "y1": on_or_before((t - timedelta(days=365)).strftime("%Y-%m-%d"))}
    return {k: (round((last / b - 1) * 100, 1) if b else None) for k, b in spans.items()}


def basket(perf, funds, side):
    """Assets-weighted return of the side's funds that have prices."""
    fs = [f for f in funds if f["side"] == side and f["t"] in perf and (f["aum"] or 0) > 0]
    out = {}
    for k in ("d1", "w1", "m1", "m3", "ytd", "y1"):
        pairs = [(perf[f["t"]].get(k), f["aum"]) for f in fs if perf[f["t"]].get(k) is not None]
        w = sum(a for _, a in pairs)
        out[k] = round(sum(r * a for r, a in pairs) / w, 1) if w else None
    out["n"] = len(fs)
    return out


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")
