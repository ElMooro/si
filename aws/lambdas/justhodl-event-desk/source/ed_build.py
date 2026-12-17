"""Pure logic for justhodl-event-desk (no network, no AWS): deal terms from SEC filing text, spreads, implied odds,
year tables.

Implied completion odds (the market's, an estimate):  p = (price - downside) / (offer value - downside)
  offer value  cash per share + exchange ratio x the acquirer's price (terms read from the deal's own SEC filing)
  downside     the target's unaffected price (the close the filing names as the last before the announcement, or,
               when the filing gives none, the close before the largest one-day move in the 15 sessions before the
               first deal filing) moved by the S&P 500 since that day
"""
from __future__ import annotations

from datetime import date, timedelta
import html as _html
import re

NUM = r"(\d{1,4}(?:,\d{3})*(?:\.\d{1,4})?)"
CASH_PATTERNS = [
    r"right to receive \$" + NUM + r"(?: per share)?(?:,)? in cash",
    r"entitled to receive \$" + NUM + r"(?: per share)?(?:,)? in cash",
    r"(?:for|at a price of|in exchange for|offer price of|price of) \$" + NUM + r" per [Ss]hare,? net to the (?:seller|stockholder|shareholder|holder)s? in cash",
    r"\$" + NUM + r" per [Ss]hare in cash",
    r"(?:receive|of|for) \$" + NUM + r" in cash, without interest",
    r"\$" + NUM + r" in cash per share",
    r"(?:\(i\)|either) \$" + NUM + r" in cash",
]
RATIO_NAME = [
    r"^\s*(?:\([^)]{0,160}\)\s*)?(?:shares?|ordinary shares?|common shares?)?\s*(?:\([^)]{0,160}\)\s*)?of (?:the )?([A-Z][A-Za-z0-9&.' -]{1,50}?) (?:Class [A-C] )?(?:[Cc]ommon [Ss]tock|[Cc]ommon [Ss]hares|[Oo]rdinary [Ss]hares|American [Dd]epositary)",
    r"shares? of (?:the )?([A-Z][A-Za-z0-9&.' -]{1,50}?) (?:Class [A-C] )?(?:[Cc]ommon [Ss]tock|[Cc]ommon [Ss]hares|[Oo]rdinary [Ss]hares|American [Dd]epositary)",
    r"of (?:a|one) share of (?:[Cc]lass [A-C] )?(?:[Cc]ommon [Ss]tock|[Oo]rdinary [Ss]hares?)[^.;]{0,80}? of ([A-Z][A-Za-z0-9&.' -]{1,40}?)\s*(?:\(|,|;|\.)",
]
WORD_N = {"one": 1.0, "two": 2.0, "three": 3.0}
COMBO = (r"\$" + NUM + r"(?: per share)?,? in cash(?:,? without interest)?,?(?: \([^)]{0,80}\))?,? (?:and|plus) (?:\(ii\) )?(one|two|three|\d{0,2}\.\d{1,6}|\d)"
         r"(?: \(\d\))? (?:validly issued,? )?(?:fully[ -]paid[^.;$]{0,60}? )?(?=shares?\b)")
CLOSE_Q = {"first": 3, "1st": 3, "second": 6, "2nd": 6, "third": 9, "3rd": 9, "fourth": 12, "4th": 12}
MONTHS = {m: i + 1 for i, m in enumerate(["january", "february", "march", "april", "may", "june", "july", "august",
                                          "september", "october", "november", "december"])}


def clean(raw):
    """HTML or text bytes/str -> one-line plain text."""
    t = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
    t = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", t)
    t = re.sub(r"(?s)<[^>]+>", " ", t)
    t = _html.unescape(t).replace("\xa0", " ").replace("\u200b", " ")
    t = re.sub(r"\s+", " ", t)
    return re.sub(r"\$\s+(?=\d)", "$", t)


def money(s):
    return float(s.replace(",", ""))


def mode(vals):
    best, n = None, 0
    for v in vals:
        k = vals.count(v)
        if k > n or (k == n and best is not None and v > best):
            best, n = v, k
    return best, n


def parse_terms(text):
    """-> dict(cash, ratio, acquirer_name, kind, election, cvr, snippet) from a deal filing's text (first ~1.5 MB)."""
    t = text[:1500000]
    cash, snip = [], None
    for p in CASH_PATTERNS:
        for m in re.finditer(p, t):
            v = money(m.group(1))
            if 0.01 <= v <= 5000:
                cash.append(v)
                if snip is None:
                    snip = t[max(0, m.start() - 160):m.end() + 160]
    ratios = []
    for m in re.finditer(r"(?<![\d.$])(\d{0,2}\.\d{2,6})(?![\d%])", t):
        r = float(m.group(1))
        if not 0.001 <= r <= 50:
            continue
        ctx = t[max(0, m.start() - 300):m.end() + 300]
        if not re.search(r"[Ee]xchange [Rr]atio|right to receive|will receive|entitled to receive", ctx):
            continue
        w = t[m.end():m.end() + 220]
        if not re.match(r"\s*(?:\([^)]{0,120}\)\s*)?(?:of (?:a|one) share|shares?|ordinary shares?|common shares?)\b", w):
            continue
        name = None
        for p in RATIO_NAME:
            nm = re.search(p, w)
            if nm:
                name = nm.group(1).strip(" ,.")
                break
        if not name or name.lower().startswith(("such", "our", "its", "their", "the company", "company", "par value", "each")):
            continue
        ratios.append((r, name))
        if snip is None:
            snip = t[max(0, m.start() - 160):m.end() + 200]
    combo = []
    for m in re.finditer(COMBO, t):
        cv = money(m.group(1))
        rv = WORD_N.get(m.group(2)) or float(m.group(2))
        w = t[m.end():m.end() + 220]
        nm = None
        for p in RATIO_NAME[1:]:
            x = re.search(p, w)
            if x:
                nm = x.group(1).strip(" ,.")
                break
        if nm and 0.01 <= cv <= 5000 and 0.001 <= rv <= 50 and not nm.lower().startswith(("such", "our", "its", "their", "the company", "company", "each")):
            combo.append((cv, rv, nm, t[max(0, m.start() - 160):m.end() + 200]))
    if combo:
        cv, _ = mode([x[0] for x in combo])
        rv, _ = mode([x[1] for x in combo if x[0] == cv])
        hit = next(x for x in combo if x[0] == cv and x[1] == rv)
        cvr = bool(re.search(r"contingent value right", t[:600000], re.I))
        return {"cash": cv, "ratio": rv, "acquirer_name": hit[2], "kind": "cash and stock", "election": False, "cvr": cvr,
                "snippet": re.sub(r"\s+", " ", hit[3])[:420]}
    c, cn = mode(cash) if cash else (None, 0)
    r, an = None, None
    if ratios:
        r, _ = mode([x[0] for x in ratios])
        names = [x[1] for x in ratios if x[0] == r]
        an = max(set(names), key=names.count)
    election = False
    kind = None
    if c and r:
        rs = ("%g" % r).lstrip("0")
        joint = None
        for m in re.finditer(r"\$" + re.escape("%g" % c if c != int(c) else "%d" % c) + r"(?:\.0+)?\b", t):
            w = t[m.start():m.start() + 260]
            if rs[:4] in w:
                joint = t[max(0, m.start() - 160):m.start()] + w
                break
        if joint and re.search(r"\bor\b|election", joint):
            kind, election = "election", True
        elif joint:
            kind = "cash and stock"
        else:
            kind = "cash" if len(cash) >= len(ratios) else "stock"
    elif c:
        kind = "cash"
    elif r:
        kind = "stock"
    if kind == "cash":
        r, an = None, None
    if kind == "stock":
        c = None
    cvr = bool(re.search(r"contingent value right", t[:600000], re.I))
    return {"cash": c, "ratio": r, "acquirer_name": an, "kind": kind, "election": election, "cvr": cvr,
            "snippet": re.sub(r"\s+", " ", snip)[:420] if snip else None}


def quarter_end(year, month):
    nxt = date(year + (month == 12), (month % 12) + 1, 1)
    return nxt - timedelta(days=1)


def parse_close(text, filed):
    """Expected close from the filing's words -> (iso date, words) or (None, None)."""
    t = text[:1500000]
    m = re.search(r"[Ee]xpire at (?:one minute after )?(?:11:59|12:00|5:00)[^,]{0,40}, (?:New York City|Eastern) [Tt]ime,? on ([A-Z][a-z]+) (\d{1,2}), (20\d\d)", t)
    if m and m.group(1).lower() in MONTHS:
        d = date(int(m.group(3)), MONTHS[m.group(1).lower()], int(m.group(2)))
        return (d + timedelta(days=3)).isoformat(), "tender offer expires %s" % d.isoformat()
    for m in re.finditer(r"(?:expected to (?:close|be completed|be consummated|occur)|expect(?:s)? (?:the (?:merger|transaction|offer) )?to (?:close|complete))[^.]{0,120}", t):
        s = m.group(0)
        q = re.search(r"(first|second|third|fourth|1st|2nd|3rd|4th) (?:calendar |fiscal )?quarter of (?:calendar |fiscal )?(20\d\d)", s)
        if q:
            return quarter_end(int(q.group(2)), CLOSE_Q[q.group(1).lower()]).isoformat(), s[:160]
        h = re.search(r"(first|second) half of (?:calendar |fiscal )?(20\d\d)", s)
        if h:
            return quarter_end(int(h.group(2)), 6 if h.group(1) == "first" else 12).isoformat(), s[:160]
        e = re.search(r"(?:by|before|at) the end of (?:calendar |fiscal )?(20\d\d)", s)
        if e:
            return date(int(e.group(1)), 12, 31).isoformat(), s[:160]
        x = re.search(r"in (early|mid|late)[- ](20\d\d)", s)
        if x:
            return date(int(x.group(2)), {"early": 3, "mid": 6, "late": 11}[x.group(1)], 28 if x.group(1) == "late" else 30).isoformat(), s[:160]
        y = re.search(r"in (?:calendar )?(20\d\d)", s)
        if y and int(y.group(1)) >= filed.year:
            return date(int(y.group(1)), 12, 31).isoformat(), s[:160]
    return None, None


def parse_unaffected(text):
    """The filing's own unaffected date: '<Month D, YYYY>, the last trading day before the public announcement'."""
    t = text[:1500000]
    m = re.search(r"([A-Z][a-z]+) (\d{1,2}), (20\d\d),? (?:which was )?the last (?:full |complete )?trading day (?:prior to|before|preceding) (?:the )?(?:first )?(?:public )?(?:announcement|disclosure)", t)
    if m and m.group(1).lower() in MONTHS:
        try:
            return date(int(m.group(3)), MONTHS[m.group(1).lower()], int(m.group(2))).isoformat()
        except ValueError:
            return None
    return None


def jump_day(rows, first_filing, window=15):
    """rows [[date, close], ...] ascending. The session before the largest absolute one-day move in the `window`
    sessions up to the first deal filing -> (date, close) or (None, None)."""
    idx = [i for i, r in enumerate(rows) if r[0] <= first_filing]
    if len(idx) < 3:
        return None, None
    hi = idx[-1]
    lo = max(1, hi - window)
    best, bi = 0.0, None
    for i in range(lo, hi + 1):
        a, b = rows[i - 1][1], rows[i][1]
        if a and b:
            mv = abs(b / a - 1)
            if mv > best:
                best, bi = mv, i
    if bi is None:
        return None, None
    return rows[bi - 1][0], rows[bi - 1][1]


def close_on(rows, day):
    """Last close on or before `day`."""
    out = None
    for d, p in rows:
        if d <= day:
            out = (d, p)
        else:
            break
    return out


def price_deal(price, cash, ratio, acq_price, unaffected, spx_then, spx_now, close_iso, today_iso, min_days=7):
    """-> dict with offer value, spread, annualised, downside, implied odds. All None-safe."""
    out = {"offer_value": None, "spread_pct": None, "annualized_pct": None, "downside": None, "implied_odds_pct": None,
           "days_to_close": None, "premium_pct": None, "flags": []}
    if not price or price <= 0:
        return out
    if ratio and not acq_price:
        out["flags"].append("acquirer price missing")
        return out
    val = (cash or 0) + (ratio or 0) * (acq_price or 0)
    if val <= 0:
        return out
    out["offer_value"] = round(val, 4)
    sp = val / price - 1
    out["spread_pct"] = round(100 * sp, 2)
    if not 0.8 <= val / price <= 1.6:
        out["suspect"] = True
    td = date.fromisoformat(today_iso)
    days = None
    if close_iso:
        days = (date.fromisoformat(close_iso) - td).days
    if days is None or days < min_days:
        days = max(min_days, days or 0) if days is not None else None
    out["days_to_close"] = days
    if days:
        # simple (not compounded) annual rate; at least 30 days so a deal closing this week does not read as thousands of %
        out["annualized_pct"] = round(100 * sp * 365.0 / max(days, 30), 1)
    if unaffected and unaffected > 0:
        out["premium_pct"] = round(100 * (val / unaffected - 1), 1)
        d = unaffected * (spx_now / spx_then) if spx_then and spx_now else unaffected
        out["downside"] = round(d, 4)
        if val - d > 0.02 * val:
            p = (price - d) / (val - d)
            out["implied_odds_pct"] = round(100 * max(0.0, min(1.0, p)), 1)
            if p > 1:
                out["flags"].append("trading above terms: the market looks for a higher bid")
            if p < 0:
                out["flags"].append("below the downside estimate")
        else:
            out["flags"].append("offer close to the unaffected price: odds not read")
    if sp > 0.15:
        out["flags"].append("wide spread: the market doubts the deal")
    if sp < -0.02:
        out["flags"].append("price above the offer")
    return out


def norm_name(s):
    s = (s or "").lower().replace("&", " and ")
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    s = re.sub(r"\b(inc|incorporated|corp|corporation|co|company|ltd|limited|plc|holdings?|group|sa|nv|ag|se|lp|llc|the|class [a-c])\b", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def match_ticker(name, titles):
    """name -> ticker using {normalized title: ticker}. Exact, then a title that starts with the name's words."""
    n = norm_name(name)
    if not n:
        return None
    if n in titles:
        return titles[n]
    best = None
    for t, tk in titles.items():
        if t.startswith(n + " ") or n.startswith(t + " ") and len(t) >= 5:
            if best is None or len(t) < len(best[0]):
                best = (t, tk)
    return best[1] if best else None


def year_table(monthly, columns, keys, first="1996"):
    """filing-activity monthly rows -> per-year totals for `keys`, with change on a year (the current year compared
    over the same months as the year before)."""
    ix = {k: columns.index(k) for k in keys if k in columns}
    by, months_in = {}, {}
    for row in monthly:
        m = row[0]
        y = m[:4]
        if y < str(int(first) - 1):
            continue
        by.setdefault(y, {k: 0 for k in ix})
        months_in.setdefault(y, set()).add(m[5:7])
        for k, i in ix.items():
            v = row[i]
            if isinstance(v, (int, float)):
                by[y][k] += v
    years = sorted(by)
    out = []
    last = years[-1] if years else None
    for y in years:
        if y < first:
            continue
        r = {"year": y}
        r.update(by[y])
        prev = str(int(y) - 1)
        if prev in by and y != first:      # the year before the first is not comparable (EDGAR filing was phased in to May 1996)
            if y == last and len(months_in[y]) < 12:
                same = months_in[y]
                base = {k: 0 for k in ix}
                for row in monthly:
                    if row[0][:4] == prev and row[0][5:7] in same:
                        for k, i in ix.items():
                            if isinstance(row[i], (int, float)):
                                base[k] += row[i]
                r["partial_months"] = len(same)
            else:
                base = by[prev]
            for k in ix:
                b = base.get(k) or 0
                r[k + "_yoy_pct"] = round(100.0 * (r[k] - b) / b, 1) if b else None
        out.append(r)
    return out


def sp500_changes(rows, first="1996"):
    """FMP historical-sp500-constituent rows -> per-year additions, removals, removals for a takeover; change on a year."""
    by = {}
    for r in rows or []:
        d = str(r.get("date") or "")[:10]
        if len(d) < 10 or d[:4] < first:
            continue
        y = d[:4]
        b = by.setdefault(y, {"year": y, "added": 0, "removed": 0, "removed_takeover": 0})
        if r.get("addedTicker"):
            b["added"] += 1
        if r.get("removedTicker"):
            b["removed"] += 1
            if re.search(r"acquir|merg|takeover|bought|buyout|taken private", str(r.get("reason") or ""), re.I):
                b["removed_takeover"] += 1
    out, prev = [], None
    for y in sorted(by):
        r = dict(by[y])
        if prev:
            r["added_yoy_pct"] = round(100.0 * (r["added"] - prev["added"]) / prev["added"], 1) if prev["added"] else None
            r["takeover_yoy_pct"] = round(100.0 * (r["removed_takeover"] - prev["removed_takeover"]) / prev["removed_takeover"], 1) if prev["removed_takeover"] else None
        out.append(r)
        prev = r
    return out


def addition_effect(stock_rows, spy_rows, eff_date, before=5, after=20):
    """Excess return over SPY of an added stock: `before` sessions before the effective date to the session before it
    (the run-in after the usual announcement), and the effective date to `after` sessions later. None when prices miss."""
    ds = [r[0] for r in stock_rows]
    i = next((k for k, d in enumerate(ds) if d >= eff_date), None)
    if i is None or i - before - 1 < 0 or i + after >= len(ds):
        return None
    spy = dict(spy_rows)

    def ret(rows, a, b):
        return rows[b][1] / rows[a][1] - 1

    def spy_ret(a, b):
        pa, pb = spy.get(ds[a]), spy.get(ds[b])
        return pb / pa - 1 if pa and pb else None
    s1, s2 = spy_ret(i - before - 1, i - 1), spy_ret(i - 1, i + after)
    if s1 is None or s2 is None:
        return None
    return {"run_in_pct": round(100 * (ret(stock_rows, i - before - 1, i - 1) - s1), 2),
            "after_pct": round(100 * (ret(stock_rows, i - 1, i + after) - s2), 2)}


def yearly_returns(rows, first="1996"):
    """[[date, close], ...] -> {year: % change} (first year from its first close)."""
    out, last_close, prev_end = {}, {}, None
    for d, p in rows:
        last_close[d[:4]] = p
    first_close = {}
    for d, p in rows:
        first_close.setdefault(d[:4], p)
    for y in sorted(last_close):
        base = prev_end if prev_end else first_close[y]
        if y >= first:
            out[y] = round(100 * (last_close[y] / base - 1), 2)
        prev_end = last_close[y]
    return out


def accession_of(path):
    m = re.search(r"edgar/data/(\d+)/(\d{10}-\d{2}-\d{6})", path or "")
    return (m.group(1), m.group(2)) if m else (None, None)


def pick_main_doc(items, form):
    """index.json directory items -> the main document's name for `form`."""
    names = [i.get("name") or "" for i in items]
    htm = [n for n in names if re.search(r"\.html?$", n, re.I) and not re.match(r"R\d+\.htm", n) and "index" not in n.lower()]
    tok = {"SC TO-T": ["sctot", "sc_tot", "sc-to-t", "dex99a1a", "ex99a1a", "dex99a1i", "ex-99a1a"], "SC 14D9": ["sc14d9", "14d9"],
           "DEFM14A": ["defm14a"], "PREM14A": ["prem14a"], "DEFM14C": ["defm14c"], "PREM14C": ["prem14c"], "S-4": ["s4", "s-4"],
           "SC 13E3": ["13e3", "sc13e3"], "F-4": ["f4", "f-4"]}.get(form.replace("/A", ""), [])
    for t in tok:
        for n in htm:
            if t in n.lower().replace("_", "").replace("-", "") or t in n.lower():
                return n
    ex = [n for n in htm if not re.search(r"ex\d|ex-|exhibit", n, re.I)]
    return (ex or htm or [None])[0]


def subject_ciks(hdr):
    """CIKs of the SUBJECT-COMPANY blocks of an EDGAR .hdr.sgml (or the text header's SUBJECT COMPANY: blocks)."""
    t = hdr.decode("latin-1", "replace") if isinstance(hdr, (bytes, bytearray)) else str(hdr or "")
    out = set()
    for m in re.finditer(r"<SUBJECT-COMPANY>|SUBJECT COMPANY:", t):
        rest = t[m.end():]
        stop = re.search(r"<FILED-BY>|FILED BY:|<SUBJECT-COMPANY>|SUBJECT COMPANY:", rest)
        seg = rest[:stop.start()] if stop else rest[:3000]
        for c in re.findall(r"(?:<CIK>|CENTRAL INDEX KEY:)\s*0*(\d+)", seg):
            out.add(c)
    return out
