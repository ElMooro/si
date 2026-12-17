"""Pure builder for justhodl-crypto-etf-flows 2.0 (no network, no AWS).

Reads Farside Investors' all-data tables of US spot bitcoin and ether fund flows (US$ millions a day per fund,
negatives in brackets) and turns them into the engine's document: daily, 5-day, 30-day, year-to-date and
since-launch net flows, a per-fund board (biggest funds first), the 30-day flow against a year earlier, the run of
inflow or outflow days, and the old point-in-time test of whether heavy inflow weeks led the coin's price.

A second, independent read (shares outstanding x price from FMP's daily market value history) is kept as a check and a
fallback when Farside cannot be read; it is labelled as an estimate wherever it is used.
"""
import html as _html
import re
from datetime import date, datetime

SKIP_ROWS = ("total", "average", "maximum", "minimum", "seed", "fee", "fees")
TICK = re.compile(r"^[A-Z]{2,5}$")
_TR = re.compile(r"<tr\b[^>]*>(.*?)</tr>", re.S | re.I)
_TD = re.compile(r"<t[dh]\b[^>]*>(.*?)</t[dh]>", re.S | re.I)
_TAG = re.compile(r"<[^>]+>")
_TABLE = re.compile(r"<table\b[^>]*>(.*?)</table>", re.S | re.I)


def _text(cell):
    t = _html.unescape(_TAG.sub(" ", cell))
    return re.sub(r"\s+", " ", t).strip()


def parse_day(s):
    s = (s or "").strip()
    for fmt in ("%d %b %Y", "%d %B %Y", "%Y-%m-%d", "%b %d, %Y"):
        try:
            return datetime.strptime(s, fmt).date().isoformat()
        except ValueError:
            pass
    return None


def parse_musd(s):
    """'111.7' -> 111.7, '(95.1)' -> -95.1, '-' / '' -> None. Value in US$ millions."""
    s = (s or "").replace(",", "").replace("$", "").strip()
    if s in ("", "-", "–", "—", "n/a", "N/A"):
        return None
    neg = s.startswith("(") and s.endswith(")")
    s = s.strip("()").strip()
    if s.startswith("-"):
        neg, s = True, s[1:]
    try:
        v = float(s)
    except ValueError:
        return None
    return -v if neg else v


def parse_farside(page):
    """{'funds': [...], 'rows': [{'date', 'f': {fund: musd or None}, 'total': musd or None}], 'checked', 'mismatch'}
    from the table on the page with the most dated rows."""
    best = None
    for tbl in _TABLE.findall(page or ""):
        rows = [[_text(c) for c in _TD.findall(tr)] for tr in _TR.findall(tbl)]
        head = None
        for cells in rows:
            ticks = [i for i, c in enumerate(cells) if TICK.match(c)]
            if len(ticks) >= 3 and any(c.lower() == "total" for c in cells):
                head = cells
                break
        if not head:
            continue
        cols = {i: c for i, c in enumerate(head) if TICK.match(c) or c.lower() == "total"}
        out = []
        for cells in rows:
            if not cells:
                continue
            d = parse_day(cells[0])
            if not d:
                continue
            f, tot = {}, None
            for i, name in cols.items():
                if i >= len(cells):
                    continue
                v = parse_musd(cells[i])
                if name.lower() == "total":
                    tot = v
                else:
                    f[name] = v
            out.append({"date": d, "f": f, "total": tot})
        if out and (best is None or len(out) > len(best["rows"])):
            funds = [c for c in head if TICK.match(c)]
            best = {"funds": funds, "rows": out}
    if not best:
        return {"funds": [], "rows": [], "checked": 0, "mismatch": 0}
    by = {}
    for r in best["rows"]:  # a day listed twice keeps its fuller row
        old = by.get(r["date"])
        if old is None or sum(v is not None for v in r["f"].values()) >= sum(v is not None for v in old["f"].values()):
            by[r["date"]] = r
    rows = [by[d] for d in sorted(by)]
    checked = mismatch = 0
    for r in rows:
        vals = [v for v in r["f"].values() if v is not None]
        if r["total"] is not None and vals:
            checked += 1
            if abs(sum(vals) - r["total"]) > max(1.0, 0.02 * abs(r["total"])):
                mismatch += 1
    best["rows"] = rows
    best["checked"], best["mismatch"] = checked, mismatch
    return best


def day_total(r):
    """US$ for one day: the fund sum (Farside's own total when no fund is filled)."""
    vals = [v for v in r["f"].values() if v is not None]
    if vals:
        return sum(vals) * 1e6
    return r["total"] * 1e6 if r.get("total") is not None else None


def complete_rows(rows, funds_major):
    """Drop trailing days where a major fund is still blank (Farside fills a day in through the evening)."""
    rows = list(rows)
    partial = []
    while rows and any(rows[-1]["f"].get(m) is None for m in funds_major if m in rows[-1]["f"]):
        partial.append(rows.pop()["date"])
    return rows, partial


def fmp_flows(mcap, px):
    """{date: US$} creations less redemptions estimated from FMP market value and close: change in shares x close."""
    days = sorted(d for d in mcap if d in px and px[d] and mcap[d])
    out = {}
    prev = None
    for d in days:
        sh = mcap[d] / px[d]
        if prev is not None:
            out[d] = (sh - prev) * px[d]
        prev = sh
    return out


def _pctile(v, arr):
    return round(100 * sum(1 for x in arr if x <= v) / len(arr)) if arr else None


def _sum_since(dates, vals, first):
    return sum(v for d, v in zip(dates, vals) if d >= first)


def _corr(a, b):
    n = len(a)
    if n < 10:
        return None
    ma, mb = sum(a) / n, sum(b) / n
    va = sum((x - ma) ** 2 for x in a)
    vb = sum((y - mb) ** 2 for y in b)
    if not va or not vb:
        return None
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (va * vb) ** 0.5


def compare(farside_daily, fmp_daily):
    common = sorted(set(farside_daily) & set(fmp_daily))[-250:]
    a = [farside_daily[d] for d in common]
    b = [fmp_daily[d] for d in common]
    c = _corr(a, b)
    sa, sb = sum(a), sum(b)
    return {"days": len(common), "corr": round(c, 3) if c is not None else None,
            "farside_sum_usd": round(sa), "fmp_sum_usd": round(sb)}


def build_leg(table, price, label, majors, today_iso, names=None, source="farside"):
    """The engine's per-coin block. table = parse_farside() output (or the FMP fallback in the same shape)."""
    rows, partial = complete_rows(table["rows"], majors)
    daily = [(r["date"], day_total(r)) for r in rows]
    daily = [(d, v) for d, v in daily if v is not None]
    if not daily:
        return {"_err": "no flow data"}
    dates = [d for d, _ in daily]
    vals = [v for _, v in daily]
    today = vals[-1]
    cum5, cum30 = sum(vals[-5:]), sum(vals[-30:])
    roll = [sum(vals[max(0, i - 29):i + 1]) for i in range(len(vals))]
    pct = _pctile(cum30, roll)
    regime = ("STRONG INFLOW" if pct is not None and pct >= 80 and cum30 > 0 else "INFLOW" if cum30 > 0
              else "STRONG OUTFLOW" if pct is not None and pct <= 20 else "OUTFLOW" if cum30 < 0 else "FLAT")
    year = today_iso[:4]
    ytd = _sum_since(dates, vals, year + "-01-01")
    since = sum(vals)
    # same 30 trading days a year earlier
    last = date.fromisoformat(dates[-1])
    yago = date(last.year - 1, last.month, min(last.day, 28)).isoformat()
    idx = max([i for i, d in enumerate(dates) if d <= yago], default=None)
    yoy = None
    if idx is not None and idx >= 29:
        prev30 = sum(vals[idx - 29:idx + 1])
        yoy = {"cum_30d_usd": round(cum30), "cum_30d_year_ago_usd": round(prev30), "change_usd": round(cum30 - prev30),
               "year_ago_date": dates[idx]}
    # run of same-sign days
    sign = 1 if today > 0 else -1 if today < 0 else 0
    streak = 0
    for v in reversed(vals):
        if sign and (v > 0) == (sign > 0) and v != 0:
            streak += 1
        else:
            break
    # per fund
    funds = []
    first_seen = {}
    for r in rows:
        for k, v in r["f"].items():
            if v is not None and v != 0 and k not in first_seen:
                first_seen[k] = r["date"]
    last_date = dates[-1]
    win = {"1d": dates[-1:], "1w": dates[-5:], "1m": dates[-21:], "3m": dates[-63:]}
    winset = {k: set(v) for k, v in win.items()}
    for k in table["funds"]:
        series = [(r["date"], r["f"].get(k)) for r in rows]
        series = [(d, v * 1e6) for d, v in series if v is not None]
        if not series:
            continue
        row = {"etf": k, "name": (names or {}).get(k)}
        for w, s in winset.items():
            row["flow_%s_usd" % w] = round(sum(v for d, v in series if d in s))
        row["flow_ytd_usd"] = round(sum(v for d, v in series if d >= year + "-01-01"))
        row["since_launch_usd"] = round(sum(v for _, v in series))
        row["first_flow_date"] = first_seen.get(k)
        funds.append(row)
    funds.sort(key=lambda x: -abs(x["since_launch_usd"]))
    per_latest = {x["etf"]: x["flow_1d_usd"] for x in funds}
    top_in = sorted(per_latest.items(), key=lambda x: -x[1])[:3]
    top_out = sorted(per_latest.items(), key=lambda x: x[1])[:3]
    # event study: 5-day flow percentile within the last 120 trading days vs the coin's forward return
    es = {}
    pdates = sorted(price)
    ppos = {d: i for i, d in enumerate(pdates)}

    def fwd(d, h):
        i = ppos.get(d)
        if i is None or i + h >= len(pdates) or not price.get(d):
            return None
        return (price[pdates[i + h]] / price[d] - 1) * 100

    c5 = [sum(vals[max(0, i - 4):i + 1]) for i in range(len(vals))]
    for h in (10, 20):
        hi, lo = [], []
        for i, d in enumerate(dates):
            p = _pctile(c5[i], c5[max(0, i - 119):i + 1])
            f = fwd(d, h)
            if f is None or p is None or i < 20:
                continue
            (hi if p >= 75 else lo if p <= 25 else []).append(f)
        hm = sum(hi) / len(hi) if hi else None
        lm = sum(lo) / len(lo) if lo else None
        es["fwd%dd" % h] = {"inflow_mean": round(hm, 1) if hm is not None else None,
                            "outflow_mean": round(lm, 1) if lm is not None else None,
                            "edge_pp": round(hm - lm, 1) if (hm is not None and lm is not None) else None,
                            "n_in": len(hi), "n_out": len(lo)}
    e20 = (es.get("fwd20d") or {}).get("edge_pp")
    es["hypothesis"] = "heavy ETF inflow weeks > heavy outflow weeks on forward %s price" % label
    es["verdict"] = ("INSUFFICIENT" if e20 is None else "CONFIRMED_STRONG" if e20 >= 8
                     else "CONFIRMED" if e20 >= 3 else "INVERTED" if e20 <= -3 else "INCONCLUSIVE")
    hist = []
    run = 0.0
    for i, (d, v) in enumerate(daily):
        run += v
        hist.append({"date": d, "flow_usd": round(v), "cum_30d_usd": round(roll[i]), "cum_usd": round(run),
                     "px": price.get(d)})
    return {"flow_today_usd": round(today), "cum_5d_usd": round(cum5), "cum_30d_usd": round(cum30),
            "cum_30d_pctile": pct, "regime": regime, "n_etfs": len(funds),
            "cum_ytd_usd": round(ytd), "cum_since_launch_usd": round(since), "first_date": dates[0],
            "yoy": yoy, "streak": {"days": streak, "direction": "inflow" if sign > 0 else "outflow" if sign < 0 else "flat"},
            "funds": funds,
            "top_inflow": [{"etf": t, "flow_usd": v} for t, v in top_in],
            "top_outflow": [{"etf": t, "flow_usd": v} for t, v in top_out],
            "last_date": last_date, "partial_days_left_out": partial, "source": source,
            "event_study": es, "_history": hist}
