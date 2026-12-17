"""Pure logic of justhodl-crypto-deep-history: every coin's daily price back to its first trading day.

Khalid, 2026-12-17: "Why does eth history only goes back to 2017? It should go farther than that."
The chart's coin tape is the bank (Polygon X:<COIN>USD) plus Yahoo's <COIN>-USD for older years; Yahoo starts every older coin
on 2017-11-09 (bitcoin and litecoin on 2014-09-17), so ether, XRP, BNB, DOGE and 17 more began in November 2017 (ops 10200).
Older days come from three sources, best first on any one day:
  fmp       FMP historical-price-eod/full <COIN>USD (paid key already held): open, high, low, close, volume
  bitfinex  Bitfinex public daily candles: open, high, low, close, volume in coins
  coinmetrics  Coin Metrics community PriceUSD (or ReferenceRateUSD) from the bank justhodl-coinmetrics already keeps: a daily
            close only, with Coin Metrics' reported spot volume in dollars. A close-only day is drawn as a candle from the day
            before's close to its own close, and is marked as such.
A source is used only when it is the same coin as the bank: on the newest 30 days both carry, the median distance between closes is
within 3% (at the day alignment that fits best, a day either way). An older era is joined below a newer one only when, on the newer
era's oldest 30 days, the two agree within 8% (thin early markets differ more between venues). Nothing here fetches.
"""
from datetime import date, datetime, timedelta, timezone

SAME = {"min_days": 5, "window_days": 30, "max_median": 0.03}
CHAIN_MAX = 0.08
OVERLAP_DAYS = 90            # rows kept after the bank's first day, so the reader can check the coin again
PREF = ("fmp", "bitfinex", "coinmetrics")
CODE = {"fmp": "f", "bitfinex": "b", "coinmetrics": "c"}


def iso(d):
    return d.isoformat() if isinstance(d, date) else str(d)[:10]


def to_day(v):
    """'2015-08-07', '2015-08-07 00:00:00', epoch seconds or ms -> 'YYYY-MM-DD' (UTC), else None."""
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        x = float(v)
        if x > 1e12:
            x /= 1000.0
        if x <= 0:
            return None
        return datetime.fromtimestamp(x, tz=timezone.utc).date().isoformat()
    s = str(v).strip()
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        try:
            return date(int(s[:4]), int(s[5:7]), int(s[8:10])).isoformat()
        except ValueError:
            return None
    try:
        return to_day(float(s))
    except ValueError:
        return None


def num(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    if x != x or x in (float("inf"), float("-inf")):
        return None
    return x


def clean_bar(o, h, l, c, v):
    """A bar with a positive close; open/high/low repaired into range when a field is missing; None when unusable."""
    c = num(c)
    if not c or c <= 0:
        return None
    o, h, l = num(o), num(h), num(l)
    o = o if o and o > 0 else c
    h = h if h and h > 0 else max(o, c)
    l = l if l and l > 0 else min(o, c)
    h, l = max(h, o, c), min(l, o, c)
    if l <= 0 or h / l > 50:          # a print 50x off within one day is a bad row, not a market
        return None
    v = num(v)
    return [o, h, l, c, v if v is not None and v >= 0 else None]


def bank_rows(rows):
    """Bank rows [[date, o, h, l, c, v], ...] -> {day: [o, h, l, c, v]}."""
    out = {}
    for r in rows or []:
        if not isinstance(r, (list, tuple)) or len(r) < 5:
            continue
        d = to_day(r[0])
        b = clean_bar(r[1], r[2], r[3], r[4], r[5] if len(r) > 5 else None)
        if d and b:
            out[d] = b
    return out


def fmp_rows(rows):
    """FMP historical-price-eod/full answer -> {day: [o, h, l, c, v]} (volume as FMP gives it)."""
    out = {}
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        d = to_day(r.get("date"))
        b = clean_bar(r.get("open"), r.get("high"), r.get("low"), r.get("close"), r.get("volume"))
        if d and b:
            out[d] = b
    return out


def bitfinex_rows(rows):
    """Bitfinex candles [[MTS, OPEN, CLOSE, HIGH, LOW, VOLUME], ...] -> {day: [o, h, l, c, v]} (volume in coins)."""
    out = {}
    for r in rows or []:
        if not isinstance(r, (list, tuple)) or len(r) < 6:
            continue
        d = to_day(r[0])
        b = clean_bar(r[1], r[3], r[4], r[2], r[5])
        if d and b:
            out[d] = b
    return out


def coinmetrics_rows(m):
    """The Coin Metrics bank's {"m": {metric: [[day, value], ...]}} -> ({day: close}, metric used, {day: reported spot volume $})."""
    m = m or {}
    used, closes = None, {}
    for metric in ("PriceUSD", "ReferenceRateUSD"):
        got = {}
        for o in m.get(metric) or []:
            if isinstance(o, (list, tuple)) and len(o) >= 2:
                d, c = to_day(o[0]), num(o[1])
                if d and c and c > 0:
                    got[d] = c
        if got and (not closes or (min(got), -len(got)) < (min(closes), -len(closes))):
            closes, used = got, metric
    vol = {}
    for o in m.get("volume_reported_spot_usd_1d") or []:
        if isinstance(o, (list, tuple)) and len(o) >= 2:
            d, v = to_day(o[0]), num(o[1])
            if d and v is not None and v >= 0:
                vol[d] = v
    return closes, used, vol


def shift_day(d, k):
    return (date.fromisoformat(d) + timedelta(days=k)).isoformat()


def distance(src, ref, shift=0, newest=True, window=SAME["window_days"]):
    """Median |close/ref - 1| over the newest (or oldest) `window` days both carry, src days moved by `shift`.
    src, ref: {day: close}. -> (days, median or None)."""
    keys = sorted(src, reverse=newest)
    dist = []
    for d in keys:
        t = shift_day(d, shift) if shift else d
        r = ref.get(t)
        if not r:
            continue
        dist.append(abs(src[d] / r - 1.0))
        if len(dist) >= window:
            break
    if not dist:
        return 0, None
    dist.sort()
    return len(dist), dist[len(dist) // 2]


def best_alignment(src, ref, newest=True, shifts=(0, -1, 1)):
    """The day shift (0 first) that brings src closest to ref -> (shift, days, median)."""
    best = None
    for k in shifts:
        n, med = distance(src, ref, k, newest)
        if med is None or n < SAME["min_days"]:
            continue
        if best is None or med < best[2] - 1e-12:
            best = (k, n, med)
    return best or (0, 0, None)


def closes_of(bars):
    return {d: b[3] for d, b in bars.items()}


def move(bars, k):
    return {shift_day(d, k): b for d, b in bars.items()} if k else dict(bars)


def build(sym, bank, sources, today=None):
    """sym: 'ETH'; bank: {day: bar}; sources: {"fmp": {day: bar}, "bitfinex": {day: bar}, "coinmetrics": {day: close}, "cm_vol": {...},
    "cm_metric": 'PriceUSD'}. -> doc for data/crypto-deep/<SYM>.json, or a doc with rows [] and the reasons."""
    doc = {"symbol": sym, "rows": [], "checks": {}, "refused": [], "sources_used": []}
    if len(bank) < SAME["min_days"]:
        doc["note"] = "bank too short to check the coin"
        return doc
    bank_first = min(bank)
    cutoff = shift_day(bank_first, OVERLAP_DAYS)
    ref = closes_of(bank)
    eras = []
    for name in PREF:
        if name == "coinmetrics":
            cl = sources.get("coinmetrics") or {}
            vol = sources.get("cm_vol") or {}
            bars = {}
            for d in sorted(cl):
                bars[d] = [None, None, None, cl[d], vol.get(d)]
        else:
            bars = sources.get(name) or {}
        if len(bars) < SAME["min_days"]:
            continue
        k, n, med = best_alignment(closes_of(bars), ref)
        doc["checks"][name] = {"shift_days": k, "shared_days": n, "median_distance": None if med is None else round(med, 5),
                               "first": min(bars), "last": max(bars), "n": len(bars)}
        if med is None or med > SAME["max_median"]:
            doc["refused"].append({"source": name, "why": "not the same coin as the bank" if med is not None else "no shared days",
                                   "shared_days": n, "median_distance": None if med is None else round(med, 5)})
            continue
        eras.append((name, move(bars, k)))
    if not eras:
        return doc
    # newest-preferred era first; each later (lower preference) era adds only days older than what is held, if it chains on
    held = {}
    src_of = {}
    for name, bars in eras:
        mine = {d: b for d, b in bars.items() if d <= cutoff}
        if not mine:
            continue
        if held:
            first = min(held)
            older = {d: b for d, b in mine.items() if d < first}
            if not older:
                continue
            n, med = distance(closes_of(mine), closes_of(held), 0, newest=False)
            doc["checks"][name]["chain_days"] = n
            doc["checks"][name]["chain_median"] = None if med is None else round(med, 5)
            if med is None or n < SAME["min_days"] or med > CHAIN_MAX:
                doc["refused"].append({"source": name, "why": "older era does not join the newer one", "shared_days": n,
                                       "median_distance": None if med is None else round(med, 5)})
                continue
            for d, b in older.items():
                held[d], src_of[d] = b, name
        else:
            for d, b in mine.items():
                held[d], src_of[d] = b, name
        doc["sources_used"].append(name)
    if not held:
        return doc
    rows = []
    prev = None
    close_only = 0
    for d in sorted(held):
        o, h, l, c, v = held[d]
        if o is None:                       # a close-only day: the candle runs from the day before's close
            o = prev if prev else c
            h, l = max(o, c), min(o, c)
            close_only += 1
        rows.append([d, sig(o), sig(h), sig(l), sig(c), None if v is None else sig(v), CODE[src_of[d]]])
        prev = c
    units = {"f": "as FMP gives it", "b": "coins", "c": "US dollars (Coin Metrics reported spot volume)"}
    doc.update(rows=rows, first=rows[0][0], last=rows[-1][0], n=len(rows), bank_first=bank_first, close_only_days=close_only,
               by_source={n: sum(1 for r in rows if r[6] == CODE[n]) for n in doc["sources_used"]},
               volume_units={CODE[n]: units[CODE[n]] for n in doc["sources_used"]},
               cm_metric=sources.get("cm_metric"))
    return doc


def sig(x):
    return float("%.10g" % x)


def summary_row(doc, name=None):
    return {"s": doc["symbol"], "name": name, "first": doc.get("first"), "bank_first": doc.get("bank_first"), "n": doc.get("n", 0),
            "sources": doc.get("sources_used") or [], "close_only_days": doc.get("close_only_days", 0),
            "refused": [r["source"] for r in doc.get("refused") or []]}
