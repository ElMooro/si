"""Yahoo's daily bars of a currency (EURUSD=X, JPY=X), dated and closed as the day really was.

2026-12-24: Yahoo gives a finished currency day the price it OPENED at as its close (every year since 2011: the candle has no body
while the day's range is half a percent), so a reader of closes was a day late. The day is also stamped at midnight in London,
23:00 UTC the day before in summer, so Monday read as Sunday. The price the next day opens at is the price this day ended at:
0.04% from FMP's own close in the middle case, where Yahoo's figure is 0.29% off. The data proxy does the same for the charts
(cloudflare/workers/justhodl-data-proxy/src/currency-days.js). Pure: no reads, no clock."""

DAY, SUMMER_MIDNIGHT, NEAR, MAX_GAP = 86400, 82800, 30, 4


def is_currency(symbol):
    return str(symbol or "").upper().endswith("=X")


def own_days(symbol, ts, quote):
    """(stamps, closes) of a Yahoo chart answer. ts: its time stamps; quote: its {"open", "high", "low", "close"} lists.
    A symbol that is no currency, or closes that are real, come back as they are; the newest day keeps the live price."""
    closes = list(quote.get("close") or [])
    ts = list(ts or [])
    if not is_currency(symbol) or not ts or len(closes) != len(ts):
        return ts, closes
    o, h, l = (quote.get(k) or [None] * len(ts) for k in ("open", "high", "low"))
    ts = [t + 3600 if t % DAY == SUMMER_MIDNIGHT else t for t in ts]
    good = [i for i in range(len(ts)) if None not in (o[i], h[i], l[i], closes[i])]
    seen, flat = [0], [0]
    for i in good[:-1]:
        ranged = h[i] > l[i]
        seen.append(seen[-1] + ranged)
        flat.append(flat[-1] + (ranged and abs(closes[i] - o[i]) <= .1 * (h[i] - l[i])))
    last = len(good) - 1
    out = list(closes)
    for n in range(last):
        a, b = max(0, n - NEAR), min(last, n + NEAR + 1)
        near = seen[b] - seen[a]
        i, k = good[n], good[n + 1]
        if near >= 5 and flat[b] - flat[a] >= .8 * near and ts[k] - ts[i] <= MAX_GAP * DAY and o[k] > 0:
            out[i] = o[k]
    return ts, out
