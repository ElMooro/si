"""One bar per trading day: what may stand in a bank of DAILY bars, and what a merge may add to it.

2026-12-24: ten chart banks under data/warm/tv-bars/universe/ (S&P 500, SPY, Apple, Nvidia, Berkshire, S&P futures, Tencent, Shanghai,
DAX) held month and quarter bars among the days. On 2026-09-02 their first pull asked Yahoo for range=max, which answers a daily
question with MONTH or QUARTER bars; the daily history pulled minutes later was joined to them by exact time stamp, and a month
bar is stamped at midnight on the 1st while a day is stamped at the open, so both stayed. The same join kept every half-day
reading taken while a market was open (stamped at the moment of the last trade) beside that day's final bar, and a currency's
Monday, stamped at midnight in London, read as Sunday all summer because every reader takes the day from UTC.

The rules here are pure (no reads, no clock):
  * session_day(): the day a bar belongs to, in the market's own time zone;
  * not_daily(): rows that come in weeks, months or quarters are refused as a daily answer;
  * tidy(): one bar a day. Period bars and mid-session readings go only when the days themselves prove what they are; a real
    bar is never dropped or changed, and a day no better bar covers is kept. A stamp moves only when its UTC date is not its
    trading day. Weekend bars stay where the market trades on weekends."""
from bisect import bisect_left
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

NY, LONDON, UTC = "America/New_York", "Europe/London", "UTC"
ZONES = {"FX": LONDON, "FX_IDC": LONDON, "C": LONDON, "OANDA": LONDON, "FOREXCOM": LONDON, "SAXO": LONDON, "PEPPERSTONE": LONDON,
         "CAPITALCOM": LONDON, "FXCM": LONDON, "HKEX": "Asia/Hong_Kong", "HSI": "Asia/Hong_Kong", "SSE": "Asia/Shanghai",
         "SZSE": "Asia/Shanghai", "TSE": "Asia/Tokyo", "KRX": "Asia/Seoul", "TWSE": "Asia/Taipei", "SGX": "Asia/Singapore",
         "ASX": "Australia/Sydney", "NZX": "Pacific/Auckland", "NSE": "Asia/Kolkata", "BSE": "Asia/Kolkata", "LSE": LONDON,
         "FTSE": LONDON, "XETR": "Europe/Berlin", "FWB": "Europe/Berlin", "EURONEXT": "Europe/Paris", "MIL": "Europe/Rome",
         "BME": "Europe/Madrid", "SIX": "Europe/Zurich", "OMXSTO": "Europe/Stockholm", "OMXCOP": "Europe/Copenhagen",
         "OMXHEX": "Europe/Helsinki", "OSL": "Europe/Oslo", "WSE": "Europe/Warsaw", "VIE": "Europe/Vienna", "BIST": "Europe/Istanbul"}
US_VENUES = {"US", "NASDAQ", "NYSE", "AMEX", "ARCA", "NYSEARCA", "BATS", "CBOE", "OTC", "I", "SP", "DJ", "TVC", "CME", "CME_MINI",
             "CBOT", "CBOT_MINI", "COMEX", "COMEX_MINI", "NYMEX", "NYMEX_MINI", "ICE", "ICEUS", "CBOE_FUT"}
COIN_VENUES = {"X", "COINBASE", "BINANCE", "BITSTAMP", "KRAKEN", "CRYPTO", "BITFINEX", "GEMINI", "OKX", "BYBIT", "CRYPTOCAP", "INDEX"}
COARSE_GAP_DAYS = 5          # the middle gap between two daily bars is 1 day; a week is 7, a month about 30


def venue(symbol):
    return str(symbol or "").partition(":")[0].upper() if ":" in str(symbol or "") else ""


def zone_of(symbol):
    """The market's time zone. A venue nobody listed is read in UTC, as every reader does."""
    v = venue(symbol)
    return ZONES.get(v) or (NY if v in US_VENUES else UTC)


def trades_weekends(symbol):
    """Coins do; so may a venue nobody listed (Riyadh, Cairo and Tel Aviv trade on Sundays), so only a listed one is held to weekdays."""
    v = venue(symbol)
    return v in COIN_VENUES or not (v in ZONES or v in US_VENUES)


def session_day(t, zone):
    return datetime.fromtimestamp(int(t), ZoneInfo(zone)).date()


def utc_day(t):
    return datetime.fromtimestamp(int(t), timezone.utc).date()


def not_daily(rows):
    """True when the middle gap between the rows is wider than a trading week: weeks, months or quarters, not days."""
    ts = sorted(int(r[0]) for r in rows or [])
    if len(ts) < 6:
        return False
    gaps = sorted(b - a for a, b in zip(ts, ts[1:]))
    return gaps[len(gaps) // 2] > COARSE_GAP_DAYS * 86400


def _months_on(d, n):
    m = d.month - 1 + n
    return date(d.year + m // 12, m % 12 + 1, 1)


def _near(a, b, tol=0.002):
    return abs(a - b) <= tol * max(abs(a), abs(b), 1e-12)


def covers(row, days):
    """The days prove it: this bar's high and low are the highest high and the lowest low of the days, and it closes where the
    last of them closes (or there are ten days or more, too many to match by chance)."""
    return (len(days) >= 3 and _near(row[2], max(r[2] for r in days)) and _near(row[3], min(r[3] for r in days))
            and (len(days) >= 10 or _near(row[4], days[-1][4])))


def _of_day(rows, clock):
    """The bar that stands for a day: the one stamped at the market's usual clock time, else the newest reading."""
    usual = [r for r in rows if r["clock"] in clock]
    return (usual or rows)[-1]


def tidy(rows, symbol, labels=None):
    """-> (rows, labels, removed). removed: [{"row", "day", "why"}], why = "period" | "midsession" | "closed_market"."""
    coin, tz = trades_weekends(symbol), ZoneInfo(zone_of(symbol))
    labels = list(labels) if labels and len(labels) == len(rows) else [None] * len(rows)
    items = []
    for row, label in zip(rows, labels):
        at = datetime.fromtimestamp(int(row[0]), tz)
        items.append({"row": row, "label": label, "day": at.date(), "clock": (at.hour, at.minute, at.second)})
    items.sort(key=lambda x: x["row"][0])
    count = {}
    for x in items:
        count[x["clock"]] = count.get(x["clock"], 0) + 1
    midnight = (0, 0, 0)
    # The usual clock times: every stamp used for at least 1 row in 200, midnight only where it is the main one.
    main = max(count, key=count.get) if count else None
    usual = {c for c, n in count.items() if n * 200 >= len(items) and (c != midnight or main == midnight)}
    removed, first = [], [x for x in items if x["clock"] == midnight and x["day"].day == 1]
    if first and len(items) >= 30:
        plain = [x for x in items if not (x["clock"] == midnight and x["day"].day == 1)]
        days = [x["day"] for x in plain]
        gone = set()
        for x in first:
            d, proven = x["day"], False
            for n in (1, 3):
                i, j = bisect_left(days, d), bisect_left(days, _months_on(d, n))
                inside = [p["row"] for p in plain[i:j]]
                if n == 3 and midnight == main:       # the other firsts of a midnight market are days of their own
                    inside = sorted(inside + [f["row"] for f in first if d < f["day"] < _months_on(d, 3)], key=lambda r: r[0])
                proven = proven or covers(x["row"], inside)
            # A market that never stamps a day at midnight: midnight on the 1st is a month's or a quarter's stamp.
            stamped = main != midnight and count[midnight] == len(first)
            closed = not coin and d.weekday() > 4
            if stamped or closed or not _day_like(x, plain, days, proven):
                gone.add(id(x))
        for x in items:
            if id(x) in gone:
                removed.append({"row": x["row"], "day": x["day"].isoformat(), "why": "period"})
        items = [x for x in items if id(x) not in gone]
    by_day = {}
    for x in items:
        by_day.setdefault(x["day"], []).append(x)
    out = []
    for d in sorted(by_day):
        group = by_day[d]
        if not coin and d.weekday() > 4 and all(x["clock"] not in usual for x in group):
            removed += [{"row": x["row"], "day": d.isoformat(), "why": "closed_market"} for x in group]
            continue
        best = _of_day(group, usual)
        removed += [{"row": x["row"], "day": d.isoformat(), "why": "midsession"} for x in group if x is not best]
        row = list(best["row"])
        if utc_day(row[0]) != d:
            row[0] = int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())
        out.append((row, best["label"]))
    return [r for r, _ in out], [lab for _, lab in out], removed


def _day_like(x, plain, days, proven):
    """On a market that stamps its days at midnight, a first of the month is a day like the others unless its volume is a month's,
    or the days prove it a period bar and its range is wider than three times its neighbours'."""
    i = bisect_left(days, x["day"])
    near = [p["row"] for p in plain[max(0, i - 10):i + 10]]
    if not near:
        return True
    traded = [r[5] for r in near if len(r) > 5 and r[5]]
    if len(traded) >= 10 and len(x["row"]) > 5 and x["row"][5] and x["row"][5] > 10 * max(traded):
        return False                               # more than ten times the busiest day around it: a month's trading
    spans = sorted((r[2] - r[3]) / r[4] for r in near if r[4])
    return not proven or bool(spans) and (x["row"][2] - x["row"][3]) / x["row"][4] <= 3 * max(spans[len(spans) // 2], 1e-9)


def refuse_coarse(rows, symbol):
    if not_daily(rows):
        raise ValueError("Not daily bars for %s: the provider answered with weeks, months or quarters; existing bank preserved" % symbol)
    return rows


__all__ = ["tidy", "not_daily", "refuse_coarse", "session_day", "utc_day", "zone_of", "trades_weekends", "covers", "venue"]
