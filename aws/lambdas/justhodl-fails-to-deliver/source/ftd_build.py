"""ftd_build - pure arithmetic of the fails-to-deliver desk. No clock, no network, no storage.

The SEC publishes, twice a month and about two weeks late, the balance of shares that failed to be delivered at the
clearing house for every security and settlement date ("Fails-to-Deliver Data": settlement date, CUSIP, symbol,
quantity, description, the previous day's closing price). justhodl-squeeze-fuel keeps those files whole, one record
per reported CUSIP with every dated observation. This module turns the kept records into what a desk shows:

  * one series per SYMBOL (a symbol reported under several records on one date is summed, and says so),
  * the market's totals by settlement date, in shares and in dollars at the SEC's own previous-day price,
  * one row per symbol on the latest date: its balance, the change from the date before, how many settlement days
    in a row it has stood on the list, its largest balance in the window, and - where the warehouse knows the
    company's share count and trading volume - the balance against shares outstanding and against a day's volume,
  * the boards built from those rows.

What a balance is not (the SEC's own description, repeated on the page): it is the net balance outstanding on that
date, not that day's new fails; it does not say why delivery failed, and it is not a count of short sales.
Nothing is imputed: a date with no row for a security is "not reported", never a zero that was measured.
"""
from datetime import date
import math

VERSION = "1.4.0"
FIELDS = ("settlement_date", "reported_symbol", "reported_description", "fail_balance_shares", "reported_previous_day_price")
BOARD = 60                      # rows a board carries; the whole table is its own document
THRESHOLD_SHARES = 10000        # Regulation SHO's threshold test: 10,000 shares or more ...
THRESHOLD_SHARE = 0.005         # ... and at least 0.5% of the shares outstanding ...
THRESHOLD_DAYS = 5              # ... for five consecutive settlement days
STANDING_DAYS = 13              # the close-out horizon the rule gives a threshold security
CLEARED_LOOKBACK = 10           # a symbol that left the list within this many dates is still shown, as cleared
BUCKETS = 256

CLASS = {"CS": "Stock", "OS": "Stock", "ADRC": "ADR", "ADRP": "ADR", "ADRR": "ADR", "ETF": "Fund", "ETN": "Fund", "ETV": "Fund", "ETS": "Fund", "FUND": "Fund",
         "PFD": "Preferred"}                # warrants, rights, units and structured products are "Other"
NOT_LISTED = "Not on the exchange list"
CLASSES = ("Fund", "Stock", "ADR", "Preferred", "Other", NOT_LISTED)        # every class a document can carry; the page draws these
FIT_SHARE = 0.5                 # a balance above half the share count on its date: the count is set aside, no figure is made
NEAR_DAYS = 3                   # a split the second bank dates within this many days of one the first has is the same split
PRICE_FAR = 10.0                # a price over ten times, or under a tenth of, the prices reported on BOTH sides of it ...
PRICE_NEAR_DATES = 10           # ... each within this many settlement dates, is a misprint: no dollar figure is made from it
OFF_SCALE = 4.0                 # a date over this many times the value 96% of dates stand at or under is off the chart's scale
OFF_SCALE_SHARE = 0.04
OFF_SCALE_MOST = 3              # more dates than this over the bound: the series is simply uneven, nothing is off the scale
BORROW_DEAR = 10.0             # percent a year: a failing balance whose borrow costs this much or more is on the dear-to-borrow board
BORROW_VERY_DEAR = 50.0
BORROW_BOARD = 400             # that board carries its whole list up to this many rows (the borrow table itself is not published)


def number(text):
    """A reported figure as a number, or None. The files write figures as text; a blank or a dot is no figure."""
    if isinstance(text, bool) or text is None:
        return None
    if isinstance(text, (int, float)):
        return float(text) if text == text and abs(text) != float("inf") else None
    try:
        value = float(str(text).replace(",", "").strip())
    except ValueError:
        return None
    return value if value == value and abs(value) != float("inf") else None


def bucket_of(symbol):
    """The history file a symbol's series is kept in: the low byte, in two hex digits, of the 32-bit FNV-1a hash of
    the symbol's UTF-8 bytes. A page works it out in one line with no library (jh-fails-to-deliver.js bucketOf)."""
    h = 0x811C9DC5
    for byte in str(symbol).encode("utf-8"):
        h = ((h ^ byte) * 0x01000193) & 0xFFFFFFFF
    return "%02x" % (h & 0xFF)


def class_of(kind):
    return CLASS.get(str(kind or "").upper(), NOT_LISTED if not kind else "Other")


class Fold:
    """Folds record files, one at a time, into one series per symbol. Memory is the series, never the files."""

    def __init__(self, point_fields, dates):
        missing = [f for f in FIELDS if f not in point_fields]
        if missing:
            raise ValueError("point fields missing: %s" % missing)
        self.ix = [point_fields.index(f) for f in FIELDS]
        self.width = max(self.ix) + 1
        self.dates = list(dates)
        self.pos = {d: i for i, d in enumerate(self.dates)}
        self.series = {}            # symbol -> {date index: [shares, price, usd, records]}
        self.names = {}             # symbol -> the description of its newest observation
        self.records = self.observations = self.no_symbol = self.bad = self.off_calendar = 0
        self.prices_set_aside = []  # (symbol, date index, the price as reported)

    def add(self, record):
        self.records += 1
        id_, is_, in_, ish, ipx = self.ix
        for p in record.get("observations") or ():
            if not isinstance(p, list) or len(p) < self.width:
                self.bad += 1
                continue
            self.observations += 1
            at = self.pos.get(p[id_])
            shares = number(p[ish])
            if at is None:
                self.off_calendar += 1
                continue
            if shares is None or shares < 0:
                self.bad += 1
                continue
            symbol = p[is_].strip().upper() if isinstance(p[is_], str) else ""
            if not symbol:
                self.no_symbol += 1
                continue
            price = number(p[ipx])
            if price is not None and price < 0:
                price = None
            part = shares * price if price is not None else (0.0 if not shares else None)      # no price: no dollar figure
            cell = self.series.setdefault(symbol, {}).get(at)
            if cell is None:
                self.series[symbol][at] = [shares, price, part, 1]
            else:                                        # the same symbol under another record on the same date
                if price is not None and (cell[1] is None or shares > cell[0]):
                    cell[1] = price                       # the price of the larger balance labels the day
                cell[2] = None if cell[2] is None or part is None else cell[2] + part
                cell[0] += shares
                cell[3] += 1
            newest = self.names.get(symbol)
            if newest is None or at >= newest[0]:
                self.names[symbol] = (at, p[in_].strip() if isinstance(p[in_], str) else "")

    def name(self, symbol):
        return (self.names.get(symbol) or (0, ""))[1]


def far_prices(cells):
    """Date indexes of one symbol whose reported price cannot be read with the prices around it.

    Read on the kept records (ops 7228): on 2026-06-30 the SEC's file prices IBDR at 24,235.00 between 24.22 and
    24.23 - a thousand times its neighbours, $147M of fails that are $147K. A price over PRICE_FAR times, or under
    1/PRICE_FAR of, BOTH neighbouring reported prices, each within PRICE_NEAR_DATES settlement dates, is that kind of
    misprint. A split moves the price once and it stays moved; a misprint comes back."""
    idx = sorted(at for at, c in cells.items() if c[1] is not None and c[1] > 0)
    out = []
    for k in range(1, len(idx) - 1):
        a, at, b = idx[k - 1], idx[k], idx[k + 1]
        if at - a > PRICE_NEAR_DATES or b - at > PRICE_NEAR_DATES:
            continue
        p, lo, hi = cells[at][1], min(cells[a][1], cells[b][1]), max(cells[a][1], cells[b][1])
        if p > PRICE_FAR * hi or p < lo / PRICE_FAR:
            out.append(at)
    return out


def set_aside_prices(fold):
    """Withhold every misprinted price (far_prices) from the fold: the balance stays, its price and dollars become
    "none". -> [(symbol, date index, the price as reported)], kept on the fold for the desk to list."""
    found = [(symbol, at, cells[at][1]) for symbol, cells in fold.series.items() for at in far_prices(cells)]
    for symbol, at, _p in found:
        cell = fold.series[symbol][at]
        cell[1] = None
        cell[2] = None if cell[0] else 0.0
    fold.prices_set_aside = sorted(found, key=lambda x: (x[1], x[0]))
    return fold.prices_set_aside


def off_scale(values):
    """Date indexes that stand off the scale of the rest (the page mirrors this rule to draw them as broken bars).

    On 2026-06-29 the SEC's file carries one-day balances of 249 million GOOG, 320 million XOM, 178 million PG ...:
    $435bn against a usual $4bn. That is what was published, so it is shown - but on a chart scaled to it every other
    date is a line on the floor."""
    n = len(values)
    if n < 10:
        return []
    ref = sorted(values, reverse=True)[max(1, int(math.ceil(OFF_SCALE_SHARE * n)))]
    if not ref > 0:
        return []
    out = [i for i, v in enumerate(values) if v > OFF_SCALE * ref]
    return out if len(out) <= OFF_SCALE_MOST else []


def largest_on(series, at, measure, n=6):
    """The symbols that make a date: [[symbol, value]] by dollars ("usd") or shares, largest first."""
    k = 2 if measure == "usd" else 0
    found = [(cells[at][k], symbol) for symbol, cells in series.items() if at in cells and cells[at][k]]
    found.sort(key=lambda x: (-x[0], x[1]))
    return [[symbol, round(v, 2) if k == 2 else int(v)] for v, symbol in found[:n]]


def totals(series, n_dates, classes=None):
    """Per settlement date: securities reported, shares, dollars at the SEC's previous-day price, rows with no
    price; and the same dollars by class when classes are known."""
    out = {"securities": [0] * n_dates, "shares": [0.0] * n_dates, "usd": [0.0] * n_dates, "no_price": [0] * n_dates, "by_class": {}}
    for symbol, cells in series.items():
        kind = (classes or {}).get(symbol)
        for at, (shares, price, usd, _n) in cells.items():
            if not shares:
                continue
            out["securities"][at] += 1
            out["shares"][at] += shares
            if usd is None:
                out["no_price"][at] += 1
            else:
                out["usd"][at] += usd
                if classes is not None:
                    row = out["by_class"].setdefault(kind or NOT_LISTED, [0.0] * n_dates)
                    row[at] += usd
    out["shares"] = [int(round(v)) for v in out["shares"]]
    out["usd"] = [round(v, 2) for v in out["usd"]]
    out["by_class"] = {k: [round(v, 2) for v in vs] for k, vs in sorted(out["by_class"].items())}
    out["off_scale"] = {m: [{"at": i, "value": out[m][i], "largest": largest_on(series, i, m)} for i in off_scale(out[m])] for m in ("usd", "shares")}
    return out


def run_length(cells, last, test=lambda cell, at: cell[0] > 0):
    """Settlement dates in a row, ending on `last`, on which the symbol passes `test(cell, date index)`."""
    n = 0
    at = last
    while at >= 0 and at in cells and test(cells[at], at):
        n += 1
        at -= 1
    return n


def rows_of(doc):
    if isinstance(doc, list):
        return [x for x in doc if isinstance(x, dict)]
    if isinstance(doc, dict):
        for name in ("results", "data", "rows"):
            if isinstance(doc.get(name), list):
                return [x for x in doc[name] if isinstance(x, dict)]
    return []


def months(first, last):
    """["YYYY-MM", ...] from the month of `first` to the month of `last` (ISO days)."""
    y, m = int(first[:4]), int(first[5:7])
    out = []
    while (y, m) <= (int(last[:4]), int(last[5:7])):
        out.append("%04d-%02d" % (y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def _apart(a, b):
    return abs((date.fromisoformat(a) - date.fromisoformat(b)).days)


def splits_of(first_months, second_months):
    """{symbol: [(day, from, to)] oldest first} from the banks' monthly split files - read as the reference shelf
    reads them: the Polygon bank's rows (execution_date, split_from, split_to), then the FMP bank's (date,
    denominator, numerator; a share class written with a dash) where the first has no split within NEAR_DAYS."""
    out = {}
    for rows in first_months:
        for r in rows:
            day, a, b = str(r.get("execution_date") or "")[:10], number(r.get("split_from")), number(r.get("split_to"))
            if isinstance(r.get("ticker"), str) and len(day) == 10 and a and b and a > 0 and b > 0:
                out.setdefault(r["ticker"], set()).add((day, a, b))
    for rows in second_months:
        for r in rows:
            t, day = str(r.get("symbol") or "").strip().upper().replace("-", "."), str(r.get("date") or "")[:10]
            a, b = number(r.get("denominator")), number(r.get("numerator"))
            if not t or len(day) != 10 or not a or not b or a <= 0 or b <= 0:
                continue
            try:
                held = out.setdefault(t, set())
                if not any(_apart(x[0], day) <= NEAR_DAYS for x in held):
                    held.add((day, a, b))
            except ValueError:
                continue
    return {t: sorted(v) for t, v in out.items() if v}


def counts_on(count, dates, splits, through):
    """The share count on each settlement date.

    The shelf brings a count to `through`: every split executed by that day is in it. A fail balance is in the shares
    of ITS OWN date. Measured on the kept records (ops 7227): the nine largest "shares of shares outstanding" were all
    reverse splits executed after the settlement date - LICN, 100 for 1 a week later, read 2,011% - so the count is
    taken back before every split executed after a date: count on the date = count x from / to of each such split.
    -> the count itself when no split falls after the first date, else a list by date index."""
    late = [x for x in splits or () if dates and dates[0] < x[0] <= through]
    if not late:
        return count
    out = []
    for day in dates:
        c = float(count)
        for when, a, b in late:
            if day < when:
                c = c * a / b
        out.append(c)
    return out


def row(symbol, cells, n_dates, name="", kind=None, shares_out=None, adv=None):
    """One symbol on the latest settlement date (index n_dates - 1). None when it has not been on the list within
    CLEARED_LOOKBACK dates. `shares_out` is the share count, or the count on each date (counts_on)."""
    last = n_dates - 1
    seen = [at for at, c in cells.items() if c[0] > 0]
    if not seen or max(seen) < last - CLEARED_LOOKBACK:
        return None
    now = cells.get(last) or [0.0, None, 0.0, 0]             # not reported on the date: nothing outstanding was published
    before = cells.get(last - 1) or [0.0, None, 0.0, 0]
    newest = max(seen)
    peak_at = max(seen, key=lambda at: (cells[at][0], at))
    window = [cells[at][0] if at in cells else 0.0 for at in range(max(0, last - 19), last + 1)]
    out = {"s": symbol, "n": name[:60], "k": kind or NOT_LISTED,
           "sh": int(now[0]), "px": now[1], "usd": None if now[2] is None else round(now[2], 2),
           "psh": int(before[0]), "chg": int(now[0] - before[0]),
           "chg_usd": None if now[2] is None or before[2] is None else round(now[2] - before[2], 2),
           "run": run_length(cells, last), "days": len(seen), "last": newest,
           "mx": int(cells[peak_at][0]), "mxd": peak_at, "a20": int(round(sum(window) / len(window))),
           "recs": now[3] or cells[newest][3]}
    by_date = isinstance(shares_out, list)

    def count(at):
        return (shares_out[at] if 0 <= at < len(shares_out) else 0) if by_date else shares_out
    if shares_out and count(last) > 0:
        so = count(last)
        if now[0] > FIT_SHARE * so or (last >= 1 and count(last - 1) > 0 and before[0] > FIT_SHARE * count(last - 1)):
            out["so_unfit"] = True                         # counted on the desk; no figure is made from a count the balance exceeds by half
        else:
            out["so"] = int(round(so))
            out["pso"] = round(100.0 * now[0] / so, 4)
            out["thr"] = run_length(cells, last, lambda c, at: count(at) > 0 and c[0] >= THRESHOLD_SHARES and c[0] >= THRESHOLD_SHARE * count(at))
    if adv and adv > 0:
        out["adv"] = int(adv)
        out["dov"] = round(now[0] / adv, 3)
    return out


def boards(rows):
    """The desk's lists, each sorted, each at most BOARD rows; the whole table is published beside them."""
    on = [r for r in rows if r["sh"] > 0]
    priced = [r for r in on if r["usd"] is not None]

    def top(items, key, n=BOARD):
        return sorted(items, key=key)[:n]
    return {
        "largest_usd": top(priced, lambda r: (-r["usd"], r["s"])),
        "largest_stocks_usd": top([r for r in priced if r["k"] in ("Stock", "ADR")], lambda r: (-r["usd"], r["s"])),
        "largest_funds_usd": top([r for r in priced if r["k"] == "Fund"], lambda r: (-r["usd"], r["s"])),
        "largest_of_shares_out": top([r for r in on if r.get("pso") is not None and r["sh"] >= THRESHOLD_SHARES], lambda r: (-r["pso"], r["s"])),
        "largest_days_of_volume": top([r for r in on if r.get("dov") is not None and r["sh"] >= THRESHOLD_SHARES], lambda r: (-r["dov"], r["s"])),
        "rises_usd": top([r for r in priced if r["chg_usd"] is not None and r["chg_usd"] > 0], lambda r: (-r["chg_usd"], r["s"])),
        "new_on_the_list": top([r for r in priced if r["run"] == 1 and r["psh"] == 0], lambda r: (-r["usd"], r["s"])),
        "threshold_like": top([r for r in on if r.get("thr", 0) >= THRESHOLD_DAYS], lambda r: (-r["thr"], -(r.get("pso") or 0), r["s"])),
        "standing": top([r for r in on if r["run"] >= STANDING_DAYS and r["sh"] >= THRESHOLD_SHARES], lambda r: (-(r["usd"] or 0), r["s"])),
        "cleared": top([r for r in rows if r["sh"] == 0 and r["psh"] > 0], lambda r: (-r["psh"], r["s"])),
    }


def borrow_layer(rows, lists, look):
    """The boards with a borrow reading beside each row that has one, a board of failing balances that are dear to borrow,
    and the count behind it. `look(symbol)` gives {"fee", "available", "capped", "fee_5d", ...} or None (borrow_read.look on
    the bank's table). Rows are copied: the table's rows are left as they were, so the reading is published for the rows on
    the boards only - never the table. Returns (boards, summary, symbols shown with a reading)."""
    read = {}

    def reading(symbol):
        if symbol not in read:
            got = look(symbol)
            read[symbol] = got if isinstance(got, dict) and (got.get("fee") is not None or got.get("available") is not None) else None
        return read[symbol]

    on = [r for r in rows if r["sh"] >= THRESHOLD_SHARES]
    fees = sorted(b["fee"] for b in (reading(r["s"]) for r in on) if b and b.get("fee") is not None)
    dear = [r for r in on if (reading(r["s"]) or {}).get("fee") is not None and reading(r["s"])["fee"] >= BORROW_DEAR]
    dear.sort(key=lambda r: (-reading(r["s"])["fee"], -(r["usd"] or 0), r["s"]))
    out = dict(lists)
    out["dear_to_borrow"] = dear[:BORROW_BOARD]
    shown = set()
    for name, items in out.items():
        copies = []
        for r in items:
            c, b = dict(r), reading(r["s"])
            if b:
                c["bf"], c["ba"], c["bf5"] = b.get("fee"), b.get("available"), b.get("fee_5d")
                if b.get("capped"):
                    c["bc"] = 1                      # the publisher's file stops counting at ten million shares: "more than"
                shown.add(r["s"])
            copies.append(c)
        out[name] = copies
    mid = (fees[(len(fees) - 1) // 2] + fees[len(fees) // 2]) / 2.0 if fees else None
    summary = {"failing_threshold_shares": len(on), "with_a_reading": len(fees), "fee_median": None if mid is None else round(mid, 3),
               "dear": len(dear), "very_dear": sum(1 for f in fees if f >= BORROW_VERY_DEAR), "over_100": sum(1 for f in fees if f >= 100.0),
               "dear_usd": round(sum(r["usd"] or 0 for r in dear), 2), "dear_listed": len(out["dear_to_borrow"]), "tickers_shown": len(shown)}
    return out, summary, sorted(shown)


def headline(tot, rows, n_dates):
    """The latest date against the date before and against the window."""
    last = n_dates - 1
    usd = tot["usd"]
    span = usd[max(0, last - 19):last + 1]
    avg = sum(span) / len(span) if span else 0.0
    on = [r for r in rows if r["sh"] > 0]
    out = {"securities": tot["securities"][last], "shares": tot["shares"][last], "usd": usd[last], "no_price": tot["no_price"][last],
           "usd_before": usd[last - 1] if last else None,
           "usd_change_pct": round(100.0 * (usd[last] / usd[last - 1] - 1), 2) if last and usd[last - 1] else None,
           "usd_avg_20": round(avg, 2), "usd_vs_avg_20_pct": round(100.0 * (usd[last] / avg - 1), 2) if avg else None,
           "usd_rank_in_window": 1 + sum(1 for v in usd if v > usd[last]), "window_dates": n_dates,
           "usd_peak": max(usd) if usd else None, "usd_peak_at": usd.index(max(usd)) if usd else None,
           "new_on_the_list": sum(1 for r in on if r["run"] == 1 and r["psh"] == 0),
           "cleared": sum(1 for r in rows if r["sh"] == 0 and r["psh"] > 0),
           "standing": sum(1 for r in on if r["run"] >= STANDING_DAYS and r["sh"] >= THRESHOLD_SHARES),
           "threshold_like": sum(1 for r in on if r.get("thr", 0) >= THRESHOLD_DAYS),
           "with_share_count": sum(1 for r in on if "so" in r), "with_volume": sum(1 for r in on if "adv" in r),
           "share_count_set_aside": sum(1 for r in on if r.get("so_unfit"))}
    out["by_class"] = {k: {"usd": v[last], "securities": sum(1 for r in on if r["k"] == k)} for k, v in tot["by_class"].items()}
    return out


COLS = ("s", "n", "k", "sh", "px", "usd", "psh", "chg", "chg_usd", "run", "days", "last", "mx", "mxd", "a20", "recs", "so", "pso", "thr", "adv", "dov")


def table(rows):
    """The whole table as columns and rows (a third the size of a list of objects), largest dollars first."""
    ordered = sorted(rows, key=lambda r: (-(r["usd"] or 0), -r["sh"], r["s"]))
    return {"cols": list(COLS), "rows": [[r.get(c) for c in COLS] for r in ordered]}


def history_buckets(series, names, classes):
    """{bucket: {symbol: {"n": name, "k": class, "d": [date index...], "sh": [...], "px": [...]}}} - every symbol's
    whole series, split into BUCKETS files by bucket_of(symbol)."""
    out = {}
    for symbol in sorted(series):
        cells = series[symbol]
        ats = sorted(cells)
        out.setdefault(bucket_of(symbol), {})[symbol] = {
            "n": names.get(symbol, "")[:60], "k": classes.get(symbol) or NOT_LISTED,
            "d": ats, "sh": [int(cells[a][0]) for a in ats], "px": [cells[a][1] for a in ats]}
    return out


def average_volume(sessions, symbols=None):
    """Mean daily volume per ticker over the given sessions (each a list of {T, v} rows); a ticker absent from a
    session traded nothing that day. Tickers seen in fewer than half the sessions get no average."""
    if not sessions:
        return {}
    total, seen = {}, {}
    for rows in sessions:
        for r in rows:
            t, v = r.get("T"), r.get("v")
            if not isinstance(t, str) or not isinstance(v, (int, float)) or (symbols is not None and t not in symbols):
                continue
            total[t] = total.get(t, 0.0) + v
            seen[t] = seen.get(t, 0) + 1
    need = (len(sessions) + 1) // 2
    return {t: total[t] / len(sessions) for t in total if seen[t] >= need and total[t] > 0}
