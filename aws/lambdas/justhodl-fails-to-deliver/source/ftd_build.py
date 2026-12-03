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
VERSION = "1.0.0"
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
FIT_SHARE = 0.5                 # a balance above half the share count: the count does not fit this security (ops 7224:
                                # reused tickers and counts from before a reverse split read 284% and 2,011% of shares outstanding)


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
    return out


def run_length(cells, last, test=lambda cell: cell[0] > 0):
    """Settlement dates in a row, ending on `last`, on which the symbol passes `test`."""
    n = 0
    at = last
    while at >= 0 and at in cells and test(cells[at]):
        n += 1
        at -= 1
    return n


def row(symbol, cells, n_dates, name="", kind=None, shares_out=None, adv=None):
    """One symbol on the latest settlement date (index n_dates - 1). None when it has not been on the list within
    CLEARED_LOOKBACK dates."""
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
    if shares_out and shares_out > 0:
        if max(now[0], before[0]) > FIT_SHARE * shares_out:
            out["so_unfit"] = True                         # counted on the desk; no figure is made from a count that cannot be this security's
        else:
            out["so"] = int(shares_out)
            out["pso"] = round(100.0 * now[0] / shares_out, 4)
            out["thr"] = run_length(cells, last, lambda c: c[0] >= THRESHOLD_SHARES and c[0] >= THRESHOLD_SHARE * shares_out)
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
