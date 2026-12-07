"""The reading of Interactive Brokers' public file of shortable stocks, and the tables the borrow bank keeps from it.

The file (one per country; `usa.txt` is the one the tables are cut from) is plain text, fields split by "|":

    #BOF|2026.12.06|22:41:21
    #SYM|CUR|NAME|CON|ISIN|REBATERATE|FEERATE|AVAILABLE|FIGI|
    AAPL|USD|APPLE INC|<number>|<isin>|3.6300|0.2500|>10000000|<figi>|
    #EOF|20252

FEERATE is the indicative cost of borrowing the stock, in percent a year; REBATERATE is what a short seller is paid on
the cash (negative when the fee is above the benchmark rate); AVAILABLE is the number of shares on offer, or ">N" when
it is above a cap. The file names every security three more ways (a contract number, an ISIN, a FIGI): the tables keep
none of them, and a row whose "symbol" is itself an identifier (a bond's) is left out.
"""
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re

VERSION = "1.0.0"
KEEP = ("SYM", "CUR", "REBATERATE", "FEERATE", "AVAILABLE")
TICKER = re.compile(r"^[A-Z]{1,5}(?:[ .][A-Z]{1,2})?$")      # AAPL, BRK B, BF.B - never a bond's identifier, never a foreign line
MIN_ROWS = 8000                                              # the United States file held 20,252 rows on 2026-12-06
STALE_HOURS = 30.0
COLUMNS = ["fee", "rebate", "available", "capped", "fee_1d", "fee_5d", "available_5d_pct", "days"]

try:
    from zoneinfo import ZoneInfo
    NEW_YORK = ZoneInfo("America/New_York")
except Exception:  # noqa: BLE001 - a runtime without the zone table still gets a New York day in winter
    NEW_YORK = timezone(timedelta(hours=-5))


def ny_day(now):
    """The New York calendar day of a moment: the day a snapshot is filed under."""
    return now.astimezone(NEW_YORK).strftime("%Y-%m-%d")


def session_day(now):
    """The trading day a snapshot is filed under: its New York day, or the Friday before when it is taken on a weekend
    (the file is rewritten around the clock; what it shows on a Sunday is the standing since Friday's close)."""
    at = now.astimezone(NEW_YORK)
    back = {5: 1, 6: 2}.get(at.weekday(), 0)
    return (at - timedelta(days=back)).strftime("%Y-%m-%d")


def month_before(month):
    y, m = int(month[:4]), int(month[5:7])
    return "%04d-%02d" % ((y - 1, 12) if m == 1 else (y, m - 1))


def num(text):
    try:
        v = float(str(text).strip())
    except (TypeError, ValueError):
        return None
    return v if v == v and abs(v) != float("inf") else None


def read(raw):
    """{bof, columns, rows, n} of one country file, or ValueError when it is not whole."""
    text = raw.decode("utf-8", "replace")
    bof = eof = cols = None
    rows = []
    for line in text.splitlines():
        if not line.strip():
            continue
        if line.startswith("#"):
            parts = line[1:].strip().strip("|").split("|")
            head = parts[0].strip().upper()
            if head == "BOF":
                bof = [p.strip() for p in parts[1:3]]
            elif head == "EOF":
                eof = int(parts[1]) if len(parts) > 1 and parts[1].strip().isdigit() else None
            elif head == "SYM":
                cols = [p.strip().upper() for p in parts]
            continue
        rows.append(line.split("|"))
    if cols is None:
        raise ValueError("the file has no line of column names")
    missing = [c for c in KEEP if c not in cols]
    if missing:
        raise ValueError("the file no longer has the columns %s" % missing)
    if eof is None:
        raise ValueError("the file has no end line: it may be cut short")
    if eof != len(rows):
        raise ValueError("the file's end line says %d rows and %d were read" % (eof, len(rows)))
    return {"bof": bof, "columns": cols, "rows": rows, "n": len(rows)}


def us_table(doc):
    """({ticker: [fee, rebate, available, capped]}, {why: how many rows were left out}) - dollar lines with a ticker's shape only."""
    i = {c: doc["columns"].index(c) for c in KEEP}
    need = max(i.values())
    out, left = {}, {}

    def skip(why):
        left[why] = left.get(why, 0) + 1

    for r in doc["rows"]:
        if len(r) <= need:
            skip("short row")
            continue
        if r[i["CUR"]].strip() != "USD":
            skip("not in dollars")
            continue
        sym = r[i["SYM"]].strip()
        if not TICKER.match(sym):
            skip("not a ticker")
            continue
        fee, rebate = num(r[i["FEERATE"]]), num(r[i["REBATERATE"]])
        av = r[i["AVAILABLE"]].strip().replace(",", "")
        capped = av.startswith(">")
        digits = av.lstrip(">")
        shares = int(digits) if digits.isdigit() else None
        if fee is None and shares is None:
            skip("no figures")
            continue
        ticker = sym.replace(" ", ".")
        if ticker in out:
            skip("named twice")
            continue
        out[ticker] = [fee, rebate, shares, 1 if capped else 0]
    return out, left


def signature(table):
    return hashlib.sha256(json.dumps(table, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:24]


def file_time(bof):
    """The file's own stamp as text ("2026-12-06 22:41:21", New York time as the publisher writes it), or None."""
    try:
        return datetime.strptime("%s %s" % (bof[0], bof[1]), "%Y.%m.%d %H:%M:%S").strftime("%Y-%m-%d %H:%M:%S")
    except Exception:  # noqa: BLE001
        return None


def file_age_hours(bof, now):
    """Hours between the file's stamp, read as New York time, and now; None when the stamp cannot be read."""
    text = file_time(bof)
    if not text:
        return None
    at = datetime.strptime(text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=NEW_YORK)
    return round((now - at.astimezone(timezone.utc)).total_seconds() / 3600.0, 2)


def quantile(values, q):
    xs = sorted(values)
    return xs[min(len(xs) - 1, int(q * len(xs)))] if xs else None


def stats(table):
    fees = [v[0] for v in table.values() if v[0] is not None]
    shares = [v[2] for v in table.values() if v[2] is not None and not v[3]]
    return {"tickers": len(table), "with_fee": len(fees), "fee_median": quantile(fees, 0.5), "fee_p90": quantile(fees, 0.9), "fee_p99": quantile(fees, 0.99),
            "fee_over_10": sum(1 for f in fees if f > 10), "fee_over_50": sum(1 for f in fees if f > 50), "fee_over_100": sum(1 for f in fees if f > 100),
            "capped": sum(1 for v in table.values() if v[3]), "under_10k_shares": sum(1 for s in shares if s < 10000)}


def new_panel(month):
    return {"schema": "borrow-panel.v1", "month": month, "dates": [], "fee": {}, "available": {}}


def panel_add(panel, day, table):
    """The month's panel with one day's column set (added in date order, or replaced when the day is already there)."""
    old = list(panel.get("dates") or [])
    dates = sorted(set(old) | {day})
    out = {"schema": "borrow-panel.v1", "month": panel.get("month") or day[:7], "dates": dates}
    for name, col in (("fee", 0), ("available", 2)):
        held = panel.get(name) or {}
        made = {}
        for t in set(held) | set(table):
            was = dict(zip(old, held.get(t) or []))
            was[day] = table[t][col] if t in table else None
            made[t] = [was.get(d) for d in dates]
        out[name] = made
    return out


def _series(name, ticker, panel, before):
    row = []
    if before:
        row += list((before.get(name) or {}).get(ticker) or [None] * len(before.get("dates") or []))
    return row + list((panel.get(name) or {}).get(ticker) or [])


def latest_rows(day, table, panel, before=None):
    """{ticker: [fee, rebate, available, capped, fee change 1 and 5 sessions, available change over 5 sessions %, days held]}."""
    dates = (list(before.get("dates") or []) if before else []) + list(panel.get("dates") or [])
    if not dates or dates[-1] != day:
        raise ValueError("the panel does not end at %s" % day)
    out = {}
    for t, (fee, rebate, shares, capped) in table.items():
        fees, avail = _series("fee", t, panel, before), _series("available", t, panel, before)

        def back(xs, k):
            return xs[-1 - k] if len(xs) > k else None

        f1, f5, a5 = back(fees, 1), back(fees, 5), back(avail, 5)
        out[t] = [fee, rebate, shares, capped,
                  round(fee - f1, 4) if fee is not None and f1 is not None else None,
                  round(fee - f5, 4) if fee is not None and f5 is not None else None,
                  round(100.0 * (shares / a5 - 1), 2) if shares is not None and a5 else None,
                  sum(1 for x in fees if x is not None)]
    return out
