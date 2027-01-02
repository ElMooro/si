"""Global Markets: what is read, and only from the site's own bucket.  No provider is asked for anything, no key is used.

  national indexes, currencies   data/warm/fmp/historical-price-eod-full/<SYMBOL>.json.gz     justhodl-fmp-walker
  country funds                  data/warm/polygon-full/eod/<TICKER>.json.gz (+ today's bar)  justhodl-polygon-eod / -today
  recorded splits                data/warm/polygon-bank/splits/<YYYY-MM>.json.gz              justhodl-polygon-bank
  every listed company           data/warm/fmp-bank/profile-bulk/part-N/daily/<day>.csv.gz    justhodl-fmp-bank
  10-year yields, daily          data/warm/official-yields/<slug>.json                        justhodl-bond-warroom
  yields and CDS by country      data/ciss-sovereign-world.json, data/global-sovereign.json   justhodl-ciss-stress / -global-sovereign
  sovereign CDS, measured        data/cds-desk.json                                           justhodl-cds-desk
  SovCISS and CISS               data/ciss-sovereign.json                                     justhodl-ciss-stress
  dated economic releases        data/warm/fmp/economic-calendar/<YYYY-MM>.json.gz            justhodl-fmp-walker
  headlines                      data/warm/fmp/news-general-latest|news-forex-latest/<day>    justhodl-fmp-walker
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import csv
import gzip
import io
import json

import gm_math as M

FMP_ROOT = "data/warm/fmp/historical-price-eod-full/"
EOD_ROOT = "data/warm/polygon-full/eod/"
TODAY_KEY = "data/warm/polygon-full/today.json.gz"
SPLITS_ROOT = "data/warm/polygon-bank/splits/"
PROFILE_ROOT = "data/warm/fmp-bank/profile-bulk/"
YIELD_ROOT = "data/warm/official-yields/"
CALENDAR_ROOT = "data/warm/fmp/economic-calendar/"
NEWS_ROOTS = (("general", "data/warm/fmp/news-general-latest/"), ("currency", "data/warm/fmp/news-forex-latest/"))
WORLD_KEY, SOVEREIGN_KEY, CISS_KEY, CDS_KEY = "data/ciss-sovereign-world.json", "data/global-sovereign.json", "data/ciss-sovereign.json", "data/cds-desk.json"
FORMING_BAND = (0.56, 1.8)
PROFILE_COLS = ("symbol", "price", "marketCap", "changePercentage", "volume", "companyName", "currency", "exchange", "industry", "sector", "country",
                "isEtf", "isActivelyTrading", "isAdr", "isFund", "range")


class Store:
    """The bucket, read only.  Every read is counted so a run can say what it read."""

    def __init__(self, s3, bucket):
        self.s3, self.bucket, self.reads, self.missing = s3, bucket, 0, []

    def raw(self, key):
        body = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        self.reads += 1
        return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body

    def get(self, key):
        return json.loads(self.raw(key))

    def optional(self, key):
        try:
            return self.get(key)
        except Exception as exc:                            # noqa: BLE001 - a document that is not there is named, never guessed
            self.missing.append("%s (%s)" % (key, type(exc).__name__))
            return None

    def names(self, prefix):
        out = []
        for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            out += [o["Key"][len(prefix):] for o in page.get("Contents") or []]
        return out


def price_key(symbol):
    return FMP_ROOT + "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in str(symbol)) + ".json.gz"


def fund_key(ticker):
    return EOD_ROOT + "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in str(ticker).upper())[:80] + ".json.gz"


def price_series(doc, invert=False):
    """[(date, close)] from an FMP price-bank document. Pure."""
    rows = doc if isinstance(doc, list) else (doc or {}).get("rows") or (doc or {}).get("historical") or (doc or {}).get("data") or []
    return M.clean([(x.get("date"), x.get("close")) for x in rows if isinstance(x, dict)], invert=invert)


def fund_series(doc):
    """[(date, close)] from one end-of-day bank document (rows of [ms, open, high, low, close, volume, ...]). Pure."""
    out = []
    for x in (doc or {}).get("rows") or []:
        if isinstance(x, list) and len(x) >= 5 and x[0] is not None:
            # New York session date (2026-12-14): bars stamped 01:00 UTC the next day are that New York session
            out.append((datetime.fromtimestamp(x[0] / 1000.0, tz=ZoneInfo("America/New_York")).date().isoformat(), x[4]))
    return M.clean(out)


def with_forming(series, today, ticker):
    """(series, note): today's forming bar appended when the forming-bar file holds a later session at a believable price. Pure."""
    if not series or not isinstance(today, dict):
        return series, None
    session, row = str(today.get("session") or ""), (today.get("rows") or {}).get(ticker)
    if len(session) != 10 or session <= series[-1][0] or not isinstance(row, list) or len(row) < 4:
        return series, None
    try:
        c = float(row[3])
    except (TypeError, ValueError):
        return series, None
    if not c > 0:
        return series, None
    ratio = c / series[-1][1]
    if not FORMING_BAND[0] < ratio < FORMING_BAND[1]:
        return series, "today's bar is %.2f times the last close: not used" % ratio
    return series + [(session, c)], "forming"


def rebase(series, splits):
    """A fund's closes carried across its recorded splits: where the bank's closes still jump by the split's own ratio on
    its day, every earlier close is multiplied by it.  Returns (series, [what was applied]). Pure."""
    applied = []
    for sp in sorted(splits or [], key=lambda x: x["date"]):
        try:
            f = float(sp["split_from"]) / float(sp["split_to"])
        except (TypeError, ValueError, ZeroDivisionError, KeyError):
            continue
        i = next((k for k, (d, _) in enumerate(series) if d >= sp["date"]), None)
        if not i or not f > 0:
            continue
        seen = series[i][1] / series[i - 1][1]          # a 4-for-1 split (from 1, to 4) leaves the close at a quarter: f = 0.25
        if abs(seen / f - 1.0) < 0.2 and abs(f - 1.0) > 0.05:
            series = [(d, v * f) for d, v in series[:i]] + series[i:]
            applied.append("%s: %s for %s" % (sp["date"], sp["split_to"], sp["split_from"]))
    return series, applied


def recorded_splits(store, first_iso, last_iso, want):
    out = {}
    y, m = int(first_iso[:4]), int(first_iso[5:7])
    months = []
    while (y, m) <= (int(last_iso[:4]), int(last_iso[5:7])):
        months.append("%04d-%02d" % (y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)

    def one(month):
        try:
            doc = store.get(SPLITS_ROOT + month + ".json.gz")
        except Exception:                                   # noqa: BLE001 - a month with no file is a month with no recorded split
            return None
        return doc if isinstance(doc, list) else (doc.get("results") if isinstance(doc, dict) else None)
    with ThreadPoolExecutor(max_workers=8) as pool:
        for rows in pool.map(one, months):
            for x in rows or []:
                if isinstance(x, dict):
                    t, d = str(x.get("ticker") or "").upper(), str(x.get("execution_date") or "")
                    if t in want and first_iso <= d <= last_iso and x.get("split_from") and x.get("split_to"):
                        out.setdefault(t, []).append({"date": d, "split_from": x["split_from"], "split_to": x["split_to"]})
    return out


def load_prices(store, symbols, threads=16):
    """{symbol: [(date, close)]} for FMP price-bank symbols; a symbol not held is absent."""
    def one(sym):
        try:
            return sym, price_series(store.get(price_key(sym)))
        except Exception as exc:                            # noqa: BLE001
            store.missing.append("%s (%s)" % (sym, type(exc).__name__))
            return sym, []
    with ThreadPoolExecutor(max_workers=threads) as pool:
        return {s: v for s, v in pool.map(one, sorted(set(symbols))) if v}


def load_funds(store, tickers, threads=16):
    """({ticker: [(date, close)]}, {ticker: note}) for funds: the bank's bars, splits carried, today's forming bar appended."""
    today = store.optional(TODAY_KEY)

    def one(t):
        try:
            return t, fund_series(store.get(fund_key(t)))
        except Exception as exc:                            # noqa: BLE001
            store.missing.append("%s (%s)" % (t, type(exc).__name__))
            return t, []
    with ThreadPoolExecutor(max_workers=threads) as pool:
        raw = {t: v for t, v in pool.map(one, sorted(set(tickers))) if v}
    if not raw:
        return {}, {}
    splits = recorded_splits(store, min(v[0][0] for v in raw.values()), max(v[-1][0] for v in raw.values()), set(raw))
    out, notes = {}, {}
    for t, series in raw.items():
        series, applied = rebase(series, splits.get(t))
        series, note = with_forming(series, today, t)
        out[t] = series
        if applied or note:
            notes[t] = "; ".join(([("split carried " + ", ".join(applied))] if applied else []) + ([note] if note else []))
    return out, notes


# ------------------------------------------------------------------------------------------------------------ companies
def profile_days(store):
    """Days for which the whole-market profile file is banked, oldest first."""
    return sorted(n[len("daily/"):-len(".csv.gz")] for n in store.names(PROFILE_ROOT + "part-0/") if n.startswith("daily/") and n.endswith(".csv.gz"))


def parse_profiles(stream, exchanges, into):
    """Rows of one profile file for the exchanges asked for, as {symbol: row}.  Funds, ETFs, names no longer trading and rows
    without a price or a market value are left out. Pure given the stream."""
    rd = csv.reader(stream)
    try:
        header = next(rd)
    except StopIteration:
        return into
    try:
        ix = {c: header.index(c) for c in PROFILE_COLS}
    except ValueError:
        return into
    need = max(ix.values())

    def num(v):
        try:
            x = float(v)
        except (TypeError, ValueError):
            return None
        return x if x == x else None
    for row in rd:
        if len(row) <= need or row[ix["exchange"]] not in exchanges:
            continue
        if row[ix["isEtf"]].lower() == "true" or row[ix["isFund"]].lower() == "true" or row[ix["isActivelyTrading"]].lower() == "false":
            continue
        price, cap = num(row[ix["price"]]), num(row[ix["marketCap"]])
        if not price or price <= 0 or not cap or cap <= 0:
            continue
        into[row[ix["symbol"]]] = {"s": row[ix["symbol"]], "px": price, "cap": cap, "chg": num(row[ix["changePercentage"]]), "vol": num(row[ix["volume"]]) or 0.0,
                                   "name": row[ix["companyName"]], "ccy": row[ix["currency"]], "exch": row[ix["exchange"]], "ind": row[ix["industry"]],
                                   "sec": row[ix["sector"]], "dom": row[ix["country"]], "adr": row[ix["isAdr"]].lower() == "true", "range": row[ix["range"]]}
    return into


def load_profiles(store, day, exchanges, parts=(0, 1, 2, 3, 4, 5)):
    """{symbol: row} for one banked day, read part by part as a stream."""
    out = {}
    for p in parts:
        key = "%spart-%d/daily/%s.csv.gz" % (PROFILE_ROOT, p, day)
        try:
            body = store.s3.get_object(Bucket=store.bucket, Key=key)["Body"].read()
        except Exception:                                   # noqa: BLE001 - the file ends where the parts end
            if p == 0:
                store.missing.append(key)
            break
        store.reads += 1
        parse_profiles(io.TextIOWrapper(gzip.GzipFile(fileobj=io.BytesIO(body)), encoding="utf-8-sig", errors="replace", newline=""), exchanges, out)
    return out


def day_at_or_before(days, target, slack=4):
    """The newest banked day on or before `target`, when it is within `slack` days of it."""
    best = None
    for d in days:
        if d <= target:
            best = d
    if best is None or (date.fromisoformat(target) - date.fromisoformat(best)).days > slack:
        return None
    return best


# --------------------------------------------------------------------------------------------------------------- events
def load_calendar(store, today_iso, back_days=45):
    """Economic-calendar rows of the months that cover the last `back_days` days."""
    d = date.fromisoformat(today_iso)
    months = sorted({(d - timedelta(days=k)).strftime("%Y-%m") for k in (0, back_days // 2, back_days)})
    rows = []
    for m in months:
        doc = store.optional(CALENDAR_ROOT + m + ".json.gz")
        rows += doc if isinstance(doc, list) else ((doc or {}).get("rows") or (doc or {}).get("data") or [])
    return [x for x in rows if isinstance(x, dict)]


def load_news(store, today_iso, back_days=32, threads=12):
    """[(kind, row)] of the banked headline files for the last `back_days` days."""
    d = date.fromisoformat(today_iso)
    keys = [(kind, root + (d - timedelta(days=k)).isoformat() + ".json.gz") for kind, root in NEWS_ROOTS for k in range(back_days + 1)]

    def one(item):
        kind, key = item
        try:
            doc = store.get(key)
        except Exception:                                   # noqa: BLE001 - a day with no file is a day not banked
            return kind, []
        return kind, [x for x in (doc if isinstance(doc, list) else (doc.get("rows") or doc.get("data") or [])) if isinstance(x, dict)]
    out = []
    with ThreadPoolExecutor(max_workers=threads) as pool:
        for kind, rows in pool.map(one, keys):
            out += [(kind, x) for x in rows]
    return out


def yield_series(doc):
    """[(date, value)] from an official-yields bank document; a yield may be zero or negative, so nothing is dropped for its sign. Pure."""
    seen = {}
    for x in (doc or {}).get("observations") or []:
        try:
            v = float(x.get("value"))
            day = str(x.get("date"))[:10]
            date.fromisoformat(day)
        except (TypeError, ValueError, AttributeError):
            continue
        if v == v:
            seen[day] = v
    return sorted(seen.items())


def dv_series(obj):
    """[(date, value)] from a {d: [...], v: [...]} series of the sovereign world document. Pure."""
    out = []
    for d, v in zip((obj or {}).get("d") or [], (obj or {}).get("v") or []):
        if isinstance(v, (int, float)) and not isinstance(v, bool) and v == v and len(str(d)) >= 10:
            out.append((str(d)[:10], float(v)))
    return sorted(dict(out).items())
