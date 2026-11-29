"""Read the warehouse into what the COT desk computes on: the CFTC bank as a panel, and banked prices.

The CFTC bank (justhodl-cftc-full-datasets) keeps every futures-only report by year under data/warm/cftc/history/.
This module reads it - and nothing else about positions. No request leaves the warehouse.

A panel is {report: {"newest": date, "markets": {code: market}}} where a market is
    {"dates": [iso...], "ords": [day numbers...], "cols": {column: [value or None ...]}, "meta": {text columns of its
     newest row}, "repeats": rows dropped because the same report date came twice}
Only markets in a report's newest week are kept (plus any code asked for by name), each with its whole history.
"""
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
from datetime import date
import csv
import gzip
import io
import json

import cot_markets as K

ROOT = "data/warm/cftc/history/"
MANIFEST_KEY = ROOT + "manifest.json"
SCHEMA = "cftc-history.v1"
FMP_ROOT = "data/warm/fmp/historical-price-eod-full/"
COIN_ROOT = "data/warm/katlin/crypto-bars/"
REPORTS = ("legacy", "tff", "disagg")


class Unavailable(Exception):
    """The bank cannot be read as a whole. The message is a short code."""


def get_bytes(s3, bucket, key):
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def get_json(s3, bucket, key):
    raw = get_bytes(s3, bucket, key)
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def read_manifest(s3, bucket):
    try:
        doc = json.loads(get_bytes(s3, bucket, MANIFEST_KEY))
    except Exception:                                    # noqa: BLE001
        raise Unavailable("BANK_MANIFEST_NOT_READ") from None
    if not isinstance(doc, dict) or doc.get("schema") != SCHEMA or not isinstance(doc.get("reports"), dict):
        raise Unavailable("BANK_MANIFEST_NOT_AS_EXPECTED")
    return doc


def number(text, as_float=False):
    """A cell of the CFTC's CSV as a number, or None when it is blank or not a number. Never an invented zero."""
    if text is None:
        return None
    text = text.strip()
    if not text:
        return None
    if not as_float and text.isdigit():
        return int(text)
    try:
        value = float(text.replace(",", ""))
    except ValueError:
        return None
    if value != value or value in (float("inf"), float("-inf")):
        return None
    if as_float:
        return value
    return int(value) if value == int(value) else None


def rows_of(raw):
    """(header, rows) of one banked year. Pure."""
    text = (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw).decode("utf-8-sig")
    reader = csv.reader(io.StringIO(text, newline=""))
    header = next(reader, None)
    if not header:
        raise Unavailable("BANK_FILE_EMPTY")
    return header, [row for row in reader if row]


def newest_week(header, rows):
    """(newest report date, the market codes in it) of one year's rows. Pure."""
    i_date, i_code = header.index("report_date_as_yyyy_mm_dd"), header.index("cftc_contract_market_code")
    newest = max((row[i_date][:10] for row in rows), default=None)
    return newest, {row[i_code] for row in rows if row[i_date][:10] == newest}


def add_rows(markets, header, rows, report, keep):
    """Append one year's rows (ascending by report date) to the panel's markets. Pure, in place."""
    cols = K.columns_of(report)
    try:
        i_date, i_code = header.index("report_date_as_yyyy_mm_dd"), header.index("cftc_contract_market_code")
        idx = [(c, header.index(c), c in K.FLOAT_COLUMNS) for c in cols]
        tidx = [(c, header.index(c)) for c in K.TEXT_COLUMNS if c in header]
    except ValueError:
        raise Unavailable("BANK_FILE_COLUMNS_NOT_AS_EXPECTED") from None
    for row in rows:
        code = row[i_code]
        if keep is not None and code not in keep:
            continue
        stamp = row[i_date][:10]
        market = markets.get(code)
        if market is None:
            market = markets[code] = {"dates": [], "ords": [], "cols": {c: [] for c in cols}, "meta": {}, "repeats": 0}
        if market["dates"] and stamp <= market["dates"][-1]:
            market["repeats"] += 1                      # the same week twice (or out of order): the first one stands
            continue
        try:
            market["ords"].append(date.fromisoformat(stamp).toordinal())
        except ValueError:
            market["repeats"] += 1
            continue
        market["dates"].append(stamp)
        store = market["cols"]
        for c, i, as_float in idx:
            store[c].append(number(row[i], as_float))
        market["meta"] = {c: row[i].strip() for c, i in tidx}


def load_panel(s3, bucket, extra=None, threads=8, log=print):
    """The whole bank as a panel. `extra` = {report: codes} kept even when not in the newest week."""
    manifest = read_manifest(s3, bucket)
    panel = {"manifest": {"generated_at": manifest.get("generated_at"), "phase": manifest.get("phase"), "version": manifest.get("version"),
                          "newest_report": manifest.get("newest_report"), "years_missing": manifest.get("years_missing")}, "reports": {}}
    for report in REPORTS:
        entry = manifest["reports"].get(report) or {}
        years = sorted((int(y), e["key"]) for y, e in (entry.get("years") or {}).items() if isinstance(e, dict) and e.get("key"))
        if not years:
            raise Unavailable("BANK_HOLDS_NOTHING_OF_" + report.upper())
        with ThreadPoolExecutor(max_workers=threads) as pool:
            blobs = list(pool.map(lambda item: get_bytes(s3, bucket, item[1]), years))
        last_header, last_rows = rows_of(blobs[-1])          # this year first: it says which markets are in the newest week
        newest, keep = newest_week(last_header, last_rows)
        keep |= set((extra or {}).get(report) or ())
        markets, n_rows = {}, 0
        for n, blob in enumerate(blobs):
            header, rows = (last_header, last_rows) if n == len(blobs) - 1 else rows_of(blob)
            n_rows += len(rows)
            add_rows(markets, header, rows, report, keep)
        blobs = last_rows = None
        panel["reports"][report] = {"newest": newest, "markets": markets, "rows_read": n_rows, "years": [y for y, _ in years],
                                    "first_report": entry.get("first_report"), "years_missing": entry.get("years_missing") or []}
        log("[cot] bank %s: %d years, %d rows read, %d markets kept, newest report %s" % (report, len(years), n_rows, len(markets), newest))
    return panel


def records(panel, report, code, fields, since=None):
    """A market's observations as the CFTC's API would name them - what the v2 arithmetic (cot_data.parse_rows) reads.

    Newest first, as the scanner used to receive them. `since` (iso) keeps observations after that date."""
    market = (panel["reports"].get(report) or {}).get("markets", {}).get(code)
    if not market:
        return []
    out = []
    for i in range(len(market["dates"]) - 1, -1, -1):
        stamp = market["dates"][i]
        if since and stamp <= since:
            break
        record = {"cftc_contract_market_code": code, "report_date_as_yyyy_mm_dd": stamp + "T00:00:00.000", "open_interest_all": market["cols"]["open_interest_all"][i]}
        for field in fields:
            record[field] = market["cols"][field][i]
        out.append(record)
    return out


# ------------------------------------------------------------------------------------------------------ prices
def price_series(doc, kind, invert=False):
    """([day numbers], [closes]) ascending from a banked price document; non-positive or broken closes are left out. Pure."""
    pairs = []
    if kind == "coin":
        for row in (doc or {}).get("rows") or []:
            if isinstance(row, list) and len(row) >= 5:
                pairs.append((str(row[0])[:10], row[4]))
    else:
        rows = doc if isinstance(doc, list) else (doc or {}).get("rows") or (doc or {}).get("historical") or (doc or {}).get("data") or []
        for row in rows:
            if isinstance(row, dict):
                pairs.append((str(row.get("date"))[:10], row.get("close")))
    seen, out = set(), []
    for stamp, close in pairs:
        if stamp in seen or isinstance(close, bool) or not isinstance(close, (int, float)) or close != close or close <= 0:
            continue
        try:
            day = date.fromisoformat(stamp).toordinal()
        except ValueError:
            continue
        seen.add(stamp)
        out.append((day, (1.0 / close) if invert else float(close)))
    out.sort()
    return [d for d, _ in out], [c for _, c in out]


def load_prices(s3, bucket, threads=12, log=print):
    """{market code: {"sym", "label", "kind", "inv", "ords", "closes"}} for every leader with a banked price."""
    wanted = {}
    for code, m in K.CORE.items():
        if m["px"]:
            wanted.setdefault(m["px"], []).append(code)

    def read(px):
        kind, sym = px[0], px[1]
        key = (COIN_ROOT + sym + ".json.gz") if kind == "coin" else (FMP_ROOT + "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in sym) + ".json.gz")
        try:
            return px, price_series(get_json(s3, bucket, key), kind, invert=len(px) > 2 and px[2] == "inv"), None
        except Exception as exc:                          # noqa: BLE001
            return px, ([], []), type(exc).__name__
    out, missing = {}, []
    with ThreadPoolExecutor(max_workers=threads) as pool:
        for px, (ords, closes), err in pool.map(read, list(wanted)):
            if len(ords) < 30:
                missing.append("%s (%s)" % (px[1], err or "too few closes"))
                continue
            for code in wanted[px]:
                out[code] = {"sym": px[1], "kind": px[0], "inv": len(px) > 2 and px[2] == "inv", "label": K.CORE[code]["pxname"], "ords": ords, "closes": closes,
                             "what": K.CORE[code]["kind"], "stand": K.CORE[code]["stand"]}
    log("[cot] prices: %d of %d leaders with a banked price%s" % (len(out), sum(1 for m in K.CORE.values() if m["px"]), (" | not read: " + ", ".join(missing)) if missing else ""))
    return out


def close_on(ords, closes, day, max_age=10):
    """The last close on or before a day number, when it is at most `max_age` days old. Pure."""
    i = bisect_right(ords, day) - 1
    if i < 0 or day - ords[i] > max_age:
        return None
    return closes[i]


def close_after(ords, closes, day, max_wait=10):
    """(day number, close) of the first close after a day number, when it comes within `max_wait` days. Pure."""
    i = bisect_right(ords, day)
    if i >= len(ords) or ords[i] - day > max_wait:
        return None
    return ords[i], closes[i]
