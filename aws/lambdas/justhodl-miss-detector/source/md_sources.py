"""md_sources - one whole-market day of US daily bars for the miss detector, read only from what the fleet already keeps.

Massive (Polygon) is cancelled (Khalid, 2026-12-10).  The engine used to ask Massive's grouped-daily endpoint at 01:00 UTC
for the session that closed five hours earlier.  The warehouse writes that session's whole-market file at 02:44 UTC
(justhodl-us-eod, from FMP's whole-market file), so at 01:00 UTC on a weekday the newest session is not in it yet, and the
engine skipped every weekday from 2026-12-15.  The run's clock stays where it is (a code deploy must not retime a binding);
the day is read from the first of these that holds it:

  1. warehouse   data/warm/polygon-full/grouped/<Y>/<D>.json.gz, through the fleet's shared reader
                 massive_standin.stand_in() - the same file every engine is handed for this request.  It also answers a day
                 the banks recorded as no session (a holiday) with an empty envelope: then the day has no bars.
  2. us-eod      data/warm/us-eod/grouped/<Y>/<D>.json.gz - justhodl-us-eod's own build of the session (same envelope)
  3. sharadar    sharadar-bank/sep/d/<Y>/<D>.json.gz + sfp/... - Khalid's Sharadar bank (paid, private), the backup;
                 bars put back to the prices as traded (closeunadj) so they sit beside the other sources
  4. forming     data/warm/polygon-full/today.json.gz - justhodl-polygon-today's bar of the session, only when it is that
                 session's and its newest quote is stamped at or after the 16:00 New York close (the lane runs to 16:55)

Nothing here asks a provider.  Every reader returns (bars, label) with bars in the grouped envelope's row shape
[{"T", "o", "h", "l", "c", "v"}]; ([], label) when the source does not hold the day.
"""
from __future__ import annotations

import gzip
import json
from datetime import datetime, time as dtime
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
# keyless: massive_standin answers it from the bucket and nothing is sent anywhere
WAREHOUSE_URL = "https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true"
US_EOD_KEY = "data/warm/us-eod/grouped/%s/%s.json.gz"
SHARADAR_KEYS = ("sharadar-bank/sep/d/%s/%s.json.gz", "sharadar-bank/sfp/d/%s/%s.json.gz")
TODAY_KEY = "data/warm/polygon-full/today.json.gz"
MIN_NAMES = 3000            # a whole-market day is 9,000 names and more; fewer is a partial file, not a session
ORDER = ("warehouse", "us-eod", "sharadar", "forming")


def _read(s3, bucket, key):
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001 - a missing object is "not held"
        return None
    try:
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
    except Exception:  # noqa: BLE001
        return None


def _num(v):
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def _rows_of(doc):
    """Rows of a grouped envelope that carry a ticker and a positive close."""
    out = []
    for r in (doc or {}).get("results") or []:
        if isinstance(r, dict) and r.get("T") and (_num(r.get("c")) or 0) > 0:
            out.append({"T": r["T"], "o": _num(r.get("o")), "h": _num(r.get("h")), "l": _num(r.get("l")),
                        "c": _num(r.get("c")), "v": _num(r.get("v"))})
    return out


def warehouse(day, stand_in=None, **_):
    """(bars, label); label "no session" when the banks recorded the day as one without a session."""
    if stand_in is None:
        try:
            from massive_standin import stand_in  # noqa: PLC0415 - the fleet's shared reader of the warehouse
        except Exception:  # noqa: BLE001
            return [], "warehouse reader unavailable"
    try:
        raw = stand_in(WAREHOUSE_URL % day)
        doc = json.loads(raw) if raw else None
    except Exception:  # noqa: BLE001
        doc = None
    if not isinstance(doc, dict):
        return [], "not held"
    rows = _rows_of(doc)
    if not rows and doc.get("status") == "OK" and doc.get("resultsCount") == 0:
        return [], "no session"
    return rows, "data/warm/polygon-full/grouped" + (" (%s)" % doc["stand_in"]["source"] if isinstance(doc.get("stand_in"), dict) and doc["stand_in"].get("source") else "")


def us_eod(day, s3=None, bucket=None, **_):
    return _rows_of(_read(s3, bucket, US_EOD_KEY % (day[:4], day))), "data/warm/us-eod/grouped"


def sharadar(day, s3=None, bucket=None, **_):
    out = []
    for pattern in SHARADAR_KEYS:
        doc = _read(s3, bucket, pattern % (day[:4], day))
        if not isinstance(doc, dict):
            continue
        for t, row in doc.items():
            if not isinstance(row, list) or len(row) < 5:
                continue
            o, h, l, c, v = (_num(x) for x in row[:5])
            unadj = _num(row[6]) if len(row) > 6 else None
            if not c or c <= 0:
                continue
            f = unadj / c if unadj and unadj > 0 else 1.0           # Sharadar's prices are split-adjusted; put back as traded
            out.append({"T": t, "o": o and o * f, "h": h and h * f, "l": l and l * f, "c": c * f, "v": v and v / f})
    return out, "sharadar-bank sep+sfp (private)"


def forming(day, s3=None, bucket=None, **_):
    doc = _read(s3, bucket, TODAY_KEY)
    if not isinstance(doc, dict) or doc.get("session") != day:
        return [], "not held"
    try:
        as_of = datetime.fromisoformat(str(doc.get("as_of")).replace("Z", "+00:00"))
        close = datetime.combine(datetime.strptime(day, "%Y-%m-%d").date(), dtime(16, 0), tzinfo=NY)
    except (TypeError, ValueError):
        return [], "not held"
    if as_of.tzinfo is None or as_of < close:
        return [], "the session's forming bar was last written before the close"
    out = []
    for t, row in (doc.get("rows") or {}).items():
        if isinstance(row, list) and len(row) >= 5 and (_num(row[3]) or 0) > 0:
            out.append({"T": t, "o": _num(row[0]), "h": _num(row[1]), "l": _num(row[2]), "c": _num(row[3]), "v": _num(row[4])})
    return out, "data/warm/polygon-full/today.json.gz (forming bar as of %s)" % doc.get("as_of")


READERS = {"warehouse": warehouse, "us-eod": us_eod, "sharadar": sharadar, "forming": forming}


def whole_market_day(day, s3, bucket, stand_in=None, prefer=None, log=print):
    """(bars, source, note) for a session from the first source that holds it.  source None = not held anywhere;
    note "no session" = the banks recorded the day as a holiday."""
    order = list(ORDER)
    if prefer in READERS:                            # read the day before from the target's own source when it holds it
        order.remove(prefer)
        order.insert(0, prefer)
    tried = []
    for name in order:
        bars, label = READERS[name](day, s3=s3, bucket=bucket, stand_in=stand_in)
        if name == "warehouse" and label == "no session":
            return [], None, "no session"
        if len(bars) >= MIN_NAMES:
            return bars, name, label
        tried.append("%s: %s" % (name, "%d names" % len(bars) if bars else label if name in ("warehouse", "forming") else "not held"))
    log("[miss] %s not held: %s" % (day, "; ".join(tried)))
    return [], None, "; ".join(tried)
