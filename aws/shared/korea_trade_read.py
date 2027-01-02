"""korea_trade_read - the one reader of the Korea trade reading for engines.

justhodl-korea-trade banks the monthly "exports and imports" releases of Korea's Ministry of Trade, Industry and
Resources and publishes one reading: data/korea-trade.json. An engine takes what it needs from here instead of
reading the document's shape itself.

Nothing here asks a provider: a bank is the one that asks. Nothing here raises: an engine without the reading goes on
without it and says so (`load()["ok"] is False`, with the reason).

    book = korea_trade_read.load(s3)            # once a run
    korea_trade_read.chips(book)                # semiconductor exports: billions of dollars, percent on the year, share
    korea_trade_read.brief(book)                # the block an engine puts in its own document
    korea_trade_read.headline(book)             # one sentence

Amounts are billions of US dollars, changes are percent on the same month a year earlier. Two ages matter and both
are told: how long ago the bank last checked (a reading older than STALE_DAYS is not used), and how many months
behind today the newest released month is (the ministry releases a month on the 1st of the next, so one month behind
is current; the reading itself says when that has become stale).
"""
from datetime import date, datetime, timezone
import json

VERSION = "1.0.0"
BUCKET = "justhodl-dashboard-live"
DOCUMENT = "data/korea-trade.json"
SCHEMA = "korea-trade.v1"
STALE_DAYS = 5                  # the reading is rebuilt every day; one older than this is not used
PAGE = "/korea-trade.html"
PUBLISHER = "Korea's Ministry of Trade, Industry and Resources (its monthly exports and imports release), banked by justhodl-korea-trade"


def _day(text):
    try:
        return date.fromisoformat(str(text)[:10])
    except ValueError:
        return None


def _num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) and v == v and abs(v) != float("inf") else None


def parse(raw, today=None):
    """The reading as a book. `raw` is the document's bytes, text or the parsed document."""
    try:
        doc = json.loads(raw) if isinstance(raw, (bytes, bytearray, str)) else raw
    except (ValueError, TypeError) as exc:
        return {"ok": False, "why": "the reading could not be read: %s" % type(exc).__name__}
    if not isinstance(doc, dict) or doc.get("schema") != SCHEMA:
        return {"ok": False, "why": "the document is not the Korea trade reading"}
    if doc.get("ok") is not True or not doc.get("month") or not isinstance(doc.get("chips"), dict) or not isinstance(doc.get("exports"), dict):
        return {"ok": False, "why": doc.get("why") or "the reading holds no whole month"}
    made = _day(doc.get("generated_at"))
    today = today or datetime.now(timezone.utc).date()
    age = None if made is None else (today - made).days
    if age is None or age > STALE_DAYS or age < -1:
        return {"ok": False, "why": "the reading is of %s, %s days from today: not used" % (str(doc.get("generated_at"))[:10], age)}
    return {"ok": True, "why": None, "month": doc["month"], "generated_at": doc.get("generated_at"), "age_days": age,
            "months_behind": doc.get("months_behind"), "stale": bool(doc.get("stale")), "doc": doc}


def load(s3, bucket=BUCKET, today=None):
    """The book, or {"ok": False, "why": ...} - never an exception."""
    try:
        raw = s3.get_object(Bucket=bucket, Key=DOCUMENT)["Body"].read()
    except Exception as exc:  # noqa: BLE001 - an engine goes on without the reading
        return {"ok": False, "why": "the Korea trade reading was not there: %s" % type(exc).__name__}
    return parse(raw, today)


def _doc(book):
    return (book or {}).get("doc") or {}


def chips(book):
    """Semiconductor exports of the newest released month: {month, usd_bn, yoy_pct, share_pct, exact, trend, ...}, or {}."""
    if not (book or {}).get("ok"):
        return {}
    c = _doc(book).get("chips") or {}
    if _num(c.get("usd_bn")) is None or _num(c.get("yoy_pct")) is None:
        return {}
    return {"month": book["month"], "usd_bn": c["usd_bn"], "yoy_pct": c["yoy_pct"], "share_pct": _num(c.get("share_pct")),
            "share_year_ago_pct": _num(c.get("share_year_ago_pct")), "yoy_3m_ago_pct": _num(c.get("yoy_3m_ago_pct")), "trend": c.get("trend"),
            "exact": not c.get("rounded"), "exports_less_chips_yoy_pct": _num(c.get("less_chips_yoy_pct"))}


def exports(book):
    """All goods exports of the newest released month: {month, usd_bn, yoy_pct, trend}, or {}."""
    if not (book or {}).get("ok"):
        return {}
    e = _doc(book).get("exports") or {}
    if _num(e.get("usd_bn")) is None:
        return {}
    return {"month": book["month"], "usd_bn": e["usd_bn"], "yoy_pct": _num(e.get("yoy_pct")), "trend": e.get("trend")}


def memory_prices(book):
    """The newest memory contract prices the ministry quotes: {'dram': {label, month, usd}, 'nand': {...}}, or {}."""
    out = {}
    for key, row in ((_doc(book).get("memory") or {}) if (book or {}).get("ok") else {}).items():
        if isinstance(row, dict) and row.get("months") and row.get("usd"):
            out[key] = {"label": row.get("label"), "month": row["months"][-1], "usd": row["usd"][-1],
                        "usd_first": row["usd"][0], "month_first": row["months"][0]}
    return out


def source(book):
    release = _doc(book).get("release") or {}
    return {"publisher": PUBLISHER, "document": DOCUMENT, "page": PAGE, "release": release.get("link"), "read_from": release.get("read_from"),
            "licence": (_doc(book).get("publisher") or {}).get("licence")}


def brief(book):
    """The block an engine carries in its own document: the figures, their month and ages, the source - or the reason there is none."""
    if not (book or {}).get("ok"):
        return {"ok": False, "why": (book or {}).get("why") or "no reading"}
    doc = _doc(book)
    return {"ok": True, "month": book["month"], "months_behind": book.get("months_behind"), "stale": book.get("stale"), "checked_days_ago": book.get("age_days"),
            "exports": exports(book), "imports": doc.get("imports") or {}, "balance_usd_bn": (doc.get("balance") or {}).get("usd_bn"),
            "chips": chips(book), "memory_prices": memory_prices(book), "source": source(book)}


def headline(book):
    if not (book or {}).get("ok"):
        return "Korea's trade: %s" % ((book or {}).get("why") or "no reading")
    return str(_doc(book).get("headline") or "")
