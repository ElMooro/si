"""china_money_read - the one reader of the China money and credit reading for engines.

justhodl-china-money banks the People's Bank of China's own monthly tables (Money Supply; Aggregate Financing to the
Real Economy, flow and stock) and publishes one reading: data/china-money.json. An engine takes what it needs from
here instead of reading the document's shape itself.

Nothing here asks a provider: a bank is the one that asks. Nothing here raises: an engine without the reading goes on
without it and says so (`load()["ok"] is False`, with the reason).

    book = china_money_read.load(s3)            # once a run
    china_money_read.brief(book)                # the block an engine puts in its own document
    china_money_read.headline(book)             # one sentence
    china_money_read.growth(book, "m2")         # one figure: percent on the year, or None
    china_money_read.acceleration(book)         # money growth now less a year ago, the average of M1 and M2, in points

Money and financing are in trillion yuan, growth in percent on the year, the impulse in percentage points. Two ages
matter and both are told: how long ago the bank last checked (a reading older than STALE_DAYS is not used), and how
many months behind today the newest published month is (the bank publishes a month about the 10th to the 15th of the
next; the reading itself says when that has become stale).
"""
from datetime import date, datetime, timezone
import json

VERSION = "1.0.0"
BUCKET = "justhodl-dashboard-live"
DOCUMENT = "data/china-money.json"
SCHEMA = "china-money.v1"
STALE_DAYS = 5                  # the reading is rebuilt every day; one older than this is not used
PAGE = "/china-money.html"
MONEY = ("m2", "m1", "m0")
PUBLISHER = "The People's Bank of China (its monthly statistics tables), banked by justhodl-china-money"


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
        return {"ok": False, "why": "the document is not the China money and credit reading"}
    if doc.get("ok") is not True or not doc.get("month") or not isinstance(doc.get("money"), dict) or not isinstance(doc.get("financing"), dict):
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
        return {"ok": False, "why": "the China money reading was not there: %s" % type(exc).__name__}
    return parse(raw, today)


def _doc(book):
    return (book or {}).get("doc") or {}


def growth(book, aggregate="m2"):
    """A money aggregate's growth on the year, percent; None when the reading has none."""
    return _num(((_doc(book).get("money") or {}).get(aggregate) or {}).get("yoy_pct"))


def acceleration(book):
    """Money growth now less money growth a year ago, in points: each of M1 and M2 that has both, and their average.
    The measure the China liquidity engine's older rule called its credit-impulse proxy; it is NOT the credit impulse."""
    parts = {}
    for k in ("m1", "m2"):
        box = (_doc(book).get("money") or {}).get(k) or {}
        now, then = _num(box.get("yoy_pct")), _num(box.get("yoy_pct_12m_ago"))
        if now is not None and then is not None:
            parts[k] = round(now - then, 2)
    return {"m1_pp": parts.get("m1"), "m2_pp": parts.get("m2"), "average_pp": round(sum(parts.values()) / len(parts), 2) if parts else None,
            "is_credit_impulse": False}


def source(book):
    """What a document says about where its China money figures come from."""
    doc = _doc(book)
    return {"reader": "china_money_read %s" % VERSION, "bank": "justhodl-china-money", "publisher": PUBLISHER, "document": DOCUMENT, "page": PAGE,
            "ok": bool((book or {}).get("ok")), "why": (book or {}).get("why"), "month": doc.get("month"), "generated_at": doc.get("generated_at"),
            "months_behind": doc.get("months_behind"), "stale": bool(doc.get("stale")) if doc else None}


def brief(book):
    """The block an engine puts in its own document: the newest month's figures, each with what it is."""
    out = {"ok": bool((book or {}).get("ok")), "why": (book or {}).get("why"), "source": source(book)}
    if not out["ok"]:
        return out
    doc = _doc(book)
    money, fin, imp = doc.get("money") or {}, doc.get("financing") or {}, doc.get("credit_impulse") or {}
    out.update({
        "month": doc["month"], "months_behind": doc.get("months_behind"), "stale": bool(doc.get("stale")), "seen_on_or_before": doc.get("seen_on_or_before"),
        "money": {k: {"yoy_pct": _num((money.get(k) or {}).get("yoy_pct")), "yoy_pct_3m_ago": _num((money.get(k) or {}).get("yoy_pct_3m_ago")),
                      "yoy_pct_12m_ago": _num((money.get(k) or {}).get("yoy_pct_12m_ago")), "level_trn": _num((money.get(k) or {}).get("level_trn")),
                      "trend": (money.get(k) or {}).get("trend")} for k in MONEY},
        "m1_less_m2_pp": _num(doc.get("m1_less_m2_pp")),
        "money_growth_acceleration": acceleration(book),
        "financing": {k: (fin.get(k) if k == "trend" else _num(fin.get(k))) for k in (
            "stock_trn", "stock_yoy_pct", "stock_yoy_pct_3m_ago", "stock_yoy_pct_12m_ago", "trend", "flow_month_trn", "flow_12m_trn", "flow_12m_yoy_pct",
            "flow_year_to_date_trn", "flow_year_to_date_change_trn", "government_bonds_share_of_12m_flow_pct", "other_than_government_bonds_yoy_pct")},
        "credit_impulse": {"pp": _num(imp.get("pp")), "pp_3m_ago": _num(imp.get("pp_3m_ago")), "pp_12m_ago": _num(imp.get("pp_12m_ago")),
                           "stock_growth_change_12m_pp": _num(imp.get("stock_growth_change_12m_pp")), "definition": imp.get("definition")},
    })
    return out


def headline(book):
    """One sentence, or the reason there is none."""
    if not (book or {}).get("ok"):
        return "No China money reading: %s." % ((book or {}).get("why") or "not read")
    return str(_doc(book).get("headline") or "")
