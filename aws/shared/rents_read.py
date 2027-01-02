"""rents_read - the one reader of the rents and housing reading for engines.

justhodl-rents-housing publishes one reading, data/rents-housing.json: rent in the price index (rent, owners'
equivalent rent, shelter), the bureau's research rent indexes, rental vacancy, the for-sale market (Realtor.com),
home values (Zillow, the housing agency, Case-Shiller) and the mortgage rate. An engine takes what it needs from here
instead of reading the document's shape itself.

Nothing here asks a provider. Nothing here raises: an engine without the reading goes on without it and says so
(`load()["ok"] is False`, with the reason).

    book = rents_read.load(s3)          # once a run
    rents_read.brief(book)              # the block an engine puts in its own document
    rents_read.headline(book)           # one sentence
    rents_read.rent(book)               # rent on the year, percent, or None
    rents_read.credits(book)            # the publishers to name wherever the figures are shown

Growth is percent on the year; a pace is the change over three months at an annual rate. Two publishers ask to be
named where their figures are shown - Realtor.com (with a link to its data library) and Zillow: an engine that puts
the brief in its own document carries `credits` with it.
"""
from datetime import date, datetime, timezone
import json

VERSION = "1.0.0"
BUCKET = "justhodl-dashboard-live"
DOCUMENT = "data/rents-housing.json"
SCHEMA = "rents-housing.v1"
STALE_DAYS = 5                  # the reading is rebuilt every day; one older than this is not used
PAGE = "/rents-housing.html"
INDEXES = ("rent", "oer", "shelter")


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
        return {"ok": False, "why": "the document is not the rents and housing reading"}
    if doc.get("ok") is not True or not doc.get("month") or not isinstance(doc.get("rents"), dict) or not isinstance(doc.get("housing"), dict):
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
        return {"ok": False, "why": "the rents and housing reading was not there: %s" % type(exc).__name__}
    return parse(raw, today)


def _doc(book):
    return (book or {}).get("doc") or {}


def _index(book, key):
    return ((_doc(book).get("rents") or {}).get("price_index") or {}).get(key) or {}


def rent(book, key="rent"):
    """Growth on the year of rent ("rent"), owners' equivalent rent ("oer") or shelter ("shelter"); None without it."""
    return _num(_index(book, key).get("yoy_pct"))


def credits(book):
    """The publishers behind the reading: [{name, credit, link}] - to be shown wherever its figures are."""
    return [{"name": s.get("name"), "credit": s.get("credit"), "link": s.get("link")} for s in _doc(book).get("sources") or [] if isinstance(s, dict)]


def source(book):
    doc = _doc(book)
    return {"reader": "rents_read %s" % VERSION, "engine": "justhodl-rents-housing", "document": DOCUMENT, "page": PAGE, "ok": bool((book or {}).get("ok")),
            "why": (book or {}).get("why"), "month": doc.get("month"), "generated_at": doc.get("generated_at"), "months_behind": doc.get("months_behind"),
            "stale": bool(doc.get("stale")) if doc else None}


def brief(book):
    """The block an engine puts in its own document: the newest figures, each under its own name, with the credits."""
    out = {"ok": bool((book or {}).get("ok")), "why": (book or {}).get("why"), "source": source(book)}
    if not out["ok"]:
        return out
    doc = _doc(book)
    rents, housing = doc.get("rents") or {}, doc.get("housing") or {}
    research, vacancy = rents.get("research") or {}, rents.get("vacancy") or {}
    listings, values, mortgage = housing.get("listings") or {}, housing.get("values") or {}, housing.get("mortgage_rate") or {}
    out.update({
        "month": doc["month"], "months_behind": doc.get("months_behind"), "stale": bool(doc.get("stale")),
        "price_index": {k: {"month": _index(book, k).get("month"), "yoy_pct": _num(_index(book, k).get("yoy_pct")), "yoy_pct_12m_ago": _num(_index(book, k).get("yoy_pct_12m_ago")),
                            "pace_3m_pct": _num(_index(book, k).get("pace_3m_pct")), "pace_6m_pct": _num(_index(book, k).get("pace_6m_pct")), "trend": _index(book, k).get("trend"),
                            "bridged": bool(_index(book, k).get("bridged"))} for k in INDEXES},
        "shelter_less_all_items_pp": _num(rents.get("shelter_less_all_items_pp")),
        "research": None if not research else {"quarter": research.get("quarter"), "new_tenant_yoy_pct": _num((research.get("new_tenant") or {}).get("yoy_pct")),
                                               "all_tenant_yoy_pct": _num((research.get("all_tenant") or {}).get("yoy_pct")), "stale": bool(research.get("stale"))},
        "vacancy": None if not vacancy else {"quarter": vacancy.get("quarter"), "rental_pct": _num(vacancy.get("rental_pct")), "change_pp": _num(vacancy.get("change_pp"))},
        "for_sale": {"month": (listings.get("active") or {}).get("month"), "active_yoy_pct": _num((listings.get("active") or {}).get("yoy_pct")),
                     "new_yoy_pct": _num((listings.get("new") or {}).get("yoy_pct")), "pending_yoy_pct": _num((listings.get("pending") or {}).get("yoy_pct")),
                     "price_cut_share_pct": _num((listings.get("price_cuts") or {}).get("share_pct")), "price_cut_share_change_pp": _num((listings.get("price_cuts") or {}).get("change_pp")),
                     "days_on_market": _num((listings.get("days_on_market") or {}).get("days")), "asking_price_yoy_pct": _num((listings.get("asking_price") or {}).get("yoy_pct"))},
        "home_values": {k: {"month": (values.get(k) or {}).get("month"), "yoy_pct": _num((values.get(k) or {}).get("yoy_pct")), "trend": (values.get(k) or {}).get("trend")}
                        for k in ("zillow", "fhfa", "case_shiller") if values.get(k)},
        "mortgage_rate": None if not mortgage else {"week": mortgage.get("week"), "pct": _num(mortgage.get("pct")), "change_52w_pp": _num(mortgage.get("change_52w_pp"))},
        "credits": credits(book),
    })
    return out


def headline(book):
    """One sentence, or the reason there is none."""
    if not (book or {}).get("ok"):
        return "No rents and housing reading: %s." % ((book or {}).get("why") or "not read")
    return str(_doc(book).get("headline") or "")
