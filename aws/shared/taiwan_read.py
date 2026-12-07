"""taiwan_read - the one reader of the Taiwan monthly-sales reading for engines.

justhodl-taiwan-revenue banks what every Taiwan-listed company files each month (its operating revenue, by the 10th of
the following month) and publishes one reading: data/taiwan-revenue.json. The 54 companies of the computing hardware
chain (foundry, chip design, memory, packaging, boards, server makers, power and cooling ...) are in it by name, in
twelve groups. An engine takes what it needs from here instead of reading the document's shape itself.

Nothing here asks a provider: a bank is the one that asks. Nothing here raises: an engine without the reading goes on
without it and says so (`load()["ok"] is False`, with the reason).

    book = taiwan_read.load(s3)                     # once a run
    taiwan_read.brief(book)                         # the block an engine puts in its own document
    taiwan_read.roles(book, ["Foundry", "Memory"])  # one figure for several groups together, with each group's own
    taiwan_read.company(book, "TSM")                # one company, by its Taiwan code or its US-listed ticker
    taiwan_read.filing(book)                        # the month still being filed: who has reported so far

Revenue is in thousand New Taiwan dollars in the reading; `bn()` gives NT$ billions. Year-on-year figures are percent.
"""
from datetime import date, datetime, timezone
import json

VERSION = "1.0.0"
BUCKET = "justhodl-dashboard-live"
DOCUMENT = "data/taiwan-revenue.json"
STALE_DAYS = 5                  # the reading is rebuilt every day; one older than this is not used
PAGE = "/taiwan-revenue.html"
KEEP = ("code", "name", "role", "us_listed", "month", "revenue", "yoy", "mom", "yoy_3m", "quickening", "record")


def _day(text):
    try:
        return date.fromisoformat(str(text)[:10])
    except ValueError:
        return None


def _num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def bn(thousands):
    """Thousand NT$ -> NT$ billions."""
    v = _num(thousands)
    return None if v is None else round(v / 1e6, 2)


def parse(raw, today=None):
    try:
        doc = json.loads(raw) if isinstance(raw, (bytes, bytearray, str)) else raw
    except (ValueError, TypeError) as exc:
        return {"ok": False, "why": "the reading could not be read: %s" % type(exc).__name__}
    if not isinstance(doc, dict) or doc.get("schema") != "taiwan-revenue.v1":
        return {"ok": False, "why": "the document is not the Taiwan monthly-sales reading"}
    if doc.get("ok") is False or not doc.get("month") or not isinstance(doc.get("chain"), dict):
        return {"ok": False, "why": doc.get("why") or "the reading holds no whole month"}
    made = _day(doc.get("generated_at"))
    today = today or datetime.now(timezone.utc).date()
    age = None if made is None else (today - made).days
    if age is None or age > STALE_DAYS or age < -1:
        return {"ok": False, "why": "the reading is of %s, %s days from today: not used" % (str(doc.get("generated_at"))[:10], age)}
    return {"ok": True, "why": None, "month": doc["month"], "generated_at": doc.get("generated_at"), "age_days": age, "doc": doc}


def load(s3, bucket=BUCKET, today=None):
    """The book, or {"ok": False, "why": ...} - never an exception."""
    try:
        raw = s3.get_object(Bucket=bucket, Key=DOCUMENT)["Body"].read()
    except Exception as exc:  # noqa: BLE001 - an engine goes on without the reading
        return {"ok": False, "why": "the Taiwan reading was not there: %s" % type(exc).__name__}
    return parse(raw, today)


def _chain(book):
    return ((book or {}).get("doc") or {}).get("chain") or {}


def _slim(c):
    out = {k: c.get(k) for k in KEEP if k in c}
    out["revenue_twd_bn"] = bn(c.get("revenue"))
    return out


def companies(book):
    """Every chain company's newest month, without its long series."""
    return [_slim(c) for c in _chain(book).get("companies") or [] if isinstance(c, dict)]


def company(book, code_or_ticker):
    want = str(code_or_ticker or "").strip().upper()
    for c in companies(book):
        if want and want in (str(c.get("code") or "").upper(), str(c.get("us_listed") or "").upper()):
            return c
    return None


def us_listed(book):
    """{US ticker: that company's reading} for the few chain companies with a US-listed receipt."""
    return {c["us_listed"]: c for c in companies(book) if c.get("us_listed")}


def trend(reading):
    """One word for where a group's growth is heading: its last three months against the three before."""
    q = _num((reading or {}).get("quickening"))
    if q is None:
        return None
    return "quickening" if q >= 2.0 else "slowing" if q <= -2.0 else "steady"


def pulse(book):
    """The whole chain in one row."""
    chain = _chain(book)
    whole, beat = chain.get("all") or {}, chain.get("pulse") or {}
    if not whole:
        return None
    out = {"month": (book or {}).get("month"), "companies": whole.get("companies"), "revenue_twd_bn": bn(whole.get("revenue")), "yoy": whole.get("yoy"),
           "yoy_3m": whole.get("yoy_3m"), "quickening": whole.get("quickening"), "growing_pct": whole.get("growing_pct"),
           "growing": beat.get("growing"), "at_record": beat.get("at_record"), "median_yoy": beat.get("median_yoy"),
           "median_yoy_3_months_ago": beat.get("median_yoy_3_months_ago")}
    out["trend"] = trend(out)
    return out


def groups(book):
    """The twelve groups, each with its own figures, in the reading's order."""
    out = []
    for g in _chain(book).get("groups") or []:
        if isinstance(g, dict) and g.get("role"):
            row = {"role": g["role"], "companies": g.get("companies"), "revenue_twd_bn": bn(g.get("revenue")), "yoy": g.get("yoy"), "yoy_3m": g.get("yoy_3m"),
                   "quickening": g.get("quickening"), "growing_pct": g.get("growing_pct")}
            row["trend"] = trend(row)
            out.append(row)
    return out


def roles(book, names, leaders=3):
    """Several groups read together for the reading's whole month: the groups' revenue summed against the same groups a
    year before. (The groups' own figures are used, not the companies' newest rows: a company that has already filed
    the next month would otherwise be counted on a different month from its neighbours.)"""
    names = list(names or [])
    own = [g for g in groups(book) if g["role"] in names]
    if not own:
        return None
    now = before = 0.0
    for g in own:
        rev, yoy = _num(g.get("revenue_twd_bn")), _num(g.get("yoy"))
        if rev is None or yoy is None or yoy <= -100.0:
            continue
        now += rev
        before += rev / (1.0 + yoy / 100.0)
    rows = [c for c in companies(book) if c.get("role") in names]
    top = sorted(rows, key=lambda c: -(_num(c.get("revenue")) or 0))[:leaders]
    return {"month": (book or {}).get("month"), "roles": [g["role"] for g in own], "companies": sum(g.get("companies") or 0 for g in own),
            "revenue_twd_bn": round(now, 2), "yoy": round(100.0 * (now / before - 1.0), 2) if before > 0 else None,
            "trend": own[0]["trend"] if len(own) == 1 else None, "by_role": own,
            "largest": [{"name": c.get("name"), "code": c.get("code"), "us_listed": c.get("us_listed"), "month": c.get("month"), "yoy": c.get("yoy"),
                         "record": c.get("record")} for c in top]}


def filing(book):
    """The month still being filed: how many have reported, and the chain companies among them."""
    part = ((book or {}).get("doc") or {}).get("in_progress")
    if not isinstance(part, dict) or not part.get("month"):
        return None
    rows = [c for c in part.get("chain") or [] if isinstance(c, dict)]
    now = before = 0.0
    for c in rows:
        rev, yoy = _num(c.get("revenue")), _num(c.get("yoy"))
        if rev is not None and yoy is not None and yoy > -100.0:
            now += rev
            before += rev / (1.0 + yoy / 100.0)
    return {"month": part["month"], "filed": part.get("filed"), "expected": part.get("expected"), "chain_filed": part.get("chain_filed"),
            "chain_yoy_so_far": round(100.0 * (now / before - 1.0), 2) if before > 0 else None,
            "chain": [{"name": c.get("name"), "code": c.get("code"), "role": c.get("role"), "yoy": c.get("yoy"), "first_seen": c.get("first_seen")} for c in rows],
            "note": "early filers only; the month is whole after the 10th of the next one"}


def source(book):
    doc = (book or {}).get("doc") or {}
    return {"reader": "taiwan_read %s" % VERSION, "bank": "justhodl-taiwan-revenue", "ok": bool((book or {}).get("ok")), "why": (book or {}).get("why"),
            "document": DOCUMENT, "page": PAGE, "generated_at": (book or {}).get("generated_at"), "publisher": (doc.get("source") or {}).get("name"),
            "licence": (doc.get("source") or {}).get("licence"), "unit": "NT$ billions; year on year in percent"}


def brief(book, top=8):
    """The block an engine puts in its own document: the chain, its groups, the largest companies, the month being filed."""
    out = {"ok": bool((book or {}).get("ok")), "source": source(book)}
    if not out["ok"]:
        out["why"] = (book or {}).get("why")
        return out
    names = sorted(companies(book), key=lambda c: -(_num(c.get("revenue")) or 0))
    out.update(month=book["month"], chain=pulse(book), groups=groups(book), largest=names[:top], us_listed=us_listed(book), being_filed=filing(book))
    return out


def headline(book):
    """One sentence, or None."""
    p = pulse(book) if (book or {}).get("ok") else None
    if not p or p.get("yoy") is None:
        return None
    return "Taiwan's hardware chain billed NT$%sbn in %s, %+.1f%% on the year (%s of %s companies growing%s)." % (
        format(p["revenue_twd_bn"], ",.0f") if p.get("revenue_twd_bn") is not None else "?", p["month"], p["yoy"], p.get("growing"), p.get("companies"),
        ", growth %s" % p["trend"] if p.get("trend") else "")
