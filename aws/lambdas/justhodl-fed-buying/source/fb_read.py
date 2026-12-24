"""Readers for the Fed's Treasury purchases: what the New York Fed publishes, turned into plain rows.  No downloads here."""
import csv
import html
import io
import re
from datetime import date, timedelta

BUCKETS = (("0-1", 1), ("1-3", 3), ("3-7", 7), ("7-10", 10), ("10-20", 20), ("20-30", 99))      # years left at the operation
KINDS = {"bill": "Bills", "coupon": "Notes and bonds", "tips": "TIPS", "frn": "Floating rate notes"}


def num(v):
    try:
        s = str(v).replace(",", "").strip()
        return float(s) if s not in ("", "NA", "None", "null", ".") else None
    except (TypeError, ValueError):
        return None


def iso(us):
    """12/5/2026 or 12/05/26 -> 2026-12-05"""
    m = re.match(r"\s*(\d{1,2})/(\d{1,2})/(\d{2,4})", str(us or ""))
    if not m:
        return None
    y = int(m.group(3))
    try:
        return date(y + 2000 if y < 100 else y, int(m.group(1)), int(m.group(2))).isoformat()
    except ValueError:
        return None


def text(x):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", str(x or "")))).strip()


def auctions(doc):
    """the operations inside an answer of the markets API"""
    return ((doc or {}).get("treasury") or {}).get("auctions") or []


def operation(o):
    """one Treasury purchase or sale with its result, amounts in dollars; None for anything else (agency debt, no result)"""
    t = str(o.get("operationType") or "").lower()
    kind = next((k for k in ("bill", "coupon", "tips", "frn") if k in t), None)
    acc = num(o.get("totalParAmtAccepted"))
    if not kind or "agency" in t or acc is None or str(o.get("auctionStatus") or "").lower() != "results" or not o.get("operationId"):
        return None
    day = str(o.get("operationDate"))[:10]
    out = {"id": o["operationId"], "d": day, "s": str(o.get("settlementDate") or day)[:10], "k": kind,
           "side": -1 if str(o.get("operationDirection") or "P").upper() == "S" else 1, "a": acc, "b": num(o.get("totalParAmtSubmitted")),
           "lo": str(o.get("maturityRangeStart") or "")[:10], "hi": str(o.get("maturityRangeEnd") or "")[:10], "t": str(o.get("closeTime") or "")[:5]}
    if re.search(r"reserve\s+manag", str(o.get("note") or ""), re.I):
        out["rmp"] = 1
    return out


def security(x, day):
    """[cusip, kind of security, coupon, date due] from the New York Fed's own line, e.g. 'T 4.250 11/15/34'"""
    m = re.match(r"\s*([A-Z]+)\s+(?:(-?[\d.]+)\s+)?(\d{2})/(\d{2})/(\d{2})", str(x.get("securityDescription") or ""))
    if not m:
        return None
    y = int(m.group(5)) + 2000
    due = "%04d-%s-%s" % (y, m.group(3), m.group(4))
    if due < day:                                                  # a two-digit year can only lie ahead
        due = "%04d%s" % (y + 100, due[4:])
    return [x.get("cusip"), m.group(1), num(m.group(2)), due]


def items(o):
    """what an operation bought or sold: [[cusip, type, coupon, date due, dollars]], largest first"""
    day, out = str(o.get("operationDate"))[:10], []
    for x in o.get("details") or []:
        amt, s = num(x.get("parAmountAccepted")), security(x, day)
        if s and amt:
            out.append(s + [amt])
    return sorted(out, key=lambda r: (-r[4], r[3]))


def years_left(day, due):
    return (date.fromisoformat(due) - date.fromisoformat(day)).days / 365.25


def by_bucket(day, rows):
    """{bucket: dollars} by years left on the day of the operation"""
    out = {}
    for r in rows:
        y = years_left(day, r[3])
        k = next(n for n, top in BUCKETS if y <= top)
        out[k] = out.get(k, 0.0) + r[4]
    return out


def merge(bank, answers):
    """the kept operations with new answers laid over them, by id; an answer with its securities also fills the maturities"""
    out = {r["id"]: r for r in bank or []}
    for o in answers or []:
        r = operation(o)
        if not r:
            continue
        rows = items(o)
        if rows and abs(sum(x[4] for x in rows) - r["a"]) <= max(1e6, 0.001 * r["a"]):
            r["m"] = by_bucket(r["d"], rows)
        elif out.get(r["id"], {}).get("m") and out[r["id"]]["a"] == r["a"]:
            r["m"] = out[r["id"]]["m"]
        out[r["id"]] = r
    return sorted(out.values(), key=lambda r: (r["d"], r["t"], r["id"]))


# ------------------------------------------------------------------------------------------------ the plan
def planned(txt):
    """the amounts in the Desk's own sentence, billions: {reinvest, reserve, buy, small, none}"""
    t, out = text(txt), {}

    def bn(pat):
        m = re.search(pat, t, re.I)
        return float(m.group(1).replace(",", "")) * (0.001 if m.group(2).lower() == "million" else 1.0) if m else None
    amt = r"\$\s*([\d.,]+)\s*(billion|million)"
    if re.search(r"will not conduct any", t, re.I):
        return {"none": True}
    small = bn(r"small value operations of approximately " + amt)
    if small is not None:
        return {"small": small}
    out["reinvest"] = bn(amt + r" in reinvestment purchases")
    out["reserve"] = 0.0 if re.search(r"no reserve management purchases", t, re.I) else bn(amt + r" in reserve management purchases")
    if out["reinvest"] is None and out["reserve"] is None:
        return {"buy": bn(r"approximately " + amt)}
    return {k: v or 0.0 for k, v in out.items()}


def periods(page):
    """the monthly table of the operational details page, newest first: [{from, to, text, plan, whole}]; `whole` is the monthly
    period an entry belongs to when the Desk published it in two halves"""
    out = []
    for r in re.findall(r"<tr[^>]*>(.*?)</tr>", page or "", re.S):
        q = [text(x) for x in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", r, re.S)]
        ds = [iso(x) for x in re.findall(r"\d{1,2}/\d{1,2}/\d{2,4}", q[0])] if len(q) >= 3 else []
        if not ds or None in ds or "Desk" not in q[1]:
            continue
        w = [iso(x) for x in re.findall(r"\d{1,2}/\d{1,2}/\d{2,4}", (re.search(r"monthly period from (.*?)\.(?:\s|$)", q[1]) or [None, ""])[1])]
        out.append({"from": ds[0], "to": ds[-1], "text": q[1], "plan": planned(q[1]), "whole": w if len(w) == 2 and None not in w else None,
                    "next": q[4] if len(q) > 4 else ""})
    return sorted(out, key=lambda p: p["from"], reverse=True)


def schedule(csv_text):
    """the current schedule file, oldest first: [{d, t, s, type, sector, lo, hi, max (dollars), from, to, text}]"""
    out = []
    for r in csv.DictReader(io.StringIO((csv_text or "").lstrip("\ufeff"))):
        d, m = iso(r.get("Operation Date")), re.search(r"\$\s*([\d.,]+)\s*(billion|million)", r.get("Maximum Operation Size") or "", re.I)
        if not d or not m:
            continue
        rng = [iso(x) for x in re.findall(r"\d{1,2}/\d{1,2}/\d{2,4}", r.get("Maturity Range") or "")]
        per = [iso(x) for x in re.findall(r"\d{1,2}/\d{1,2}/\d{2,4}", r.get("Period") or "")]
        out.append({"d": d, "t": text(r.get("Operation Time (ET)")), "s": iso(r.get("Settlement Date")), "type": text(r.get("Operation Type")),
                    "sector": text(r.get("Security Type and Maturity")), "lo": rng[0] if rng else None, "hi": rng[-1] if rng else None,
                    "max": float(m.group(1).replace(",", "")) * (1e9 if m.group(2).lower() == "billion" else 1e6),
                    "from": per[0] if per else None, "to": per[-1] if per else None, "text": text(r.get("Planned Operation Amount"))})
    return sorted(out, key=lambda r: (r["d"], r["t"]))


# ------------------------------------------------------------------------------------------------ holdings
def holdings(doc):
    """(date, [{c, due, k, cpn, par, infl, share}]) of the weekly list of every Treasury the Fed owns, dollars and percent"""
    out, on = [], None
    kinds = {"Bills": "bill", "NotesBonds": "coupon", "TIPS": "tips", "FRNs": "frn", "FRN": "frn"}
    for h in ((doc or {}).get("soma") or {}).get("holdings") or []:
        par, k = num(h.get("parValue")), kinds.get(h.get("securityType"))
        if not par or not k:
            continue
        on = str(h.get("asOfDate"))[:10]
        sh = num(h.get("percentOutstanding"))
        out.append({"c": h.get("cusip"), "due": str(h.get("maturityDate"))[:10], "k": k, "cpn": num(h.get("coupon")), "par": par,
                    "infl": num(h.get("inflationCompensation")) or 0.0, "share": None if sh is None else 100 * sh, "wk": num(h.get("changeFromPriorWeek")) or 0.0})
    return on, out


def soma_weeks(doc):
    """[{d, bills, coupons, tips, infl, frn, total}] of every Wednesday since July 2003, dollars"""
    out = []
    for r in ((doc or {}).get("soma") or {}).get("summary") or []:
        v = {k: num(r.get(f)) or 0.0 for k, f in (("bills", "bills"), ("coupons", "notesbonds"), ("tips", "tips"), ("infl", "tipsInflationCompensation"), ("frn", "frn"))}
        out.append(dict(v, d=str(r.get("asOfDate"))[:10], total=sum(v.values())))
    return sorted(out, key=lambda r: r["d"])


# ------------------------------------------------------------------------------------------------ dates
def bank_holidays(y):
    """days the Federal Reserve Banks are closed: a holiday on a Sunday moves to Monday, one on a Saturday is not moved"""
    def nth(m, wd, n):
        d = date(y, m, 1)
        return d + timedelta(days=(wd - d.weekday()) % 7 + 7 * (n - 1))
    last_mon = max(date(y, 5, d) for d in range(25, 32) if date(y, 5, d).weekday() == 0)
    days = [date(y, 1, 1), nth(1, 0, 3), nth(2, 0, 3), last_mon, date(y, 6, 19), date(y, 7, 4), nth(9, 0, 1), nth(10, 0, 2), date(y, 11, 11), nth(11, 3, 4), date(y, 12, 25)]
    return {d + timedelta(days=1) if d.weekday() == 6 else d for d in days}


def business_day(y, m, n):
    """the n-th business day of a month"""
    d, k, off = date(y, m, 1), 0, bank_holidays(y)
    while True:
        if d.weekday() < 5 and d not in off:
            k += 1
            if k == n:
                return d.isoformat()
        d += timedelta(days=1)


def next_release(after):
    """the first ninth business day after `after` (the Desk: "on or around the ninth business day of the month")"""
    y, m = int(after[:4]), int(after[5:7])
    while True:
        d = business_day(y, m, 9)
        if d > after:
            return d
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
