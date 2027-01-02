"""al_run - reads what al_build needs and writes the two documents of the Treasury auctions page.

  data/auction-lab.json          the page: the day's sales, every maturity now, tops and crises, the test, what is next
  data/auction-lab/history.json  every sale since October 1979 in columns (maturity chart, map, amounts sold)
  data/market-events.json        the shared dated list of tops, crashes and funding scares (aws/shared/market_events.py)
  auction-lab-bank/v1/           private: S&P 500 closes since 1970, and the sales before 2001, which never change (put there by ops 17302)

Called by the desk once its own packet is out; a failure here never touches the desk."""
import gzip
import json
import time
import urllib.request

import al_build as BD
import al_rows as A
import market_events

DOC, HIST, EVENTS = "data/auction-lab.json", "data/auction-lab/history.json", "data/market-events.json"
EARLY, SPX = "auction-lab-bank/v1/early.json.gz", "auction-lab-bank/v1/spx.json.gz"
IC_BANK = "data/treasury-buyers/investor-class-bank.json"
YAHOO = "https://query1.finance.yahoo.com/v8/finance/chart/%5EGSPC?interval=1d&period1={}&period2={}"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
CLASSES = ("fed", "banks", "individuals", "dealers", "pension_insurance", "investment_funds", "foreign", "other")


def read(s3, bucket, key):
    b = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def write(s3, bucket, key, doc, public=True):
    body = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentType": "application/json", "ContentEncoding": "gzip", "CacheControl": "max-age=300"} if public else {"ContentType": "application/gzip"}
    s3.put_object(Bucket=bucket, Key=key, Body=body, **kw)
    return len(body)


def yahoo(p1, p2, get=None):
    """S&P 500 closes by New York date. A bar on a weekend or a second bar for one day is no daily close and is refused"""
    if get is None:
        def get(url):
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=30) as x:
                return json.loads(x.read())
    res = get(YAHOO.format(int(p1), int(p2)))["chart"]["result"][0]
    off, out = res["meta"].get("gmtoffset") or -18000, {}
    bars = list(zip(res["timestamp"], res["indicators"]["quote"][0]["close"]))
    for i, (t, c) in enumerate(bars):
        if c is None:
            continue
        g = time.gmtime(t + off)
        d = time.strftime("%Y-%m-%d", g)
        if g.tm_wday > 4 or (d in out and i < len(bars) - 1):  # only the live bar of today may come twice
            raise ValueError("Yahoo sent a bar that is no trading day: %s" % d)
        out[d] = round(c, 2)
    return out


def closed(rows, now):
    """without the day that is still trading: the engine runs at 2:30 PM New York time, and a price at that hour is no close"""
    g = time.gmtime(now)
    today = time.strftime("%Y-%m-%d", g)
    return [[d, c] for d, c in rows if d < today or (d == today and (g.tm_hour, g.tm_min) >= (21, 10))]


def spx(s3, bucket, now, notes, get=None):
    try:
        bank = closed(read(s3, bucket, SPX)["rows"], now)
    except Exception as ex:  # noqa: BLE001
        if "NoSuchKey" not in type(ex).__name__ + str(ex):
            raise
        bank = closed(sorted(yahoo(0, now, get).items()), now)                  # the first run fills the bank once
        write(s3, bucket, SPX, {"rows": bank}, public=False)
        return bank
    rows = {d: c for d, c in bank}
    try:
        new = dict(closed(yahoo(now - 45 * 86400, now, get).items(), now))
        same = [d for d in new if d in rows and d != max(rows)]
        if len(same) >= 5 and all(abs(new[d] / rows[d] - 1) < 0.002 for d in same):
            rows.update(new)
            if len(rows) != len(bank) or new.get(bank[-1][0]) != bank[-1][1]:
                write(s3, bucket, SPX, {"rows": sorted(rows.items())}, public=False)
        else:
            notes.append("S&P 500: the newest closes do not match the ones kept, so the kept ones are used")
    except Exception as ex:  # noqa: BLE001 - a day without Yahoo costs a day of closes, not the page
        notes.append("S&P 500 closes not refreshed: %s" % str(ex)[:120])
    return sorted(rows.items())


def investor_months(early, bank):
    """Treasury's monthly allotments by kind of investor: 2000 to September 2009 from its older workbooks, then the bank
    justhodl-treasury-buyers keeps from the newer ones"""
    out = {}
    hist = (bank or {}).get("history") or {}
    for g, key in (("notes", "coupons"), ("all", "all")):
        old = [x for x in (early or {}).get(g) or [] if x[0] <= "2009-09"]
        new = [[x["m"], x["issued"], {k: x["issued"] * (x.get(k) or 0.0) / 100.0 for k in CLASSES}] for x in hist.get(key) or [] if x["m"] > "2009-09" and x.get("issued")]
        out[g] = old + new
    return out if any(out.values()) else None


def run(s3, bucket, today, records, raw_rows, calendar, analyzed, buybacks, par_rows, fred, legacy, now=None, get=None):
    """records: the desk's canonical rows since 1996 (those before early["until"] come from the bank, whole); raw_rows: Treasury's own newest results; fred(id) -> {day: value}"""
    t0, now, notes = time.time(), now or time.time(), []
    early = read(s3, bucket, EARLY)
    real = dict(early.get("real") or {})
    for ten, sid in (("5Y", "DFII5"), ("10Y", "DFII10"), ("20Y", "DFII20"), ("30Y", "DFII30")):
        for d, v in (fred(sid) or {}).items():
            real.setdefault(d, {})[ten] = v
    rows = list(early["rows"]) + [q for q in A.rows([r for r in records if (r.get("auction_date") or "") <= today], par_rows, real) if q["d"] >= early["until"]]
    have = {(q["d"], q.get("cusip")) for q in rows}                   # the full bank lacks 42 sales of 2023
    rows = sorted(rows + [q for q in early.get("fill") or [] if (q["d"], q.get("cusip")) not in have], key=lambda q: q["d"])
    nfci = sorted((fred("NFCI") or {}).items())
    if len(nfci) < 2000 or nfci[0][0] > "1975":
        raise ValueError("the money index came short: %d weeks" % len(nfci))
    raws = {}
    for r in raw_rows:
        q = legacy(r)
        raws[(str(q.get("auctionDate"))[:10], q.get("cusip"))] = q
    grades = {(a["auction_date"], a.get("cusip")): a.get("grade") for a in analyzed if a.get("grade") in ("A", "B", "C", "D", "F")}
    try:
        ic = investor_months(early.get("ic"), read(s3, bucket, IC_BANK))
    except Exception as ex:  # noqa: BLE001
        ic = None
        notes.append("who bought: %s" % str(ex)[:100])
    doc = BD.lab(rows, spx(s3, bucket, now, notes, get), nfci, raws, grades, calendar, buybacks, ic, today, cash=[(d, v) for d, v in ((d, A.num(par_rows[d].get("3M"))) for d in sorted(par_rows)) if v is not None])
    doc.update(engine="justhodl-auction-desk", generated_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)), notes=notes)
    if doc["record"]["n"] < 11000 or not doc["days"] or not doc["events"]:
        raise ValueError("the record came short: %s" % doc["record"])
    size = write(s3, bucket, HIST, dict(BD.history(rows), as_of=today)), write(s3, bucket, DOC, doc), write(s3, bucket, EVENTS, market_events.document(doc["events"], today))
    return {"rows": len(rows), "last": doc["record"]["last"], "bytes": size, "seconds": round(time.time() - t0, 1), "notes": notes, "says": doc["says"]}
