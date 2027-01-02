"""sharadar_breadth - S&P 500 market breadth since 1998, counted from Khalid's private Sharadar bank (survivorship-free).

Khalid, 2026-12-28: "keep working on adding proven trend reversal detection tools and top tools and bottom tools to my system
that it doesnt have". Breadth is the classic family of those tools (StockCharts' market indicators: advance-decline line,
McClellan oscillator and summation index, percent above the 50 and 200-day averages, new 52-week highs and lows, Arms index),
and the chart had none of it before 2021.

For every trading day, over the S&P 500 members OF THAT DAY (members that later left are counted while they were in):
  n      members with a price that day and the day before
  adv    members that closed up        dec   members that closed down
  upv    dollar volume of the up members, $ millions        dnv   the same for the down members
  a50    members above their own 50-day average (n50 = members with 50 days of prices)
  a200   members above their own 200-day average (n200 likewise)
  nh     members at a new 52-week closing high               nl    at a new 52-week closing low
Prices are Sharadar's split- and dividend-adjusted closes. Only these daily COUNTS leave the private bank (no price, no row,
no name of Sharadar's), into data/sp500-breadth.json behind the site's sign-in. Old day files take a later split only at
the monthly history reload, so a stock that split since then can count as a faller for a day; one member in 500.

The history up to 2026-12-24 was counted on a runner (ops 19105, 2,044 s); justhodl-sharadar-bank adds each new day by reading
the 260 day files before it, so its 50 and 200-day averages and 52-week highs and lows see the same window."""
from __future__ import annotations

import gzip
import json
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor

import sharadar_bank as B

DOC = "data/sp500-breadth.json"
COLS = ["day", "n", "adv", "dec", "upv", "dnv", "a50", "n50", "a200", "n200", "nh", "nl"]
LOOKBACK = 260
VERSION = "1.0.0"
NOTE = ("JustHodl's count over the S&P 500 members of each day, from Khalid's Sharadar history (personal use): daily counts "
        "only, no licensed prices. Members that later left are counted while they were in, so there is no survivor bias.")
# What the study found (ops 19105, run 2026-12-28; rules set before the test, 1998-2010 then checked on 2011-2026 against
# random days of the same count). Shown on the chart beside each pane.
RECORD = {
    "mco_bottom": {"rule": "McClellan oscillator (ratio-adjusted, S&P members) crosses back up through -80",
                   "early": {"n": 35, "m1": 2.04, "m1_any": 0.54, "p1": 0.033, "m3": 4.92, "m3_any": 1.59, "p3": 0.010},
                   "late": {"n": 46, "m1": 2.06, "m1_any": 1.00, "p1": 0.038, "m3": 4.83, "m3_any": 3.04, "p3": 0.032},
                   "verdict": "edge", "caveat": "weaker at -60 and -100, so treat the level as a guide, not a law"},
    "p200_bottom": {"rule": "Share of members above their 200-day average climbs back above 15% after a washout",
                    "early": {"n": 5, "m1": 5.09, "m1_any": 0.54, "p1": 0.016, "m3": 5.55, "m3_any": 1.59, "p3": 0.146},
                    "late": {"n": 5, "m1": 4.68, "m1_any": 1.00, "p1": 0.016, "m3": 8.08, "m3_any": 3.04, "p3": 0.026},
                    "verdict": "edge", "caveat": "only 10 times since 1998, so the size of the edge is uncertain"},
    "none": ["Zweig breadth thrust", "Lowry 90% days", "50-day washout", "new-low climax", "Arms index (TRIN) above 1.5",
             "Hindenburg Omen", "narrow high", "new highs fading", "Titanic syndrome", "Dow theory non-confirmation",
             "VIX complacency", "AAII extremes", "put/call extremes", "margin debt", "three steps and a stumble"],
    "tested": 41,
}


def members_by_day(doc, days):
    """S&P 500 members on each day, walking the changes back from today's list once."""
    cur = set(doc.get("current") or [])
    ch = sorted(doc.get("changes") or [], key=lambda x: x[0], reverse=True)
    out, j = {}, 0
    for d in sorted(days, reverse=True):
        while j < len(ch) and ch[j][0] > d:
            action, t = ch[j][1], ch[j][2]
            if action == "added":
                cur.discard(t)
            elif action == "removed":
                cur.add(t)
            j += 1
        out[d] = frozenset(cur)
    return out


def count(day_docs, members):
    """day_docs: [(day, {ticker: [o, h, l, c, v, closeadj, closeunadj]})] in order. Returns one row per day (COLS)."""
    hist, s50, s200, prev, rows = {}, {}, {}, {}, []
    for d, doc in day_docs:
        if doc is None:
            rows.append([d] + [None] * (len(COLS) - 1))
            continue
        m = members.get(d) or frozenset()
        c = [0, 0, 0, 0.0, 0.0, 0, 0, 0, 0, 0, 0]
        for t, v in doc.items():
            ca, vol = v[5], v[4]
            if not isinstance(ca, (int, float)) or ca <= 0:
                continue
            q = hist.get(t)
            if q is None:
                q = hist[t] = deque(maxlen=252)
                s50[t] = s200[t] = 0.0
            p = prev.get(t)
            inm = t in m
            vol = vol if isinstance(vol, (int, float)) and vol > 0 else 0
            if inm and p is not None:
                up, dn = ca > p, ca < p
                c[0] += 1
                c[1] += up
                c[2] += dn
                if up:
                    c[3] += vol * ca / 1e6
                elif dn:
                    c[4] += vol * ca / 1e6
            if inm and len(q) >= 251:
                if ca > max(q):
                    c[9] += 1
                elif ca < min(q):
                    c[10] += 1
            if len(q) >= 50:
                s50[t] -= q[-50]
            if len(q) >= 200:
                s200[t] -= q[-200]
            q.append(ca)
            s50[t] += ca
            s200[t] += ca
            if inm:
                if len(q) >= 50:
                    c[6] += 1
                    c[5] += ca > s50[t] / 50
                if len(q) >= 200:
                    c[8] += 1
                    c[7] += ca > s200[t] / 200
            prev[t] = ca
        rows.append([d] + [round(x, 1) if isinstance(x, float) else x for x in c])
    return rows


def bank_days(s3, first="1997-01-01"):
    keys = []
    for y in range(int(first[:4]), time.gmtime().tm_year + 1):
        tok = None
        while True:
            kw = {"Bucket": B.BUCKET, "Prefix": "sharadar-bank/sep/d/%d/" % y}
            if tok:
                kw["ContinuationToken"] = tok
            resp = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in resp.get("Contents") or []]
            if not resp.get("IsTruncated"):
                break
            tok = resp.get("NextContinuationToken")
    return sorted((k.rsplit("/", 1)[1][:10], k) for k in keys if k.endswith(".json.gz"))


def _load(s3, k):
    for attempt in range(4):
        try:
            return json.loads(gzip.decompress(s3.get_object(Bucket=B.BUCKET, Key=k)["Body"].read()))
        except Exception:  # noqa: BLE001
            time.sleep(1 + attempt)
    return None


def write(s3, rows, as_of=None):
    rows = [r for r in rows if r and r[1]]
    doc = {"engine": "justhodl-sharadar-bank", "module": "sharadar_breadth", "version": VERSION,
           "as_of": as_of or time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "note": NOTE, "cols": COLS,
           "first": rows[0][0] if rows else None, "last": rows[-1][0] if rows else None, "record": RECORD, "rows": rows}
    B.put_json(s3, DOC, doc, public=True)
    return doc


def refresh(s3, budget_s=300, from_scratch=False):
    """Add the bank's days after the document's last day. Returns {added, last}. Without the history in place it waits
    (counting 7,000 days from scratch is a runner's job, ops 19105 / 19107), unless from_scratch."""
    t0 = time.time()
    old = B.get_json(s3, DOC, None) or {}
    rows = old.get("rows") or []
    last = rows[-1][0] if rows else None
    if not rows and not from_scratch:
        return {"added": 0, "last": None, "note": "waiting for the history to be put in place"}
    days = bank_days(s3, (last or "1997-12-31")[:4] if last else "1997")
    if last:
        new = [d for d, _ in days if d > last]
        if not new:
            return {"added": 0, "last": last}
        i0 = max(0, [d for d, _ in days].index(new[0]) - LOOKBACK)
        window = days[i0:]
    else:
        window = days
    sp = B.get_json(s3, "sharadar-bank/sp500.json", {}) or {}
    mem = members_by_day(sp, [d for d, _ in window])
    with ThreadPoolExecutor(16) as ex:
        docs = list(ex.map(lambda dk: _load(s3, dk[1]), window))
        if time.time() - t0 > budget_s:
            return {"added": 0, "last": last, "note": "out of time while reading"}
    got = count([(d, doc) for (d, _), doc in zip(window, docs)], mem)
    keep = {r[0]: r for r in rows}
    added = 0
    for r in got:
        if (last is None or r[0] > last) and r[1]:
            keep[r[0]] = r
            added += 1
    out = [keep[k] for k in sorted(keep)]
    write(s3, out)
    return {"added": added, "last": out[-1][0] if out else None}
