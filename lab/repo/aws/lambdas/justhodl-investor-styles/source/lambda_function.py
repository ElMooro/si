"""justhodl-investor-styles - what the published rules of thirteen famous investors would buy, hold and sell today, and why.

Khalid, 2026-12-24: "build an engine that would pick stocks and etfs and different assets classes and allocations based on different
famous investors style such as soros, livermore, wyckoff, buffett, druckenmiller, burry and add the ones you see necessary and make sure
the engine explained why these stocks and etfs were picked based on the investor style".

Once a day, after the market's closes are banked: reads the system's own daily closes, the companies' own SEC filings, the factor book's
names and sectors, the fund and coin banks and FRED; moves each book forward by the days it has not seen; writes what was decided to a
ledger that is never rewritten.  The test on the past (scripts/investor_styles_test.py) runs the same is_sim and is_styles.
Writes data/investor-styles.json and data/investor-styles/trades.json.  The books stay private under investor-styles-bank/v1/.
Starts nothing, asks no paid source, logs no signal."""
try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import gzip
import json
import os
import threading
import time
from array import array
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import is_facts as X
import is_lines as L
import is_live as V
import is_sim as M
import is_world as W
from is_series import Series, breakouts, pivots, strengths
from is_styles import STYLES

ENGINE, VERSION = "justhodl-investor-styles", "1.0.3"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BANK, DOC, TRADES, RECORD = "investor-styles-bank/v1/", "data/investor-styles.json", "data/investor-styles/trades.json", "data/investor-styles/record.json"
EOD, SEC, FOLLOWED = "data/warm/polygon-full/eod/%s.json.gz", "data/warm/fundamentals-history/t/%s.json.gz", "data/institutions/followed"
SEED_FROM, SIZE = "2022-12-30", 1500
DAYS_FROM = "2019-01-01"
_tls = threading.local()


def client():
    import boto3
    from botocore.config import Config
    c = getattr(_tls, "c", None)
    if c is None or getattr(_tls, "pid", None) != os.getpid():
        c = _tls.c = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=4, retries={"max_attempts": 4, "mode": "standard"}))
        _tls.pid = os.getpid()
    return c


def get_json(key):
    try:
        b = client().get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except Exception as ex:  # noqa: BLE001
        if "NoSuchKey" in repr(ex) or "404" in repr(ex):
            return None
        raise


def put_json(key, doc, public=True, once=False):
    b = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentType": "application/json" if public else "application/gzip", "CacheControl": "max-age=300"}
    if public:
        kw["ContentEncoding"] = "gzip"
    if once:
        kw["IfNoneMatch"] = "*"                                    # a day's ledger is written once
    client().put_object(Bucket=BUCKET, Key=key, Body=b, **kw)
    return len(b)


def bars(t):
    """[[day, high, low, close, volume]] on today's share count from the bank of daily closes"""
    from polygon_bankfirst import _row_date, _today_count
    d = get_json(EOD % t)
    if not d:
        return []
    out = []
    for r in _today_count(d):                                      # t, o, h, l, c, v, vw, n
        if r[4]:
            out.append([_row_date(r[0]).isoformat(), r[2] or r[4], r[3] or r[4], r[4], r[5] or 0])
    return out


def next_open(day):
    from flow_calendar import is_open
    d = date.fromisoformat(day) + timedelta(days=1)
    while not is_open(d):
        d += timedelta(days=1)
    return d.isoformat()


def total_return(c, days, i0, paid):
    """closes with dividends: the last known yearly dividend spread evenly over the market's days"""
    a = array("f", c)
    known = [k for k, _ in paid]
    for k in range(len(c) - 1, 0, -1):
        j = bisect_right(known, days[i0 + k]) - 1
        dps = paid[j][1] if j >= 0 else 0.0
        a[k - 1] = a[k] / (c[k] / c[k - 1] + min(0.15, max(0.0, dps / c[k])) / 252)
    return a


def at_day(known, day):
    """the newest value known before the day"""
    j = bisect_right([k for k, _ in known], day) - 1
    return known[j][1] if j >= 0 else None


def company(t, cx):
    """one company: closes, filings, market values at the month ends wanted, its rows and events. None when it cannot be used."""
    rows = bars(t)
    if not rows:
        return None
    ix, days, last = cx["ix"], cx["days"], len(cx["days"]) - 1
    rows = [r for r in rows if r[0] in ix]
    if len(rows) < 60:
        return None
    i0, end = ix[rows[0][0]], ix[rows[-1][0]]
    stop = last if last - end < 5 else end                         # a name that missed a few days still trades; five in a row and it has left
    n = stop - i0 + 1
    h, lo, c, v = (array("f", bytes(4 * n)) for _ in range(4))
    k, seen = -1, i0 - 1
    by = {ix[r[0]] - i0: r for r in rows}
    for k in range(n):
        r = by.get(k)
        if r:
            h[k], lo[k], c[k], v[k] = r[1], r[2], r[3], r[4]
        else:
            h[k] = lo[k] = c[k] = c[k - 1]
    f = get_json(SEC % t) if t in cx["sec"] else None
    Y, Q = X.settle(*X.rows_sec(f), debt_share=(cx["two"].get(t) or {}).get("debt_to_assets")) if f else ([], [])
    paid = sorted((x["known"], x["dps"] or 0.0) for x in Y if x["dps"] is not None)
    s = Series(t, i0, h, lo, c, v, total_return(c, days, i0, paid))
    s.prepare()
    sh = sorted({x["known"]: x.get("out") or x.get("sh") for x in Y + Q if x.get("out") or x.get("sh")}.items())
    now, cap = at_day(sh, days[last]), cx["cap"].get(t)
    caps = {}
    if cap and Y + Q:
        for m in set(cx["months"]) | {m - 60 for m in cx["months"]}:
            j = s.at(cx["ends"][m]) if m >= 0 else None
            if j is None:
                continue
            was = at_day(sh, days[cx["ends"][m]])
            r = was / now if was and now else 1.0
            caps[m] = cap * c[j] / c[-1] * (r if 0.3 < r < 3 else 1.0)
    jump = [k for k in range(1, n) if c[k] > 2.5 * c[k - 1] or c[k] < 0.35 * c[k - 1]]      # a split the bank has not placed yet looks like this
    s.h = s.l = None
    return s, Y, Q, caps, jump, f and f.get("name"), rows[-1][0]


def second(a):
    """the work that needs to know who is among the 1,500: a company's month rows and events"""
    t, s, Y, Q, caps, months, sector, cx = a
    out = {}
    for m in months:
        k = s.at(cx["ends"][m])
        if k is not None:
            f = X.measures(Y, Q, cx["days"][cx["ends"][m]], caps[m], sector, caps.get(m - 60))
            if m == len(cx["ends"]) - 1:                           # a second source has today's ratios only
                b = cx["two"].get(t) or {}
                f = X.dearer(f, b.get("pe"), b.get("ev_ebitda"))
            out[m] = X.month_row(s, k, caps[m], f)
    return out


def events(s, first, bench):
    """looked for from the first bar on, whatever day is run: one signal can silence the next, so a late start would see other ones"""
    return {n: [(k + s.i0, f) for k, f in x if k + s.i0 >= first] for n, x in {"pivot": pivots(s, 0), "breakout": breakouts(s, 0), "strength": strengths(s, 0, bench)}.items()}


def world(log, since, keep=(), take=2400, pool=None):
    """everything the styles may look at. since: the first day to be run (events and month rows from there on); keep: names in the books"""
    import bank_enrich
    t0 = time.time()
    spy_new = bars("SPY")
    raw_rows = {"SPY": spy_new}
    bank = L.closes(get_json, "SPY")
    if not spy_new or not bank:
        raise RuntimeError("no closes of the S&P 500 fund")
    first = spy_new[0][0]
    days = sorted({r[0] for r in bank if DAYS_FROM <= r[0] < first} | {r[0] for r in spy_new})
    ix = {d: i for i, d in enumerate(days)}
    ends = W.month_ends(days)
    if next_open(days[-1])[:7] != days[-1][:7]:
        ends.append(len(days) - 1)
    end_of = {}

    def extend(t, rows):
        """the bank's closes with dividends, carried on by the newest banked session"""
        new = raw_rows.get(t)
        if new is None:
            new = raw_rows[t] = [] if t == "BTCUSD" else bars(t)
        if not rows:
            return rows
        z = rows[-1][0][:10]
        x = next((r for r in reversed(new) if r[0] <= z), None)
        out = [[r[0][:10]] + list(r[1:]) for r in rows]
        if x:
            wide = len(out[-1]) > 2
            out += [[r[0], out[-1][1] * r[3] / x[3]] + ([r[4]] if wide else []) for r in new if r[0] > z]
        end_of[t] = out[-1][0]
        return out
    lines, assets, bench = L.load(days, get_json, os.environ.get("FRED_KEY") or L.fred_key(), log, extend=extend)
    raws = {t: {ix[r[0]]: r[3] for r in raw_rows.get(t) or [] if r[0] in ix} for t in assets}

    def raw(t, i):
        """a fund's quoted close on the day against its close with dividends"""
        s = assets.get(t)
        x = raws.get(t, {}).get(i) if s else None
        k = s.at(i) if s else None
        return x / s.c[k] if x and k is not None else 1.0

    def real(t):
        """the last day a name really had a price"""
        return bisect_right(days, end_of[t]) - 1 if t in end_of else len(days) - 1
    log("calendar to %s, %d funds and lines, %.0f s" % (days[-1], len(assets), time.time() - t0))
    ident = {}
    for r in bank_enrich.rows(["symbol", "name", "sector", "industry", "mcap", "is_common", "pe", "ev_ebitda", "debt_to_assets"]):
        ident[r["symbol"]] = r
    sec = {r[0]: r[1] for r in (get_json("data/fundamentals-history.json") or {}).get("rows") or []}
    if len(ident) < 5000 or len(sec) < 2000:
        raise RuntimeError("the factor book or the list of filings is short: %d, %d" % (len(ident), len(sec)))
    cand = sorted((r for t, r in ident.items() if t in sec and r.get("is_common") and r.get("sector") and (r.get("mcap") or 0) > 2e8), key=lambda r: -r["mcap"])[:take]
    names = [r["symbol"] for r in cand] + [t for t in keep if t not in assets and t not in {r["symbol"] for r in cand}]
    i0 = next(i for i, d in enumerate(days) if d >= since)
    months = [m for m, e in enumerate(ends) if e >= i0 - 70]
    cx = {"days": days, "ix": ix, "ends": ends, "months": months, "cap": {r["symbol"]: r["mcap"] for r in cand}, "sec": sec, "two": ident}
    got = {}
    for t, x in zip(names, (pool or ThreadPoolExecutor(12)).map(lambda t: company(t, cx), names)):
        if x:
            got[t] = x
            if x[6] < days[-1]:
                end_of[t] = x[6]
    log("companies read %d of %d, %.0f s" % (len(got), len(names), time.time() - t0))
    late = sorted(t for t in keep if t not in assets and t not in got)
    member, table = {}, {}
    for m in months:
        rows = sorted(((x[3][m], t) for t, x in got.items() if m in x[3] and not any(ends[m] - 300 < x[0].i0 + k <= ends[m] for k in x[4])), reverse=True)
        seen, n = set(), 0
        for cap, t in rows:                                        # one share class a company: the larger by name, then the first listed
            who = (sec.get(t) or t).lower().split(",")[0]
            if who in seen:
                continue
            seen.add(who)
            member.setdefault(t, []).append(m)
            n += 1
            if n == SIZE:
                break
    info = {t: [(ident.get(t) or {}).get("name") or got[t][5] or t, (ident.get(t) or {}).get("sector"), (ident.get(t) or {}).get("industry")] for t in got}
    ev = {}
    for t, x in got.items():
        if t in member:
            table[t] = second((t, x[0], x[1], x[2], x[3], member[t], info[t][1], cx))
            ev[t] = events(x[0], i0, bench)
    w = W.assemble(days, ends, {t: x[0] for t, x in got.items()}, table, ev, info, assets, bench, lines, live=True)
    log("ranked: %s companies a month, %.0f s" % ([len(w.rows[m]) for m in months[-3:]], time.time() - t0))
    q = {"companies": len(w.rows[months[-1]]) if months else 0, "last_month_end": days[ends[months[-1]]] if months else None, "not_read": late, "older_closes": sorted(t for t, d in end_of.items() if d < days[-1] and (t in assets or t in keep))}
    return w, raw, real, {t: x[0] for t, x in info.items()}, q


def finish(w, books, i, raw, real, names, live, quality, days_done, log, dry=False):
    stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    state = dict(V.save(w, books, i, real), live_from=live, version=VERSION, saved_at=stamp)
    doc, trades = V.document(w, books, i, raw, names, live, get_json(FOLLOWED + ".json"), (get_json(FOLLOWED + "/stocks.json") or {}).get("stocks"), get_json(RECORD), VERSION, stamp, quality)
    if len(doc["styles"]) != len(STYLES) or not any(d["holdings"] for d in doc["styles"].values()):
        raise RuntimeError("the books are empty")
    if not dry:
        for day, x in days_done:
            try:
                put_json(BANK + "ledger/%s.json" % day, x, public=False, once=True)
            except Exception as ex:  # noqa: BLE001
                if "PreconditionFailed" not in repr(ex) and "412" not in repr(ex):
                    raise
                log("ledger of %s was already written: kept" % day)
        put_json(BANK + "state.json.gz", state, public=False)
        put_json(BANK + "states/%s.json.gz" % w.days[i], state, public=False)
        log("trades %d bytes" % put_json(TRADES, trades))
        log("page document %d bytes" % put_json(DOC, doc))
    return doc, trades, state


def seed(log=print, dry=False, take=4500, pool=None):
    """the books rebuilt by running the rules from the end of 2022 over today's companies: it explains what each style holds now; it is not a record"""
    w, raw, real, names, q = world(log, SEED_FROM, take=take, pool=pool)
    i0, i1 = next(i for i, d in enumerate(w.days) if d >= SEED_FROM), len(w.days) - 1
    books = [M.Book(c()) for c in STYLES]
    done = {}
    for i in range(i0, i1 + 1):
        done = {b.id: V.step(w, b, i, raw) for b in books}
    live = w.days[i1]
    log("rebuilt %s to %s" % (w.days[i0], live))
    led = V.ledger(w, books, i1, done, raw, names, datetime.now(timezone.utc).isoformat(timespec="seconds"))
    return finish(w, books, i1, raw, real, names, live, q, [(live, led)], log, dry)


def daily(log=print, dry=False):
    st = get_json(BANK + "state.json.gz")
    if not st:
        raise RuntimeError("no saved books: run the first build")
    keep = sorted({t for b in st["books"].values() for t in list(b["pos"]) + [o[1] for o in b["pend"]]})
    w, raw, real, names, q = world(log, st["day"], keep=keep)
    if q["not_read"]:
        log("held names without closes: %d" % len(q["not_read"]))
        if len(q["not_read"]) > 5:
            raise RuntimeError("closes of %d held names could not be read" % len(q["not_read"]))
        for b in st["books"].values():                             # a name whose file is gone keeps its last value until it is back
            for t in q["not_read"]:
                b["pend"] = [o for o in b["pend"] if o[1] != t]
    for t in q["not_read"]:
        w.S[t] = still(w, t, st)
    books, i = V.load(w, st)
    days_done = []
    for i in range(i + 1, len(w.days)):
        done = {b.id: V.step(w, b, i, raw) for b in books}
        days_done.append((w.days[i], V.ledger(w, books, i, done, raw, names, datetime.now(timezone.utc).isoformat(timespec="seconds"))))
    log("days moved forward: %s" % [d for d, _ in days_done])
    return finish(w, books, i, raw, real, names, st["live_from"], q, days_done, log, dry)


def still(w, t, st):
    a = next(b["anchors"][t] for b in st["books"].values() if t in b["anchors"])
    i0 = max(0, w.days.index(a[0]) - 400)
    n = len(w.days) - i0
    c, z = array("f", [a[1]]) * n, array("f", [a[2]]) * n
    return Series(t, i0, c, c, c, array("f", bytes(4 * n)), z).prepare()


def lambda_handler(event=None, context=None):
    t0 = time.time()
    log = lambda x: print(x, flush=True)  # noqa: E731
    event = event or {}
    doc, _, _ = daily(log, dry=bool(event.get("dry")))
    out = {"ok": True, "as_of": doc["as_of"], "holdings": sum(len(d["holdings"]) for d in doc["styles"].values()), "orders": sum(len(d["orders"]) for d in doc["styles"].values()), "seconds": round(time.time() - t0, 1)}
    log(out)
    return out
