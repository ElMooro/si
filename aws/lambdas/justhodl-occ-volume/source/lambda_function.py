"""justhodl-occ-volume 1.0.0 - OCC (Options Clearing Corporation) daily cleared volume, every exchange, as named series.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. The "occ" provider
held no usable data (an old page scrape of theocc.com that its site now blocks). OCC's own market data service answers
without a key (ops 7689, 7691):

  marketdata.theocc.com/mdapi/daily-volume-totals?report_date=YYYY-MM-DD
    options cleared that day by exchange - all options, equity options (stocks and ETFs), index options - with calls, puts,
    total contracts; futures cleared by exchange (index, equity, other). History from about 2016 to the last trading day.

  BANK    data/warm/occ/days.json.gz     {"YYYY-MM-DD": compact day | null (no trading)}; each day is asked once, the last
                                         ten days again every run (late corrections)
  SERIES  data/warm/occ/series.json.gz   read by provider series as "occ": for each part (all, equity, index) the market total
                                         and every exchange: contracts, calls, puts, put/call ratio, market share; futures by
                                         exchange; ids like options.all.total.volume, equity.cboe.pcr, futures.cfe.index
  SUMMARY data/occ-volume.json           latest day, first day, counts
  STATE   data/warm/occ/_state.json      lease
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import re
import time
import urllib.error
import urllib.request

ENGINE = "justhodl-occ-volume"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BUDGET_S = int(os.environ.get("OCC_BUDGET_S", "780") or 780)
ROOT = "data/warm/occ/"
DAYS = ROOT + "days.json.gz"
SERIES = ROOT + "series.json.gz"
STATE = ROOT + "_state.json"
SUMMARY = "data/occ-volume.json"
API = "https://marketdata.theocc.com/mdapi/daily-volume-totals?report_date=%s"
LINK = "https://www.theocc.com/market-data/market-data-reports/volume-and-open-interest/daily-volume-statistics"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research occ-volume/1.0)", "Accept": "application/json"}
START = date(2015, 1, 2)          # OCC answers from about 2016; days before its first answer are asked once and kept as null
REDO_DAYS = 10
WORKERS = 4
PARTS = (("total_volume", "options", "All options"), ("equity_volume", "equity", "Equity options (stocks and ETFs)"),
         ("index_volume", "index", "Index options"), ("debt_volume", "debt", "Debt options"))
# names only where certain; any other exchange shows OCC's own code
EXCH = {"AMEX": "NYSE American", "ARCA": "NYSE Arca", "BATS": "Cboe BZX", "BOX": "BOX Options", "C2": "Cboe C2", "CBOE": "Cboe Options",
        "EDGX": "Cboe EDGX", "EMLD": "MIAX Emerald", "GEM": "Nasdaq GEMX", "ISE": "Nasdaq ISE", "MCRY": "Nasdaq MRX", "MEMX": "MEMX",
        "MIAX": "MIAX Options", "MPRL": "MIAX Pearl", "NOBO": "Nasdaq BX Options", "NSDQ": "Nasdaq Options Market", "PHLX": "Nasdaq PHLX",
        "CFE": "Cboe Futures Exchange"}
_t0 = [time.time()]
_s3 = [None]


def s3():
    if _s3[0] is None:
        import boto3
        _s3[0] = boto3.client("s3", region_name="us-east-1")
    return _s3[0]


def left():
    return BUDGET_S - (time.time() - _t0[0])


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def jget(key):
    try:
        raw = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def jput(key, obj):
    body = json.dumps(obj, separators=(",", ":"), default=str).encode()
    if key.endswith(".gz"):
        s3().put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(body, 6), ContentType="application/gzip", CacheControl="no-cache")
    else:
        s3().put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl="no-cache")


def http_json(url, timeout=45, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code not in (429, 500, 502, 503, 504):
                break
        except Exception as e:  # noqa: BLE001
            last = str(e)[:120]
        time.sleep(2 * (k + 1))
    raise RuntimeError(last or "no answer")


def code(x):
    return re.sub(r"\s+", "", str(x or "")).upper()


def num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def compact(entity):
    """OCC answer entity -> {"options": {"CBOE": [calls, puts, volume], ...}, ..., "futures": {"CFE": [index, equity, other, total]}}
    or None when the day has no figures (weekend, holiday, or before OCC's history)."""
    if not isinstance(entity, dict):
        return None
    out = {}
    for key, part, _ in PARTS:
        rows = {}
        for r in entity.get(key) or []:
            if not isinstance(r, dict) or not code(r.get("exchange")):
                continue
            c, p, v = num(r.get("calls")), num(r.get("puts")), num(r.get("volume"))
            if v is None and c is not None and p is not None:
                v = c + p
            if v is not None:
                rows[code(r["exchange"])] = [c, p, v]
        if rows:
            out[part] = rows
    fut = {}
    for r in entity.get("futures_volume") or []:
        if isinstance(r, dict) and code(r.get("exchange")):
            vals = [num(r.get("index_volume")), num(r.get("equity_volume")), num(r.get("oof_volume")), num(r.get("total_volume"))]
            if any(x is not None for x in vals):
                fut[code(r["exchange"])] = vals
    if fut:
        out["futures"] = fut
    tot = ((out.get("options") or {}).get("TOTAL") or [None, None, None])[2]
    return out if out and (tot or 0) > 0 else None


def weekdays(a, b):
    d = a
    while d <= b:
        if d.weekday() < 5:
            yield d.isoformat()
        d += timedelta(days=1)


def exch_name(c):
    return "all exchanges" if c == "TOTAL" else EXCH.get(c, "exchange " + c)


def build_series(days):
    """days -> series list (ids, names, units, categories)."""
    cols = {}

    def put(sid, name, unit, cat, cat_name, d, v):
        if v is None:
            return
        s = cols.setdefault(sid, {"id": sid, "name": name, "unit": unit, "freq": "D", "cat": cat, "cat_name": cat_name, "obs": []})
        s["obs"].append([d, v])

    for d in sorted(k for k, v in days.items() if v):
        day = days[d]
        for _, part, label in PARTS:
            rows = day.get(part) or {}
            tot = (rows.get("TOTAL") or [None, None, None])[2]
            for ex, (c, p, v) in sorted(rows.items()):
                ek = "total" if ex == "TOTAL" else ex.lower()
                where = exch_name(ex)
                cat = part if ex == "TOTAL" else part + "-exchanges"
                cname = "%s: market totals" % label if ex == "TOTAL" else "%s: by exchange" % label
                put("%s.%s.volume" % (part, ek), "%s, contracts cleared, %s" % (label, where), "Contracts", cat, cname, d, v)
                put("%s.%s.calls" % (part, ek), "%s, calls cleared, %s" % (label, where), "Contracts", cat, cname, d, c)
                put("%s.%s.puts" % (part, ek), "%s, puts cleared, %s" % (label, where), "Contracts", cat, cname, d, p)
                if c and p is not None:
                    put("%s.%s.pcr" % (part, ek), "%s, put/call ratio (puts / calls), %s" % (label, where), "Ratio", cat, cname, d,
                        round(p / c, 4))
                if ex != "TOTAL" and tot:
                    put("%s.%s.share" % (part, ek), "%s, market share of %s" % (label, where), "Percent", cat, cname, d, round(100.0 * v / tot, 3))
        alltot = ((day.get("options") or {}).get("TOTAL") or [None, None, None])[2]
        eqt = ((day.get("equity") or {}).get("TOTAL") or [None, None, None])[2]
        ixt = ((day.get("index") or {}).get("TOTAL") or [None, None, None])[2]
        if alltot and ixt is not None:
            put("options.total.index_share", "Index options as a share of all options cleared", "Percent", "options", "All options: market totals",
                d, round(100.0 * ixt / alltot, 3))
        if alltot and eqt is not None:
            put("options.total.equity_share", "Equity options as a share of all options cleared", "Percent", "options",
                "All options: market totals", d, round(100.0 * eqt / alltot, 3))
        for ex, (ix, eq, oth, tot) in sorted((day.get("futures") or {}).items()):
            ek = "total" if ex == "TOTAL" else ex.lower()
            where = exch_name(ex)
            for val, what in ((tot, "all futures"), (ix, "index futures"), (eq, "equity futures"), (oth, "other futures")):
                put("futures.%s.%s" % (ek, what.split()[0]), "Futures cleared, %s, %s" % (what, where), "Contracts", "futures",
                    "Futures cleared", d, val)
    return [s for s in cols.values() if len(s["obs"]) >= 3]


def lambda_handler(event=None, context=None, fetch=None):
    event = event or {}
    _t0[0] = time.time()
    fetch = fetch or http_json
    state = jget(STATE) or {}
    if float(state.get("lease_until") or 0) > time.time() and not event.get("ignore_lease"):
        return {"engine": ENGINE, "version": VERSION, "skipped": "another run holds the lease"}
    state["lease_until"] = time.time() + BUDGET_S + 60
    jput(STATE, state)
    days = jget(DAYS) or {}
    today = datetime.now(timezone.utc).date()
    redo = set(weekdays(today - timedelta(days=REDO_DAYS + 4), today))
    todo = [d for d in weekdays(START, today) if d not in days or d in redo]
    todo.sort(reverse=True)                          # newest first, so a short run still brings the latest days
    errors, asked, got = {}, 0, 0

    def one(d):
        try:
            j = fetch(API % d)
            return d, compact((j or {}).get("entity")), None
        except Exception as e:  # noqa: BLE001
            return d, None, str(e)[:120]

    i = 0
    while i < len(todo) and left() > 60:
        batch = todo[i:i + WORKERS * 4]
        i += len(batch)
        with ThreadPoolExecutor(WORKERS) as ex:
            for d, day, err in ex.map(one, batch):
                asked += 1
                if err:
                    errors[d] = err
                    continue
                if day is None and d in days and days[d]:
                    continue                          # a day once answered keeps its figures if a later ask comes back empty
                days[d] = day
                got += 1 if day else 0
        if i % 400 < WORKERS * 4:
            jput(DAYS, days)
    jput(DAYS, days)
    have = sorted(k for k, v in days.items() if v)
    series = build_series(days)
    doc = {"engine": ENGINE, "version": VERSION, "provider": "occ", "generated_at": now(),
           "source": "OCC market data, daily volume totals (marketdata.theocc.com)", "link": LINK, "series": series}
    if series:
        jput(SERIES, doc)
    left_n = len([d for d in weekdays(START, today) if d not in days])
    summary = {"engine": ENGINE, "version": VERSION, "generated_at": now(), "source": doc["source"], "link": LINK,
               "first_day": have[0] if have else None, "last_day": have[-1] if have else None, "trading_days": len(have),
               "series": len(series), "asked": asked, "answered_with_figures": got, "left": left_n,
               "errors": dict(list(sorted(errors.items()))[-20:])}
    if have:
        last = days[have[-1]]
        t = (last.get("options") or {}).get("TOTAL") or [None, None, None]
        summary["latest"] = {"day": have[-1], "calls": t[0], "puts": t[1], "contracts": t[2],
                             "put_call": round(t[1] / t[0], 3) if t[0] and t[1] is not None else None}
    jput(SUMMARY, summary)
    state.update(lease_until=0, updated_at=now(), last={k: summary[k] for k in ("last_day", "trading_days", "series", "left")})
    jput(STATE, state)
    return summary
