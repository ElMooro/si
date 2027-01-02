"""justhodl-surprise-index -- economic surprise indices by country, the way Citigroup's and Bloomberg's work.

Every economic release where the calendar has both the actual figure and the consensus estimate counts. Each
surprise is scaled by the size of that release's earlier surprises, signed so that positive means a stronger economy,
weighted by impact, and averaged over the last 90 days with newer releases counting more. Above +20 the data has been
beating expectations, below -20 missing them. Inflation releases have their own index.

Source: Financial Modeling Prep's economic calendar (actual, estimate, previous, impact), which keeps consensus
figures from 2014 on; free consensus history does not go back further, so the lines start in mid 2015. The raw
calendar is banked privately (surprise-bank/<YYYY-MM>.json.gz): the first runs fill the bank month by month, later
runs refresh the last two months. S&P 500 weekly closes and the 10-year Treasury yield come through the JustHodl data
proxy for the test. Writes data/surprise-index.json (public) and data/surprise-index/_state.json. No signal is logged.
v1.2.0: also keeps release-history/us.json.gz (private): every US release since 2014, for the owner's phone calendar.
v1.1.0: also writes the watchlist economic rows named in econ_cal_map.json (econ_cal.py) to data/warm/free-lanes/econ-calendar/.
"""
from __future__ import annotations
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import si_core as S
import econ_cal as EC
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-surprise-index"
VERSION = "1.2.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/surprise-index.json"
STATE = "data/surprise-index/_state.json"
BANK = "surprise-bank/"
PAST = "release-history/us.json.gz"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "JustHodl-SurpriseIndex/1.0"
BANK_START = "2014-01"
LINE_START = date(2015, 7, 3)
FMP_ROW_CAP = 3900
KEEP_FIELDS = ("date", "country", "event", "actual", "estimate", "previous", "unit", "impact")
RECENT_DAYS = 21
MIN_COUNTRY_RELEASES = 150


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def http_json(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2.0 * (k + 1))
    raise last


def month_span(m):
    y, mo = int(m[:4]), int(m[5:7])
    first = date(y, mo, 1)
    nxt = date(y + (mo == 12), 1 if mo == 12 else mo + 1, 1)
    return first, nxt - timedelta(days=1)


def months_between(a, b):
    y, m = int(a[:4]), int(a[5:7])
    out = []
    while "%04d-%02d" % (y, m) <= b:
        out.append("%04d-%02d" % (y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def fetch_window(key, d0, d1, depth=0):
    url = ("https://financialmodelingprep.com/stable/economic-calendar?from=%s&to=%s&apikey=%s"
           % (d0.isoformat(), d1.isoformat(), urllib.parse.quote(key)))
    data = http_json(url, timeout=60)
    if not isinstance(data, list):
        raise RuntimeError("calendar answered %s" % str(data)[:80].replace(key, "***"))
    if len(data) >= FMP_ROW_CAP and depth < 3 and d1 > d0:
        mid = d0 + timedelta(days=(d1 - d0).days // 2)
        time.sleep(1.0)
        return fetch_window(key, d0, mid, depth + 1) + fetch_window(key, mid + timedelta(days=1), d1, depth + 1)
    return data


def fetch_month(key, m):
    d0, d1 = month_span(m)
    rows = fetch_window(key, d0, d1)
    return [{f: r.get(f) for f in KEEP_FIELDS} for r in rows if isinstance(r, dict)]


def bank_list(s3):
    have = set()
    token = None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": BANK}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        for o in resp.get("Contents") or []:
            k = o["Key"][len(BANK):]
            if k.endswith(".json.gz"):
                have.add(k[:7])
        if not resp.get("IsTruncated"):
            return have
        token = resp.get("NextContinuationToken")


def bank_put(s3, m, rows):
    body = gzip.compress(json.dumps(rows, separators=(",", ":")).encode("utf-8"))
    s3.put_object(Bucket=BUCKET, Key="%s%s.json.gz" % (BANK, m), Body=body, ContentType="application/json",
                  ContentEncoding="gzip")


def bank_get(s3, m):
    raw = s3.get_object(Bucket=BUCKET, Key="%s%s.json.gz" % (BANK, m))["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def fill_bank(s3, today, budget_s, log=print):
    """Refreshes the last two months and adds missing months, oldest first, while time allows."""
    key = fmp_key()
    if not key:
        log("[bank] no calendar key")
        return {"added": 0, "refreshed": 0, "missing": None, "error": "no key"}
    want = months_between(BANK_START, today.strftime("%Y-%m"))
    have = bank_list(s3)
    recent = want[-2:]
    todo = recent + [m for m in want if m not in have and m not in recent]
    t0, added, refreshed, errors = time.time(), 0, 0, []
    for m in todo:
        if time.time() - t0 > budget_s:
            break
        try:
            rows = fetch_month(key, m)
        except Exception as e:  # noqa: BLE001
            errors.append("%s: %s" % (m, str(e)[:60]))
            time.sleep(3)
            continue
        if not rows and m not in recent:
            errors.append("%s: empty" % m)
        bank_put(s3, m, rows)
        if m in recent:
            refreshed += 1
        else:
            added += 1
        time.sleep(1.2)
    have = bank_list(s3)
    missing = [m for m in want if m not in have]
    log("[bank] added %d, refreshed %d, still missing %d, errors %d" % (added, refreshed, len(missing), len(errors)))
    return {"added": added, "refreshed": refreshed, "missing": len(missing), "missing_first": missing[:3], "errors": errors[:5]}


def load_bank(s3, today):
    months = sorted(bank_list(s3))
    rows = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        for part in ex.map(lambda m: bank_get(s3, m), months):
            rows.extend(part or [])
    return rows, months


def weekly_closes(symbol):
    d = http_json(PROXY + "/yf-ohlc?symbol=%s&range=max&interval=1wk&nowarehouse=1" % urllib.parse.quote(symbol), timeout=60)
    out = []
    for b in (d or {}).get("bars") or []:
        c = b.get("close")
        if S.is_num(c):
            out.append([datetime.fromtimestamp(int(b.get("time") or 0), timezone.utc).strftime("%Y-%m-%d"), float(c)])
    return sorted(out)


def fred_daily(sid):
    d = http_json(PROXY + "/series?id=" + urllib.parse.quote(sid), timeout=60)
    out = []
    for o in (d or {}).get("obs") or []:
        day, v = (o[0], o[1]) if isinstance(o, list) else (o.get("date"), o.get("value"))
        v = S.as_num(v)
        if v is not None and day:
            out.append([str(day)[:10], v])
    return sorted(out)


def markets(log=print):
    spx, ten = [], []
    try:
        spx = weekly_closes("^GSPC")
    except Exception as e:  # noqa: BLE001
        log("[spx] %s" % e)
    try:
        ten = fred_daily("FRED:DGS10")
    except Exception as e:  # noqa: BLE001
        log("[10y] %s" % e)
    return spx, ten


def build(rows, today, spx=None, ten=None, log=print):
    rel = S.score(S.releases(rows))
    scored = [r for r in rel if r["z"] is not None]
    last_day = max((S.to_day(r["d"]) for r in rel if r["d"] <= today.isoformat()), default=today)
    two_years = (today - timedelta(days=730)).isoformat()
    counts = {}
    for r in scored:
        if r["d"] >= two_years:
            counts[r["c"]] = counts.get(r["c"], 0) + 1
    countries = [c for c, n in counts.items() if n >= MIN_COUNTRY_RELEASES]
    countries.sort(key=lambda c: (c != "US", -counts[c]))
    hist = S.weekly(rel, LINE_START, last_day, countries)
    world = {"growth": S.world_line(hist, "growth"), "inflation": S.world_line(hist, "inflation")}
    days = [p[0] for p in hist["US"]["growth"]] if "US" in hist else [p[0] for p in world["growth"]]

    def row(code, name, h):
        g, i = h["growth"], h["inflation"]
        now = S.ago(g, 0)
        return {"code": code, "name": name, "growth": now, "band": S.band(now), "growth_4w": S.ago(g, 4),
                "growth_13w": S.ago(g, 13), "growth_52w": S.ago(g, 52), "inflation": S.ago(i, 0),
                "inflation_13w": S.ago(i, 13), "releases_2y": counts.get(code),
                "spark": [p[1] for p in g[-52:]]}

    board = [row(c, S.COUNTRY_NAMES.get(c, c), hist[c]) for c in countries]
    us = [b for b in board if b["code"] == "US"]
    others = sorted([b for b in board if b["code"] != "US"], key=lambda b: -(b["growth"] if S.is_num(b["growth"]) else -1e9))
    world_row = row("WORLD", "World (weighted by size)", world)
    world_row["releases_2y"] = sum(counts.get(c, 0) for c in S.WORLD_W)
    board = us + [world_row] + others

    keep_inf = set(S.TOP) | {"US"}
    series = {"WORLD": {"g": [p[1] for p in world["growth"]], "i": [p[1] for p in world["inflation"]]}}
    for c in countries:
        series[c] = {"g": [p[1] for p in hist[c]["growth"]]}
        if c in keep_inf:
            series[c]["i"] = [p[1] for p in hist[c]["inflation"]]

    # the US by family: the same index over the last 90 days, one family at a time
    fam_now, fam_then = {}, {}
    us_rel = [r for r in rel if r["c"] == "US" and r["k"] == "growth"]
    for r in us_rel:
        r["f"] = S.family_of(r["s"])
    then = last_day - timedelta(days=91)
    for fam, _rx in S.FAMILY + [("Other", None)]:
        sub = [r for r in us_rel if r["f"] == fam]
        fam_now[fam] = S.index_at(sub, last_day, min_n=3)[0]
        fam_then[fam] = S.index_at(sub, then, min_n=3)[0]
    families = [{"family": f, "now": fam_now[f], "then": fam_then[f]} for f in fam_now if fam_now[f] is not None or fam_then[f] is not None]

    lo = (last_day - timedelta(days=RECENT_DAYS)).isoformat()
    recent = [r for r in rel if lo < r["d"] <= today.isoformat()]
    recent.sort(key=lambda r: (r["d"], r["t"]), reverse=True)
    recent_out = [{"c": r["c"], "name": r["s"], "event": r["ev"], "d": r["d"], "t": r["t"], "a": r["a"], "e": r["e"], "p": r["p"],
                   "u": r["u"], "z": r["z"], "kind": r["k"], "family": S.family_of(r["s"]) if r["k"] == "growth" else "Inflation",
                   "impact": {3.0: "High", 2.0: "Medium", 1.0: "Low"}.get(r["w"], "")} for r in recent[:600]]
    lo30 = (last_day - timedelta(days=30)).isoformat()
    month = [r for r in rel if r["d"] > lo30 and r["z"] is not None and r["k"] == "growth"]

    def movers(sel):
        pick = lambda r: {"c": r["c"], "name": r["s"], "d": r["d"], "a": r["a"], "e": r["e"], "u": r["u"], "z": r["z"]}
        beats = sorted([r for r in sel if r["z"] > 0], key=lambda r: (-r["z"] * r["w"]))[:8]
        misses = sorted([r for r in sel if r["z"] < 0], key=lambda r: (r["z"] * r["w"]))[:8]
        return {"beats": [pick(r) for r in beats], "misses": [pick(r) for r in misses]}

    ten_13w = []
    if ten:
        for d in days:
            t0 = S.on_or_before(ten, d)
            tb = S.on_or_before(ten, (date.fromisoformat(d) - timedelta(days=91)).isoformat())
            ten_13w.append(round(t0 - tb, 2) if S.is_num(t0) and S.is_num(tb) else None)
    test = S.test_us(hist["US"]["growth"], spx or [], ten or []) if "US" in hist else None

    usg = hist.get("US", {}).get("growth") or []
    usi = hist.get("US", {}).get("inflation") or []
    head = {"as_of": last_day.isoformat(), "us_growth": S.ago(usg, 0), "us_band": S.band(S.ago(usg, 0)),
            "us_growth_1w": S.ago(usg, 1), "us_growth_4w": S.ago(usg, 4), "us_growth_13w": S.ago(usg, 13),
            "us_inflation": S.ago(usi, 0), "us_inflation_13w": S.ago(usi, 13),
            "world_growth": S.ago(world["growth"], 0), "world_band": S.band(S.ago(world["growth"], 0)),
            "us_releases_90d": S.index_at([r for r in rel if r["c"] == "US"], last_day)[1]}
    rng = [v for v in (p[1] for p in usg) if S.is_num(v)]
    if rng:
        head["us_range"] = {"min": min(rng), "max": max(rng), "pct_rank": round(100 * sum(1 for v in rng if v <= head["us_growth"]) / len(rng)) if S.is_num(head["us_growth"]) else None}
    log("[build] %d releases, %d scored, %d countries, US %s" % (len(rel), len(scored), len(countries), head["us_growth"]))
    return {
        "engine": ENGINE, "version": VERSION, "generated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "head": head, "board": board, "families_us": families,
        "movers": {"us": movers([r for r in month if r["c"] == "US"]), "world": movers(month)},
        "recent": recent_out,
        "history": {"days": days, "series": series, "ten_year_13w": ten_13w},
        "names": {c: S.COUNTRY_NAMES.get(c, c) for c in countries},
        "test": test,
        "coverage": {"first_release": rel[0]["d"] if rel else None, "releases": len(rel), "scored": len(scored),
                     "series": len({(r["c"], r["s"]) for r in rel}), "countries": len(countries), "line_start": LINE_START.isoformat()},
        "method": {"window_days": S.WINDOW_DAYS, "half_life_days": S.HALF_LIFE, "min_prior_releases": S.MIN_PRIOR,
                   "clip": S.CLIP, "band": S.BAND, "impact_weights": S.IMPACT_W, "min_releases_in_window": S.MIN_RELEASES,
                   "text": "Each surprise (actual minus consensus) is divided by the spread of that release's earlier "
                           "surprises, capped at 3, signed so a stronger economy counts as positive, weighted by impact "
                           "(high 3, medium 2, low 1) and averaged over 90 days with a 30-day half-life, times 100."},
        "source": "Financial Modeling Prep economic calendar (actual, consensus estimate, previous, impact); "
                  "S&P 500 weekly closes and the 10-year Treasury yield (FRED DGS10) through the JustHodl data proxy",
        "notes": ["Free consensus history starts in 2014, so the lines start in mid 2015. For the economy since 1996 see Trend turns.",
                  "Positions, oil inventories, auctions, rate decisions, speeches and weekly mortgage surveys are left out."],
    }


def us_history(rows):
    """{release: [[day, actual, expected, before], ...]} for the US, oldest first; a name keeps what the calendar calls it, without its month."""
    out = {}
    for r in rows or []:
        if not isinstance(r, dict) or str(r.get("country") or "").strip().upper() != "US":
            continue
        a, day, name = S.as_num(r.get("actual")), S.parse_day(r.get("date")), S.series_name(r.get("event"))
        if a is None or day is None or not name:
            continue
        out.setdefault(name, {})[day.isoformat()] = [day.isoformat(), a, S.as_num(r.get("estimate")), S.as_num(r.get("previous"))]
    return {n: [v[d] for d in sorted(v)] for n, v in sorted(out.items()) if len(v) > 1}


def write_us_history(s3, rows):
    past = us_history(rows)
    s3.put_object(Bucket=BUCKET, Key=PAST, Body=gzip.compress(json.dumps(past, separators=(",", ":")).encode("utf-8")), ContentType="application/gzip")
    return {"releases": len(past), "readings": sum(len(v) for v in past.values())}


def run(s3, today=None, dry=False, budget_s=420, log=print, fill=True):
    today = today or datetime.now(timezone.utc).date()
    t0 = time.time()
    bank = fill_bank(s3, today, budget_s, log=log) if fill else {}
    rows, months = load_bank(s3, today)
    spx, ten = markets(log)
    doc = build(rows, today, spx, ten, log=log)
    doc["bank"] = {"months": len(months), "first": months[0] if months else None, "last": months[-1] if months else None,
                   "still_missing": bank.get("missing")}
    doc["took_seconds"] = round(time.time() - t0, 1)
    if dry:
        return doc
    try:  # v1.1.0: watchlist ECONOMICS rows from the same bank (econ_cal_map.json)
        doc["watchlist_rows"] = EC.write(s3, BUCKET, rows, names=S.COUNTRY_NAMES, as_of=today.isoformat(), log=log).get("written")
    except Exception as e:  # noqa: BLE001
        log("[econ-cal] failed: %s" % str(e)[:120])
    try:  # v1.2.0: the phone calendar's record of each US release
        log("[past] %s" % json.dumps(write_us_history(s3, rows)))
    except Exception as e:  # noqa: BLE001
        log("[past] failed: %s" % str(e)[:120])
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    state = {"at": datetime.now(timezone.utc).isoformat(), "bytes": len(body), "bank": bank, "as_of": doc["head"]["as_of"],
             "us_growth": doc["head"]["us_growth"]}
    s3.put_object(Bucket=BUCKET, Key=STATE, Body=json.dumps(state).encode("utf-8"), ContentType="application/json")
    log("[surprise] wrote %s (%d bytes)" % (DOCUMENT, len(body)))
    return doc


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3", region_name="us-east-1")
    doc = run(s3, dry=bool(event.get("dry")), budget_s=float(event.get("budget_s") or 420), fill=not event.get("no_fill"))
    return {"ok": True, "head": doc["head"], "coverage": doc["coverage"], "bank": doc["bank"], "took": doc["took_seconds"]}
