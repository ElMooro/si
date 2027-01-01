"""justhodl-earnings-season: the S&P 500 earnings season scorecard (data/earnings-season.json).

How many S&P 500 companies beat analysts' earnings and revenue estimates this season and every season since 1996,
by how much, how revenue and earnings grew on a year, how each sector did, how the market treated beats and misses,
and who reports next. The index's members are rebuilt for each season from its list of additions and removals, so a
company counts only while it was in the index.

Sources (all Financial Modeling Prep, already paid for): per-company earnings history (/stable/earnings), the S&P 500
list and its change history, company profiles for former members' sectors, daily closes since 2010 for the price
reaction, and the earnings calendar for the days around today. Market values and sectors of today's members come
from the site's own S&P 500 market map. Everything is kept in a private bank and refreshed incrementally: each run
asks again only for companies that reported or report around today, plus a slice of the rest, so a full bank
refresh takes a week of daily runs.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import es_build as B
import eb_build as EB
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-earnings-season"
VERSION = B.VERSION
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/earnings-season.json"
BEATS_DOC = "data/earnings-beats.json"
STATE = "data/earnings-season/_state.json"
BANK = "earnings-season-bank/"
MARKET_MAP = "data/market-map.json"
UA = "JustHodl-EarningsSeason/1.0"
PX_FROM = "2010-01-01"
SLICE = 7                      # current members are read again at least once every 7 runs
SOURCE = {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/",
          "note": "Reported and estimated earnings per share and revenue per company, the S&P 500 member list and its "
                  "changes, and daily closes."}


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def s3():
    import boto3
    return boto3.client("s3")


def http_json(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def put_json(client, key, obj, gz=False, max_age=300):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


class Fmp:
    def __init__(self, key):
        self.key = key
        self.calls = 0

    def get(self, path, **params):
        params["apikey"] = self.key
        self.calls += 1
        url = "https://financialmodelingprep.com/stable/%s?%s" % (path, urllib.parse.urlencode(params))
        return http_json(url)


def fmp_sym(t):
    return t.replace("-", ".") if t in ("BRK-B", "BF-B") else t


def bkey(kind, t):
    return "%s%s/%s.json.gz" % (BANK, kind, urllib.parse.quote(t, safe=""))


def slot(t):
    return sum(ord(c) for c in t) % SLICE


def refresh_earn(client, api, t, today, force, keep_days):
    held = get_json(client, bkey("earn", t))
    if held and not force:
        age = (date.fromisoformat(today) - date.fromisoformat(held.get("at") or "2000-01-01")).days
        if age < keep_days:
            return t, held.get("rows") or [], "bank"
    try:
        rows = api.get("earnings", symbol=fmp_sym(t), limit=1000)
    except Exception as e:  # noqa: BLE001
        return t, (held or {}).get("rows") or [], "kept the bank (%s)" % type(e).__name__
    rows = [{k: r.get(k) for k in ("date", "epsActual", "epsEstimated", "revenueActual", "revenueEstimated")}
            for r in (rows if isinstance(rows, list) else []) if isinstance(r, dict)]
    put_json(client, bkey("earn", t), {"t": t, "rows": rows, "at": today}, gz=True)
    return t, rows, "fmp"


def light(api, sym, since):
    data = api.get("historical-price-eod/light", symbol=sym, **{"from": since})
    out = {}
    for x in data if isinstance(data, list) else []:
        ds, px = (x.get("date") or "")[:10], x.get("price", x.get("close"))
        if len(ds) == 10 and isinstance(px, (int, float)) and px > 0:
            out[ds] = float(px)
    return out


def refresh_px(client, api, t, today, recent):
    held = get_json(client, bkey("px", t))
    rows = dict(map(tuple, held.get("rows") or [])) if held else {}
    if held and not recent:
        return t, sorted(rows.items())
    try:
        since = PX_FROM if not rows else (date.fromisoformat(max(rows)) - timedelta(days=21)).isoformat()
        new = light(api, fmp_sym(t), since)
        if rows and any(ds in rows and abs(new[ds] / rows[ds] - 1) > 0.015 for ds in new):
            rows, new = {}, light(api, fmp_sym(t), PX_FROM)     # a split: read the whole history again
    except Exception:  # noqa: BLE001
        return t, sorted(rows.items())
    rows.update(new)
    put_json(client, bkey("px", t), {"t": t, "rows": sorted(rows.items()), "at": today}, gz=True)
    return t, sorted(rows.items())


def run(event=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    key = fmp_key()
    if not key:
        raise RuntimeError("no FMP key")
    api = Fmp(key)
    today = date.today().isoformat()
    notes = []

    cons = api.get("sp500-constituent")
    changes = api.get("historical-sp500-constituent")
    if not isinstance(cons, list) or len(cons) < 450 or not isinstance(changes, list) or len(changes) < 500:
        raise RuntimeError("S&P 500 list not served (%s members, %s changes)" % (
            len(cons) if isinstance(cons, list) else cons, len(changes) if isinstance(changes, list) else changes))
    mm = get_json(client, MARKET_MAP) or {}
    tiles = {B.norm_ticker(x.get("t")): x for x in mm.get("tiles") or [] if isinstance(x, dict)}
    members = {}
    for c in cons:
        t = B.norm_ticker(c.get("symbol"))
        tl = tiles.get(t) or {}
        members[t] = {"name": c.get("name"), "sector": tl.get("s") or B.SECTOR_FROM_FMP.get(c.get("sector"), c.get("sector")),
                      "mc": tl.get("mc")}
    if len(tiles) < 400:
        notes.append("market map not read; market values left out, so the companies list is in the index list's order")

    at = B.membership(members, changes)
    cur = B.season_of(today)
    universe = set()
    for k in B.seasons_between(B.FIRST_SEASON, cur):
        universe |= at(min(B.season_end(k), date.fromisoformat(today)))
    universe |= set(members)

    # who reported in the last 12 days or reports in the next 3: read again today
    recent = set()
    try:
        cal = api.get("earnings-calendar", **{"from": (date.fromisoformat(today) - timedelta(days=12)).isoformat(),
                                              "to": (date.fromisoformat(today) + timedelta(days=3)).isoformat()})
        recent = {B.norm_ticker(r.get("symbol")) for r in cal if isinstance(r, dict)} & set(members)
    except Exception as e:  # noqa: BLE001
        notes.append("earnings calendar not read (%s); members read on their weekly turn only" % type(e).__name__)
    turn = date.fromisoformat(today).toordinal() % SLICE

    def job(t):
        if t in members:
            return refresh_earn(client, api, t, today, force=(t in recent or slot(t) == turn or bool(event.get("full"))), keep_days=8)
        return refresh_earn(client, api, t, today, force=bool(event.get("full_former")), keep_days=120)

    earnings, how = {}, {}
    with ThreadPoolExecutor(max_workers=10) as pool:
        for t, rows, note in pool.map(job, sorted(universe)):
            if rows:
                earnings[t] = rows
            how[note.split(" ")[0]] = how.get(note.split(" ")[0], 0) + 1

    # sectors of former members (one profile each, kept in the bank)
    sectors = get_json(client, BANK + "sectors.json.gz") or {}
    need = [t for t in sorted(universe - set(members)) if t in earnings and t not in sectors][: int(event.get("profiles", 450))]

    def prof(t):
        try:
            p = api.get("profile", symbol=fmp_sym(t))
            return t, (p[0].get("sector") if isinstance(p, list) and p else None) or ""
        except Exception:  # noqa: BLE001
            return t, None
    if need:
        with ThreadPoolExecutor(max_workers=10) as pool:
            for t, s in pool.map(prof, need):
                if s is not None:
                    sectors[t] = s
        put_json(client, BANK + "sectors.json.gz", sectors, gz=True)

    prices = {}
    with ThreadPoolExecutor(max_workers=10) as pool:
        for t, rows in pool.map(lambda t: refresh_px(client, api, t, today, t in recent or bool(event.get("full"))), sorted(members)):
            if rows:
                prices[t] = rows
    try:
        spx = sorted(light(api, "^GSPC", PX_FROM).items())
    except Exception as e:  # noqa: BLE001
        spx = []
        notes.append("S&P 500 closes not read (%s); price reactions left out" % type(e).__name__)

    upcoming = {}
    for t in members:
        nxt = B.upcoming_rows(earnings.get(t), today)
        if nxt:
            upcoming[t] = {"date": nxt[0]["date"], "eps_e": nxt[0]["ee"], "rev_e": nxt[0]["re"]}

    doc = B.build(members, changes, earnings, prices, spx, today, sectors_extra=sectors, upcoming_cal=upcoming)
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    soon = sorted(((u["date"], t) for t, u in upcoming.items()
                   if u["date"] <= (date.fromisoformat(today) + timedelta(days=21)).isoformat()))
    by_day = {}
    for ds, t in soon:
        by_day.setdefault(ds, []).append(t)
    rank = {r["t"]: r["rank"] for r in doc["companies"]}
    doc.update({
        "generated_at": generated, "source": SOURCE,
        "coming": [{"date": ds, "n": len(ts), "names": sorted(ts, key=lambda t: rank.get(t, 9999))} for ds, ts in sorted(by_day.items())],
        "coverage": {"members_now": len(members), "with_history": sum(1 for t in members if t in earnings),
                     "former_members_read": sum(1 for t in universe - set(members) if t in earnings),
                     "former_members": len(universe - set(members)), "prices": len(prices), "spx_days": len(spx),
                     "fmp_calls": api.calls, "bank": how, "notes": notes},
        "elapsed_seconds": round(time.time() - t0, 1),
    })
    if event.get("dry"):
        last = doc["last"] or {}
        return {"dry": True, "current": doc["current"], "last": {k: last.get(k) for k in ("n", "eps_beat", "rev_beat", "rev_growth")},
                "coverage": doc["coverage"]}
    put_json(client, DOC, doc)
    beats = EB.build(members, changes, earnings, today, sectors_extra=sectors)
    beats.update({"generated_at": generated, "source": SOURCE,
                  "coverage": {"members_now": len(members), "with_history": beats["summary"]["with_history"]}})
    put_json(client, BEATS_DOC, beats)
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "at": generated, "coverage": doc["coverage"],
                             "elapsed_seconds": doc["elapsed_seconds"]})
    last = doc["last"] or {}
    return {"ok": True, "current": doc["current"], "seasons": len(doc["seasons"]), "beats": beats["summary"],
            "beat_flags": beats["flags"],
            "last": {k: last.get(k) for k in ("n", "eps_beat", "rev_beat", "rev_growth")},
            "coverage": doc["coverage"], "elapsed_seconds": doc["elapsed_seconds"]}




def lambda_handler(event, context):
    return run(event)
