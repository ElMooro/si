"""justhodl-world-indices -- world indices monitor and global breadth, the way Bloomberg's WEI screen and a breadth
desk read the world's stock markets.

About 70 national stock markets in three tiers (developed, emerging, frontier) plus Hong Kong, South Korea and Japan
read through several of their own indexes. Each market is rated every Friday since 1995 with the Global Markets
desk's rule (Booming, Rising, Mixed, Falling, Dumping), in its own currency. A group's breadth is the share of its
markets above their 200-day average, near their 52-week high, in a bear market, booming and dumping, and a net score
(booming and rising minus falling and dumping). The world reading combines every market. A history test shows what
the world's markets and the S&P 500 did next from each breadth band.

Source: Financial Modeling Prep daily closes, banked privately (world-indices-bank/<symbol>.json.gz): the first run
takes each symbol's whole history from 1990, later runs the last two weeks. A symbol FMP does not serve is left out,
named in the document and asked again on Mondays. Writes data/world-indices.json, data/world-indices/history.json
(each market's Friday closes since 1995) and data/world-indices/_state.json. No signal is logged.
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

import wi_core as W
import wi_universe as U
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-world-indices"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/world-indices.json"
HISTORY = "data/world-indices/history.json"
STATE = "data/world-indices/_state.json"
BANK = "world-indices-bank/"
WAREHOUSE = "data/warm/fmp/historical-price-eod-full/%s.json.gz"
UA = "JustHodl-WorldIndices/1.0"
START = "1990-01-01"
WINDOWS = [("1990-01-01", "2001-12-31"), ("2002-01-01", "2013-12-31"), ("2014-01-01", None)]
LINE_START = "1995-01-06"
STALE_DAYS = 10
TEST_KS = {"13w": 13, "26w": 26, "52w": 52}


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


def bank_key(sym):
    return BANK + urllib.parse.quote(sym, safe="") + ".json.gz"


def get_json(client, key, gz=None):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def put_json(client, key, obj, public=False, gz=False, max_age=300):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def fmp_rows(key, sym, since, to=None):
    url = "https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=%s%s&apikey=%s" % (
        urllib.parse.quote(sym), since, ("&to=" + to) if to else "", urllib.parse.quote(key))
    data = http_json(url)
    if not isinstance(data, list):
        return []
    return W.clean([(x.get("date"), x.get("price", x.get("close"))) for x in data if isinstance(x, dict)])


def warehouse_rows(client, sym):
    rows = get_json(client, WAREHOUSE % urllib.parse.quote(sym, safe=""))
    if not isinstance(rows, list):
        return []
    return W.clean([(x.get("date"), x.get("close")) for x in rows if isinstance(x, dict)])


def refresh(client, key, sym, today, retry_missing):
    """(sym, series, note): the bank's series brought up to date; a symbol FMP does not serve falls back to the warehouse."""
    held = get_json(client, bank_key(sym))
    rows = W.clean(held.get("rows")) if isinstance(held, dict) else []
    if held and held.get("missing") and not retry_missing:
        return sym, [], "not served (asked again on Mondays)"
    try:
        if rows:
            new = fmp_rows(key, sym, (date.fromisoformat(rows[-1][0]) - timedelta(days=14)).isoformat())
        else:
            # FMP answers at most 5,000 rows a call, so the first fill asks in windows of about twelve years
            new = []
            for a, b in WINDOWS:
                new += fmp_rows(key, sym, a, b)
            new = W.clean(new)
    except Exception as e:  # noqa: BLE001
        return sym, rows, "kept the bank (%s)" % type(e).__name__
    if not rows and not new:
        wh = warehouse_rows(client, sym)
        if wh:
            put_json(client, bank_key(sym), {"sym": sym, "rows": wh, "src": "warehouse", "at": today}, gz=True)
            return sym, wh, "from the site's price warehouse"
        put_json(client, bank_key(sym), {"sym": sym, "rows": [], "missing": True, "at": today}, gz=True)
        return sym, [], "not served"
    merged = dict(rows)
    merged.update(dict(new))
    series = sorted(merged.items())
    if new or not held:
        put_json(client, bank_key(sym), {"sym": sym, "rows": series, "src": "fmp", "at": today}, gz=True)
    return sym, series, "fmp"


def r1(x, k=1):
    return None if x is None else round(x, k)


def market_now(track, newest):
    i = len(track.s) - 1
    last_day = track.days[i]
    stale = (date.fromisoformat(newest) - date.fromisoformat(last_day)).days > STALE_DAYS
    rd = track.read(i)
    st, why = W.state_of(rd)
    spark = [round(v, 4) for _, v in track.s[-130:]]
    return {"date": last_day, "last": round(track.s[i][1], 4), "ch": W.changes_now(track), "state": None if stale else st,
            "why": ("its last close is %s, more than %d days behind the newest" % (last_day, STALE_DAYS)) if stale else why,
            "stale": stale, "under_high": r1(rd and rd["under"]), "a200": None if not rd else rd["last"] > rd["ma200"],
            "a50": None if not rd else rd["last"] > rd["ma50"], "from": track.days[0], "spark": spark}


def build(series, notes, today):
    tracks = {s: W.Track(v) for s, v in series.items() if len(v) >= 260}
    newest = max(t.days[-1] for t in tracks.values())
    weeks = W.fridays(LINE_START, newest)
    if weeks and weeks[-1] < newest:
        weeks.append(newest)           # the current week, read on the newest close
    weekly = {s: W.weekly_reads(t, weeks) for s, t in tracks.items()}

    markets, used = [], {}
    for iso, name, tier, main, alts in U.MARKETS:
        # the first symbol served that is current; a market whose every symbol stopped keeps its longest record (unrated)
        have = [s for s in [main] + alts if s in tracks]
        live = [s for s in have if (date.fromisoformat(newest) - date.fromisoformat(tracks[s].days[-1])).days <= STALE_DAYS]
        sym = (live or sorted(have, key=lambda s: tracks[s].days[0]))[0] if have else None
        row = {"iso2": iso, "name": name, "tier": tier, "group": U.TIER_GROUP[tier], "sym": sym, "tried": [main] + alts,
               "basis": None if not sym else ("fund" if sym in U.FUND_SYMS else "index"), "ccy": None if not sym else ("USD" if sym in U.FUND_SYMS else U.CCY.get(iso))}
        if sym:
            row.update(market_now(tracks[sym], newest))
            used[iso] = sym
        markets.append(row)

    singles = {}
    for gid, lst in U.SINGLE.items():
        singles[gid] = []
        for sym, nm in lst:
            if sym in tracks:
                x = {"sym": sym, "name": nm, "basis": "fund" if sym in U.FUND_SYMS else "index"}
                x.update(market_now(tracks[sym], newest))
                singles[gid].append(x)

    def members(gid):
        if gid in U.SINGLE:
            return [x["sym"] for x in singles[gid]]
        if gid == "world":
            return list(used.values())
        return [used[m[0]] for m in U.MARKETS if m[0] in used and U.TIER_GROUP[m[2]] == gid]

    def now_breadth(syms):
        rows = []
        for s in syms:
            t = tracks[s]
            if (date.fromisoformat(newest) - date.fromisoformat(t.days[-1])).days > STALE_DAYS:
                continue
            rd = t.read(len(t.s) - 1)
            st, _ = W.state_of(rd)
            if rd:
                rows.append({"st": st, "a200": rd["last"] > rd["ma200"], "near": rd["under"] <= W.NEAR_HIGH, "bear": rd["under"] >= W.BEAR})
        return W.breadth_at(rows)

    groups, hist = [], {"weeks": weeks, "groups": {}}
    for g in U.GROUPS + [{"id": "world", "name": "Every market combined", "short": "World"}]:
        syms = members(g["id"])
        if not syms:
            continue
        b_now = now_breadth(syms)
        comp = W.composite([weekly[s] for s in syms], weeks)
        lv = {w: l for w, l, _ in comp}
        rows = {"net": [], "a200": [], "near": [], "bear": [], "boom": [], "dump": [], "n": [], "idx": [], "yoy": []}
        min_n = 1 if g["id"] in U.SINGLE else 3
        for k, w in enumerate(weeks):
            b = W.breadth_at([weekly[s].get(w, {}) for s in syms])
            ok = b and b["n"] >= min_n
            for f in ("net", "a200", "near", "bear", "boom", "dump"):
                rows[f].append(b[f] if ok else None)
            rows["n"].append(b["n"] if b else 0)
            l = lv.get(w)
            rows["idx"].append(round(l, 2) if l else None)
            ago = lv.get(weeks[k - 52]) if k >= 52 else None
            rows["yoy"].append(round((l / ago - 1) * 100, 1) if l and ago else None)
        hist["groups"][g["id"]] = rows
        net_hist = [x for x in rows["net"] if x is not None]
        idx_hist = [(w, l) for w, l in zip(weeks, rows["idx"]) if l]
        groups.append({"id": g["id"], "name": g["name"], "short": g["short"], "members": len(syms), "now": b_now,
                       "net_4w": rows["net"][-5] if len(rows["net"]) > 5 else None, "net_13w": rows["net"][-14] if len(rows["net"]) > 14 else None,
                       "idx_ch": {"1M": _pct(idx_hist, 4), "3M": _pct(idx_hist, 13), "1Y": _pct(idx_hist, 52)},
                       "rank": round(100.0 * sum(1 for x in net_hist if x <= (b_now or {}).get("net", -999)) / len(net_hist)) if net_hist and b_now else None,
                       "from": next((w for w, x in zip(weeks, rows["net"]) if x is not None), None)})

    # the test: what the world's markets (equal weight) and the S&P 500 did next, by the world net band
    wnet = dict(zip(weeks, hist["groups"]["world"]["net"]))
    widx = [(w, l) for w, l in zip(weeks, hist["groups"]["world"]["idx"]) if l]
    spx = [(w, weekly["^GSPC"][w]["c"]) for w in weeks if "^GSPC" in weekly and w in weekly["^GSPC"]]
    test = {"world": {}, "spx": {}}
    for nm, k in TEST_KS.items():
        test["world"][nm] = W.test_buckets(wnet, W.forward(widx, k))
        test["spx"][nm] = W.test_buckets(wnet, W.forward(spx, k))
    last_net = hist["groups"]["world"]["net"]
    flips = []
    for k in range(1, len(weeks)):
        a, b = W.label(last_net[k - 1]), W.label(last_net[k])
        if a and b and a != b and ("Broad" in a or "Broad" in b):
            flips.append({"week": weeks[k], "from": a, "to": b})

    rated = [m for m in markets if m.get("state")]
    by_state = {s: [m["iso2"] for m in sorted(rated, key=lambda m: -(((m.get("ch") or {}).get("3M")) or 0)) if m["state"] == s] for s in W.STATES}
    movers = sorted([m for m in rated if (m.get("ch") or {}).get("1W") is not None], key=lambda m: m["ch"]["1W"])
    world = next(g for g in groups if g["id"] == "world")
    head = {"as_of": newest, "world_label": world["now"]["label"], "world_net": world["now"]["net"], "world_a200": world["now"]["a200"],
            "world_boom": world["now"]["counts"]["BOOMING"], "world_dump": world["now"]["counts"]["DUMPING"], "world_n": world["now"]["n"],
            "groups": {g["id"]: {"label": (g["now"] or {}).get("label"), "net": (g["now"] or {}).get("net"), "a200": (g["now"] or {}).get("a200"),
                                 "counts": (g["now"] or {}).get("counts"), "n": (g["now"] or {}).get("n")} for g in groups}}
    order = {"DM": 0, "EM": 1, "FM": 2}
    markets.sort(key=lambda m: (m["iso2"] != "US", order[m["tier"]], -((m.get("ch") or {}).get("3M") if (m.get("ch") or {}).get("3M") is not None else -999)))
    doc = {"engine": ENGINE, "version": VERSION, "generated": datetime.now(timezone.utc).replace(microsecond=0).isoformat(), "head": head,
           "groups": groups, "markets": markets, "singles": singles, "by_state": by_state,
           "movers": {"up": [m["iso2"] for m in movers[-8:][::-1]], "down": [m["iso2"] for m in movers[:8]]},
           "bench": [], "history": {k: hist["groups"][k] for k in hist["groups"]}, "weeks": weeks, "test": test, "flips": flips[-30:],
           "coverage": {"markets": len(used), "of": len(U.MARKETS), "left_out": [{"iso2": m["iso2"], "name": m["name"], "tried": m["tried"]} for m in markets if not m["sym"]],
                        "notes": {s: n for s, n in notes.items() if n not in ("fmp",)}},
           "method": {"state": "Booming = up over a month and over three, up 5% in a month or 10% in three, above its 50- and 200-day averages, within 5% of its 52-week high. Dumping = the mirror, 10% or more under the high. Rising / Falling = three months and the 200-day average agree. Each market in its own currency; a US-listed country fund (marked) where no index history is served, in dollars.",
                      "net": "Net = booming and rising minus falling and dumping, as a share of the markets rated. At +40 or more a broad boom, +15 leaning up, -15 leaning down, -40 or less a broad dump.",
                      "index": "Each group's index is the equal-weighted average of its markets' weekly changes, 100 at its first week; a weekly change beyond 45% is a break in an index's record and is left out.",
                      "weeks": "Read every Friday on the last close on or before it; the last point is the current week."},
           "source": "Financial Modeling Prep daily closes (national indexes, US-listed country funds); the site's price warehouse where FMP serves none."}
    for b_sym, b_name in U.BENCH:
        if b_sym in tracks:
            x = {"sym": b_sym, "name": b_name}
            x.update(market_now(tracks[b_sym], newest))
            x.pop("spark", None)
            doc["bench"].append(x)
    histdoc = {"engine": ENGINE, "generated": doc["generated"], "weeks": weeks,
               "markets": {s: [round(weekly[s][w]["c"], 4) if w in weekly[s] else None for w in weeks] for s in set(list(used.values()) + [x["sym"] for v in singles.values() for x in v])}}
    return doc, histdoc


def _pct(levels, k):
    if len(levels) <= k:
        return None
    return round((levels[-1][1] / levels[-1 - k][1] - 1) * 100, 2)


def run(event=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    key = fmp_key()
    if not key:
        raise RuntimeError("no FMP key")
    today = date.today().isoformat()
    retry = bool(event.get("retry_missing")) or date.today().weekday() == 0
    first = sorted({m[3] for m in U.MARKETS} | {s for v in U.SINGLE.values() for s, _ in v} | {s for s, _ in U.BENCH})
    series, notes = {}, {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        for sym, ser, note in pool.map(lambda s: refresh(client, key, s, today, retry), first):
            series[sym], notes[sym] = ser, note
    alts = sorted({a for m in U.MARKETS if len(series.get(m[3]) or []) < 260 for a in m[4]})
    with ThreadPoolExecutor(max_workers=8) as pool:
        for sym, ser, note in pool.map(lambda s: refresh(client, key, s, today, retry), alts):
            series[sym], notes[sym] = ser, note
    doc, histdoc = build(series, notes, today)
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    if event.get("dry"):
        return {"dry": True, "head": doc["head"], "coverage": doc["coverage"]}
    put_json(client, DOCUMENT, doc, public=True)
    put_json(client, HISTORY, histdoc, public=True, max_age=3600)
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "at": doc["generated"], "head": doc["head"], "coverage": {k: v for k, v in doc["coverage"].items() if k != "notes"},
                             "elapsed_seconds": doc["elapsed_seconds"]}, public=True)
    return {"ok": True, "head": doc["head"], "markets": doc["coverage"]["markets"], "left_out": len(doc["coverage"]["left_out"]), "elapsed_seconds": doc["elapsed_seconds"]}


def lambda_handler(event, context):
    return run(event)
