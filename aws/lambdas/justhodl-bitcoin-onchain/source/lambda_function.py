"""justhodl-bitcoin-onchain 1.0.0 - the holder, cost, cycle and mining figures the paid on-chain platforms sell, from an open source.

Khalid, 2026-12-31 22:52 UTC: "Add all the popular crypto tools and all the crypto data from all the top crypto paltforms that my system dont have".
Bitview (bitview.space, CC BY 4.0, no key; its terms: "Scripts, bots and AI agents are welcome", "There is no rate limit: scripts, backfills and
constant use are all fine") works out about 35,000 daily series from the chain itself. bo_pick keeps the ones that say something; each comes once
with its whole history and then only its last days. mempool.space gives today's queue, fees, pools' names and the lightning network.

  BANK   data/warm/bitview/series.json.gz      {"parts": [keys]}; each part {"series": [{id, name, unit, cat, cat_name, freq, obs}]}, read by the library as "bitview"
         data/warm/bitview/pick.json.gz        the kept names and the day the list was last made (monthly)
  DOCS   data/bitcoin-holders.json, data/bitcoin-cycle.json, data/bitcoin-network.json
  EVENT  {"dry": true} writes nothing and returns the documents; {"refill": true} reads every series whole again.
No other engine is started and no paid source is asked."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.request

import bo_build as B
import bo_pick as P
import crypto_study as S

ENGINE, VERSION = "justhodl-bitcoin-onchain", "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BV, MEM = "https://bitview.space/api/", "https://mempool.space/api/"
ROOT = "data/warm/bitview/"
INDEX, PICK = ROOT + "series.json.gz", ROOT + "pick.json.gz"
KEYS = {"holders": "data/bitcoin-holders.json", "cycle": "data/bitcoin-cycle.json", "network": "data/bitcoin-network.json"}
CREDIT = "On-chain data: Bitview (bitview.space), CC BY 4.0. Queue, fees, pools and lightning: mempool.space."
UA = {"User-Agent": "Mozilla/5.0 (research)", "Accept": "application/json"}
START, PART, DEPTH = date(2009, 1, 1), 200, 14


def s3():
    import boto3
    return boto3.client("s3")


def load(client, key):
    raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def put(client, key, obj, web=True):
    body = gzip.compress(json.dumps(obj, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentEncoding": "gzip", "CacheControl": "max-age=1800"} if web else {}
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json" if web else "application/gzip", **kw)
    return len(body)


def ask(url, tries=3, wait=60):
    err = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=wait) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            err = e
            time.sleep(1 + k)
    raise err


def clean(xs):
    return [None if not isinstance(x, (int, float)) or x != x or x in (float("inf"), float("-inf")) else x for x in xs]


def whole(i):
    x = ask(BV + "series/%s/day1?start=0&end=-1" % i)
    return [None] * int(x.get("start") or 0) + clean(x["data"])


def fresh(ids):
    """the last days of up to 32 series: [(id, first day's number, values)]"""
    x = ask(BV + "series/bulk?series=%s&index=day1&start=-%d&end=-1" % (",".join(ids), DEPTH + 1))
    return [(i, int(q["start"]), clean(q["data"])) for i, q in zip(ids, x)]


def merge(old, start, new):
    """the last days replace what the bank had; None when a gap would open between them"""
    if start > len(old):
        return None
    return old[:start] + new


def picks(client, now, notes, log):
    try:
        pk = load(client, PICK)
    except Exception:  # noqa: BLE001
        pk = None
    if pk and pk.get("version") == VERSION and pk["day"] > (now.date() - timedelta(30)).isoformat():
        return pk["list"], False
    try:
        ls = P.choose(ask(BV + "series", wait=90))
        if len(ls) < 400:
            raise ValueError("only %d names" % len(ls))
        log("list made again: %d series" % len(ls))
        return ls, True
    except Exception as e:  # noqa: BLE001
        if not pk:
            raise
        notes.append("list not made again (%s)" % str(e)[:80])
        return pk["list"], False


def bank(client, ls, refill, notes, log):
    """{id: values from 2009-01-01}, every series ending the same day where the source has it"""
    V = {}
    if not refill:
        try:
            idx = load(client, INDEX)
            with ThreadPoolExecutor(4) as ex:
                for doc in ex.map(lambda k: load(client, k), idx["parts"]):
                    for s in doc["series"]:
                        v = [None] * ((date.fromisoformat(s["obs"][-1][0]) - START).days + 1)
                        for d, x in s["obs"]:
                            v[(date.fromisoformat(d) - START).days] = x
                        V[s["id"]] = v
        except Exception as e:  # noqa: BLE001
            notes.append("no bank yet (%s)" % type(e).__name__)
    ids = [x["id"] for x in ls]
    have, need = [i for i in ids if i in V], [i for i in ids if i not in V]
    with ThreadPoolExecutor(8) as ex:
        def more(g):
            try:
                return fresh(g)
            except Exception as e:  # noqa: BLE001
                notes.append("%d series not brought up to date (%s)" % (len(g), str(e)[:60]))
                return []
        for got in ex.map(more, [have[k:k + 30] for k in range(0, len(have), 30)]):
            for i, a, new in got:
                m = merge(V[i], a, new)
                if m is None:
                    need.append(i)
                else:
                    V[i] = m

        def full(i):
            try:
                return i, whole(i)
            except Exception as e:  # noqa: BLE001
                return i, str(e)[:60]
        bad = []
        for i, v in ex.map(full, need):
            if isinstance(v, str):
                bad.append("%s %s" % (i, v))
            else:
                V[i] = v
    if bad:
        notes.append("%d series not read: %s" % (len(bad), bad[:3]))
    log("series %d, read whole %d, failed %d" % (len(V), len(need), len(bad)))
    return {i: V[i] for i in ids if i in V}


def cost_map(notes):
    """how many coins last moved at each price, in steps of $1,000, all of them and those held over five months"""
    day = (datetime.now(timezone.utc).date() - timedelta(1)).isoformat()
    try:
        a, l = (ask(BV + "urpd/%s/%s?agg=lin1000" % (c, day)) for c in ("all", "lth"))
        lt = dict(zip(l["buckets"]["price"], l["buckets"]["supply"]))
        rows = [[round(p), round(q), round(lt.get(p) or 0)] for p, q in zip(a["buckets"]["price"], a["buckets"]["supply"]) if q >= 1]
        return {"day": a["date"], "close": a["close"], "step": 1000, "rows": rows, "in_profit": round(a["in_profit"]["supply"]), "in_loss": round(a["in_loss"]["supply"])}
    except Exception as e:  # noqa: BLE001
        notes.append("cost map not read (%s)" % str(e)[:80])
        return None


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client, notes = s3(), []
    now = datetime.now(timezone.utc)
    ls, renewed = picks(client, now, notes, log)
    V = bank(client, ls, bool(event.get("refill")), notes, log)
    log("bank %.0f s" % (time.time() - t0))
    last = max(len(v) for v in V.values())
    days = S.days_between(START.isoformat(), (START + timedelta(last - 1)).isoformat())
    dry = bool(event.get("dry"))
    size = {}
    if not dry:   # the bank first: the pages can be made again from it
        by, parts, lone = {x["id"]: x for x in ls}, [], []
        for i, v in V.items():
            if i.startswith("pool_") and max((x or 0) for x in v) < 1:
                continue   # a pool that never had 1% of the blocks
            obs = [[d, x] for d, x in zip(days, v) if x is not None]
            while len(obs) > 2 and obs[0][1] == 0 and obs[1][1] == 0:
                k = next((q for q, o in enumerate(obs) if o[1]), None)
                obs = obs[k - 1:] if k else obs[-2:]
            if len(obs) >= 30:
                lone.append(dict(by[i], freq="D", obs=obs))
        for k in range(0, len(lone), PART):
            key = ROOT + "series-%d.json.gz" % (k // PART)
            size[key] = put(client, key, {"series": lone[k:k + PART]}, False)
            parts.append(key)
        put(client, INDEX, {"parts": parts, "n": len(lone), "as_of": days[-1], "generated_at": now.isoformat(timespec="seconds"), "credit": CREDIT}, False)
        if renewed:
            put(client, PICK, {"version": VERSION, "day": now.date().isoformat(), "list": ls}, False)
        log("bank written %.0f s, %d series, %d KB" % (time.time() - t0, len(lone), sum(size.values()) // 1024))
    V = {k: v + [None] * (last - len(v)) for k, v in V.items()}
    for v in V.values():   # a series one day behind keeps its last value for the pages
        for q in range(max(1, last - 3), last):
            if v[q] is None:
                v[q] = v[q - 1]
    mem = {}
    for k, u in (("pools", "v1/mining/pools/1w"), ("adj", "v1/difficulty-adjustment"), ("fees", "v1/fees/recommended"), ("pool", "mempool"), ("ln", "v1/lightning/statistics/3y")):
        try:
            mem[k] = ask(MEM + u, 2, 25)
        except Exception as e:  # noqa: BLE001
            notes.append("mempool %s not read (%s)" % (k, str(e)[:50]))
    try:
        own = load(client, KEYS["network"])
    except Exception:  # noqa: BLE001
        own = None
    urpd = cost_map(notes)
    out = {}
    for k, fn in (("holders", lambda: B.holders(V, days, urpd)), ("cycle", lambda: B.cycle(V, days)), ("network", lambda: B.network(V, days, mem, own))):
        try:
            d = fn()
            d.update(engine=ENGINE, version=VERSION, generated_at=now.isoformat(timespec="seconds"), credit=CREDIT, notes=notes)
            out[k] = d
            log("%s %.0f s" % (k, time.time() - t0))
        except Exception as e:  # noqa: BLE001
            notes.append("%s not made: %s" % (k, repr(e)[:160]))
            if dry:
                import traceback
                log(traceback.format_exc()[-900:])
    if dry:
        return {"docs": out, "notes": notes, "picks": ls, "seconds": round(time.time() - t0)}
    for k, d in out.items():
        size[k] = put(client, KEYS[k], d)
    if not out:
        raise RuntimeError("nothing was made: %s" % notes)
    log("done %.0f s %s" % (time.time() - t0, notes))
    return {"ok": True, "as_of": days[-1], "series": len(V), "bytes": {k: size[k] for k in out}, "notes": notes, "seconds": round(time.time() - t0)}


def lambda_handler(event, context):
    return run(event, context)
