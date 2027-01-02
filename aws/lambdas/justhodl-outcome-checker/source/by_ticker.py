"""Past calls by ticker, in 64 small files (data/signal-grades/t/<00-63>.json, gzip encoded).

The trading journal (trade-journal.html, Khalid 2027-01-01 17:11 UTC: "I just came across a cool feature: Trading journal") shows what
JustHodl's engines had said about a stock before he bought it. The ledger holds that, in one file of 28 MB that no page can read, so the
checker, which has every call in memory anyway, also writes it cut up by ticker.

  {"contract", "generated_at", "from", "types": [engine names], "t": {"NVDA": [[day, type number, 1 up | -1 down, window, return %, over benchmark %], ...]}}

One line an engine, day and direction; the newest first; the longest graded window of that call, nulls while none is decided.
Coins stand under their Yahoo name (BTC-USD).
"""
import gzip
import json

CONTRACT, ROOT, SHARDS = "signal-calls-by-ticker.v1", "data/signal-grades/t/", 64
WAY = {"UP": 1, "OUTPERFORM": 1, "DOWN": -1, "UNDERPERFORM": -1}


def shard(name):
    """Same sum as jh-trade-core.js shard(): 33 * h + letter, kept under 65,521."""
    h = 0
    for c in name:
        h = (h * 33 + ord(c)) % 65521
    return h % SHARDS


def build(signals, rows, idx, generated_at):
    """signals: every normalized signal; rows: every ledger row, expired signals among them. -> {key: bytes}"""
    calls, res = {}, {}
    name = lambda sym, kind: sym + "-USD" if kind == "crypto" else sym  # noqa: E731
    for r in rows:
        way, sym = WAY.get(r[idx["direction"]]), r[idx["symbol"]]
        if not way or not sym or not r[idx["logged_at"]]:
            continue
        k = (name(sym, r[idx["kind"]]), str(r[idx["logged_at"]])[:10], r[idx["signal_type"]], way)
        calls.setdefault(k, None)
        if r[idx["status"]] == "graded" and r[idx["return_pct"]] is not None and (k not in res or r[idx["window_days"]] > res[k][0]):
            ex = r[idx["excess_pct"]]
            res[k] = [r[idx["window_days"]], round(r[idx["return_pct"]], 2), None if ex is None else round(ex, 2)]
    for s in signals:
        way = WAY.get(s.get("direction"))
        if way and s.get("symbol") and s.get("logged"):
            calls.setdefault((name(s["symbol"], s.get("kind")), s["logged"].isoformat()[:10], s["signal_type"], way), None)
    parts = [({}, {}) for _ in range(SHARDS)]
    for k in sorted(calls, key=lambda k: (k[0], k[1]), reverse=True):
        types, t = parts[shard(k[0])]
        n = types.setdefault(k[2], len(types))
        t.setdefault(k[0], []).append([k[1], n, k[3]] + res.get(k, [None, None, None]))
    first = min((k[1] for k in calls), default=None)
    return {"%s%02d.json" % (ROOT, i): gzip.compress(json.dumps({"contract": CONTRACT, "generated_at": generated_at, "from": first, "types": list(types), "t": t},
                                                                     separators=(",", ":")).encode(), 6) for i, (types, t) in enumerate(parts)}


def publish(s3, bucket, signals, rows, idx, generated_at):
    from concurrent.futures import ThreadPoolExecutor
    docs = build(signals, rows, idx, generated_at)
    with ThreadPoolExecutor(8) as ex:
        list(ex.map(lambda kv: s3.put_object(Bucket=bucket, Key=kv[0], Body=kv[1], ContentType="application/json", ContentEncoding="gzip",
                                             CacheControl="no-cache"), docs.items()))
    return {"files": len(docs), "bytes": sum(map(len, docs.values()))}
