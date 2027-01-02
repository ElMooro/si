"""One pass over the private Sharadar day files (sharadar-bank/{sep,sfp}/d/, companies and funds that no longer trade included) into packed
columns per name, kept in the private explosive-bank/v1/. Prints counts only: no licensed row leaves the private bank.

The bank is reloaded whole once a month; after that only the last ten days are written again each day. So older day files don't know a split
or a dividend that came after the reload, and the ten days before it do. From fifteen sessions before the reload on, the close is therefore
rebuilt from the price as traded, the splits and the dividends, and what came before is brought to the same share count."""
import gzip
import io
import json
import math
import multiprocessing as mp
import os
import sys
import time
import zlib
from array import array
from concurrent.futures import ThreadPoolExecutor

import numpy as np

BUCKET, ROOT = "justhodl-dashboard-live", "explosive-bank/v1/"
SHARDS = {"sep": 16, "sfp": 8}
_S = {}


def s3():
    if os.getpid() not in _S:
        import boto3
        from botocore.config import Config
        _S[os.getpid()] = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64, retries={"max_attempts": 8}))
    return _S[os.getpid()]


def raw(k):
    b = s3().get_object(Bucket=BUCKET, Key=k)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def put(k, body, public=False, kind="application/json"):
    s3().put_object(Bucket=BUCKET, Key=k, Body=body, ContentType=kind, CacheControl="public, max-age=300" if public else "no-store")


def keys(kind):
    out = []
    for y in range(1997, time.gmtime().tm_year + 1):
        for pg in s3().get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="sharadar-bank/%s/d/%d/" % (kind, y)):
            out += [o["Key"] for o in pg.get("Contents") or []]
    return sorted(out)


def year(ks):
    """one year of day files -> {ticker: (day index, open, close, close with dividends where the file knows them, dollars, close as traded)}"""
    out = {}
    with ThreadPoolExecutor(16) as ex:
        for (i, _), b in zip(ks, ex.map(lambda x: raw(x[1]), ks)):
            for t, r in json.loads(b).items():
                c = r[3]
                if c is None or not c > 0:
                    continue
                x = out.get(t)
                if x is None:
                    x = out[t] = (array("i"), array("f"), array("f"), array("f"), array("f"), array("f"))
                for col, v in zip(x, (i, r[0] or c, c, (r[5] if len(r) > 5 and r[5] else c), c * (r[4] or 0), (r[6] if len(r) > 6 and r[6] else c))):
                    col.append(v)
    return {t: tuple(np.frombuffer(y, dtype=np.int32 if j == 0 else np.float32) for j, y in enumerate(x)) for t, x in out.items()}


def one_share_count(d, c, traded, seam, splits, days):
    """closes in the share count of the last day. splits = [(date, new shares for one old)] from the seam on. Before the seam a file may know
    none of them or all of them: the price as traded on the last day before it says which."""
    c = c.astype(np.float64)
    if not splits:
        return c
    out, s = c.copy(), int(np.searchsorted(d, seam))
    for q in range(s, len(d)):
        out[q] = traded[q]
        for day, v in splits:
            if day > days[d[q]]:
                out[q] /= v
    if s:
        f = float(np.prod([v for day, v in splits if day > days[d[s - 1]]]))
        known = float(traded[s - 1]) / c[s - 1]
        out[:s] = c[:s] * (1.0 if abs(math.log(known / f)) < abs(math.log(known)) else 1.0 / f)
    return out


def finish(a):
    """one shard: every name's columns on every session between its first and its last (a missing session repeats the close, no dollars)"""
    kind, k, rows, seam, splits, divs, days = a
    names, i0, n, cols = [], [], [], [[], [], [], []]
    for t in sorted(rows):
        d, o, was, ad, dl, traded = (np.concatenate([p[j] for p in rows[t]]) for j in range(6))
        c = one_share_count(d, was, traded, seam, splits.get(t, ()), days)
        o = o * (c / was)
        g = ad.astype(np.float64) / was                            # what dividends add; carried on by hand from the seam on
        s = int(np.searchsorted(d, seam))
        if 0 < s < len(d):
            pay = divs.get(t, {})
            for q in range(s, len(d)):
                v = pay.get(days[d[q]], 0.0)
                g[q] = g[q - 1] / (1 - v / c[q - 1]) if 0 < v < 0.9 * c[q - 1] else g[q - 1]
        ad = c * g
        m = int(d[-1] - d[0] + 1)
        pos = d - d[0]
        idx = np.zeros(m, dtype=np.int64)
        idx[pos] = np.arange(len(d))
        idx = np.maximum.accumulate(idx)
        C, A = c[idx], ad[idx]
        O, D = C.copy(), np.zeros(m, np.float32)
        O[pos], D[pos] = o, dl
        names.append(t), i0.append(int(d[0])), n.append(m)
        for col, v in zip(cols, (O, C, A, D)):
            col.append(v.astype(np.float32))
    b = io.BytesIO()
    np.savez_compressed(b, names=np.array(names), i0=np.array(i0), n=np.array(n), **{q: np.concatenate(v) for q, v in zip("ocad", cols)})
    put(ROOT + "px-%s-%02d.npz" % (kind, k), b.getvalue(), kind="application/octet-stream")
    return len(names), len(b.getvalue())


def main():
    t0 = time.time()
    K = {k: keys(k) for k in SHARDS}
    days = sorted({k[-18:-8] for v in K.values() for k in v})
    at = {d: i for i, d in enumerate(days)}
    st = json.loads(raw("sharadar-bank/_state.json"))
    reload_day = min(st["history"][k]["at"][:10] for k in SHARDS)
    seam = max(0, next((i for i, d in enumerate(days) if d >= reload_day), len(days)) - 15)
    splits, divs = {}, {}
    for d, a, t, _, v, *_x in json.loads(raw("sharadar-bank/actions.json.gz"))["rows"]:
        if not days[seam] <= d <= days[-1] or not v:
            continue
        if a in ("split", "adrratiosplit"):
            splits.setdefault(t, []).append((d, float(v)))
        elif a in ("dividend", "spinoffdividend"):
            divs.setdefault(t, {})
            divs[t][d] = divs[t].get(d, 0.0) + float(v)
    print("sessions", len(days), days[0], days[-1], "reload", reload_day, "rebuilt from", days[seam], "split since", len(splits), "paid since", len(divs), flush=True)
    for kind, count in SHARDS.items():
        by, rows = {}, [{} for _ in range(count)]
        for k in K[kind]:
            by.setdefault(k[-18:-14], []).append((at[k[-18:-8]], k))
        with mp.Pool(4) as p:
            for got in p.imap(year, [v for _, v in sorted(by.items())]):
                for t, r in got.items():
                    rows[zlib.crc32(t.encode()) % count].setdefault(t, []).append(r)
        with ThreadPoolExecutor(4) as ex:
            res = list(ex.map(finish, [(kind, i, rows[i], seam, splits, divs, days) for i in range(count)]))
        print(kind, "names", sum(r[0] for r in res), "MB", round(sum(r[1] for r in res) / 1e6), "seconds", round(time.time() - t0), flush=True)
    put(ROOT + "meta.json", json.dumps({"days": days, "shards": SHARDS, "reload": reload_day}).encode())


if __name__ == "__main__":
    sys.exit(main())
