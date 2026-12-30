"""One pass over the private Sharadar day files -> packed float columns per name (private explosive-bank/v1/). Prints counts only."""
import gzip, io, json, multiprocessing as mp, os, sys, time, zlib
from array import array
from concurrent.futures import ThreadPoolExecutor
import numpy as np
BUCKET, ROOT = "justhodl-dashboard-live", "explosive-bank/v1/"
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
SH = {"sep": 16, "sfp": 8}
def keys(kind):
    out = []
    for y in range(1997, 2028):
        for pg in s3().get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="sharadar-bank/%s/d/%d/" % (kind, y)):
            out += [o["Key"] for o in pg.get("Contents") or []]
    return sorted(out)
SPL = {}
def splits():
    """{ticker: [(day, new shares for one old)]} after the bank's last whole reload: older day files don't know them yet"""
    st = json.loads(raw("sharadar-bank/_state.json")); out = {}
    for d, a, t, _, v, *_x in json.loads(raw("sharadar-bank/actions.json.gz"))["rows"]:
        if a in ("split", "adrratiosplit") and v and d >= "2026-01-01": out.setdefault(t, []).append((d, float(v)))
    return {k: (min(st["history"][k]["at"][:10] for k in ("sep", "sfp")), out) for k in ("x",)}["x"]
def year(a):
    ks, RE, SP, TODAY = a
    out = {}; x_day = {i: k[-18:-8] for i, k in ks}
    with ThreadPoolExecutor(16) as ex:
        for (i, _), b in zip(ks, ex.map(lambda x: raw(x[1]), ks)):
            for t, r in json.loads(b).items():
                c = r[3]
                if c is None or not c > 0: continue
                if t in SP:
                    day = x_day[i]; f = 1.0; o1 = c
                    late = [q for q in SP[t] if RE <= q[0] <= TODAY]
                    if late:
                        if day >= RE and len(r) > 6 and r[6]: c = r[6]
                        for q in late:
                            if q[0] > day: f *= q[1]
                        c = c / f; k = c / o1; r = [r[0] and r[0] * k, 0, 0, c, (r[4] or 0) / k, r[5] and r[5] * k]
                x = out.get(t)
                if x is None: x = out[t] = (array("i"), array("f"), array("f"), array("f"), array("f"))
                x[0].append(i); x[1].append(r[0] or c); x[2].append(c); x[3].append(r[5] if len(r) > 5 and r[5] else c); x[4].append(c * (r[4] or 0))
    return {t: tuple(np.frombuffer(y, dtype=np.int32 if j == 0 else np.float32) for j, y in enumerate(x)) for t, x in out.items()}
def finish(a):
    kind, k, rows = a
    names, i0, n, cols = [], [], [], [[], [], [], []]
    for t in sorted(rows):
        parts = rows[t]
        d = np.concatenate([p[0] for p in parts]); m = int(d[-1] - d[0] + 1); pos = d - d[0]
        o, c, ad, dl = (np.concatenate([p[j] for p in parts]) for j in (1, 2, 3, 4))
        idx = np.zeros(m, dtype=np.int64); idx[pos] = np.arange(len(d)); idx = np.maximum.accumulate(idx)
        C, A = c[idx], ad[idx]; O = C.copy(); O[pos] = o; D = np.zeros(m, np.float32); D[pos] = dl
        names.append(t); i0.append(int(d[0])); n.append(m)
        for col, v in zip(cols, (O, C, A, D)): col.append(v.astype(np.float32))
    b = io.BytesIO()
    np.savez_compressed(b, names=np.array(names), i0=np.array(i0), n=np.array(n), o=np.concatenate(cols[0]), c=np.concatenate(cols[1]), a=np.concatenate(cols[2]), d=np.concatenate(cols[3]))
    v = b.getvalue(); s3().put_object(Bucket=BUCKET, Key=ROOT + "px-%s-%02d.npz" % (kind, k), Body=v, CacheControl="no-store")
    return len(names), len(v), int(sum(n))
if __name__ == "__main__":
    t0 = time.time(); K = {k: keys(k) for k in SH}
    days = sorted({k[-18:-8] for v in K.values() for k in v}); at = {d: i for i, d in enumerate(days)}
    print("days", len(days), days[0], days[-1], {k: len(v) for k, v in K.items()}, round(time.time() - t0), flush=True)
    RE, SP = splits(); print("reload", RE, "names split since", len([1 for v in SP.values() if any(RE <= q[0] <= days[-1] for q in v)]), flush=True)
    meta = {"days": days, "shards": SH}
    for kind in SH:
        by = {}
        for k in K[kind]: by.setdefault(k[-18:-14], []).append((at[k[-18:-8]], k))
        rows = [{} for _ in range(SH[kind])]
        with mp.Pool(4) as p:
            for got in p.imap(year, [(v, RE, SP, days[-1]) for _, v in sorted(by.items())]):
                for t, r in got.items(): rows[zlib.crc32(t.encode()) % SH[kind]].setdefault(t, []).append(r)
        print(kind, "read", round(time.time() - t0), flush=True)
        with ThreadPoolExecutor(4) as ex: res = list(ex.map(finish, [(kind, i, rows[i]) for i in range(SH[kind])]))
        print(kind, "names", sum(r[0] for r in res), "MB", sum(r[1] for r in res) / 1e6, "rows", sum(r[2] for r in res), round(time.time() - t0), flush=True)
        del rows
    s3().put_object(Bucket=BUCKET, Key=ROOT + "meta.json", Body=json.dumps(meta).encode(), CacheControl="no-store")
