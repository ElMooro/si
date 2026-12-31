"""Price truth, lab pass: where do the price stores part from the private second bank, and on which kind of day?  Reads only."""
import base64
import gzip
import io
import json
import sys
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "aws/shared"), str(ROOT / "aws/ops/checks")]
from sealed_report import seal  # noqa: E402

BUCKET = "justhodl-dashboard-live"
CERT = """-----BEGIN CERTIFICATE-----
MIIEGTCCAoGgAwIBAgIUL+jXJ9Eau+SzDJJmyn4UF39gr94wDQYJKoZIhvcNAQEL
BQAwHDEaMBgGA1UEAwwRb3BzLXNlYWxlZC1yZXBvcnQwHhcNMjYxMjMxMjExNzMy
WhcNMjcwMzAxMjExNzMyWjAcMRowGAYDVQQDDBFvcHMtc2VhbGVkLXJlcG9ydDCC
AaIwDQYJKoZIhvcNAQEBBQADggGPADCCAYoCggGBALewUU4sCkyduY+szxi/ILH4
TJ0GJcK3m3bpuiGhHxplzIbeGLB0F+2R0asD+9J5fPf/xonJgGFo4i+xPJroi5Sg
v0VBfVsaTc6uxXugdbP5S7iymD6Lo2Bu9Q9/xBD/M7cqvVanXkkfIi8iL9ft9Dyy
gFmBMCIfA9avXFooM+AvoaVVx+YkLUTHk+Z2r5bo6HjvfhHdOaFkKszrIh4hg9A9
2Xlg4RMlkBY/Ak/ImIKvNVtDg7UU+GOwh1lO1dD2qo1EhpgBrUgjeOFQq4VZa7ze
DetKiS7wnTPAqFty51TlxnuRcP1ch5GyeTN9bGTfs0ljZ3dVjGxCELsxAc28S786
Z/mVb1J3OpHvmErLG4f+oChf4D/OaQgnTUeABVy3bZweTgCgm2J0Iw/ETLNGnevp
twAyhWqZJuWEV7lwSMV1yxOOOMkXnE155QhZPg05ybl1W8uLS0RAwpD6GU12gGHq
Mtp1tCJN0bXoilrTT/ts0xzxNEV9eYcl3I+KD45MFwIDAQABo1MwUTAdBgNVHQ4E
FgQUKgj0n35rQdzymGXPti9yIT0N98MwHwYDVR0jBBgwFoAUKgj0n35rQdzymGXP
ti9yIT0N98MwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAYEAdTLh
wh9X8BcUQfnuI7hD1OlwFAPZuyJqmhTSEYz2BROAj+f7e2xynUc1z33yN3dhJw8m
a1UDYVoXjNp7wph36GugEbjRjAIwuwom8A9EBcdUDMv2Njo8vQR12RFRZgNmloyL
N1Sq9ZEp39jIGhtLYrLikApXznqoswwRAPxi5ToxCYVcYSdXD/BQ0evHqQWFKOGQ
LwkoLpriMUU5L3wNYhzTe/EYJqq4R0py1bI92NwuNju+Xgah3yWyVXk9arAwrn1G
/pri26KVsWa5nsdk/1MtFIvvasyHsy+1hklYPNPEqhQEZ/pv1+HumLZ2q4AoIZcU
MVgExTTFI5eNx4sLsIZk+ix+GLYiPdZ0guRPxxtR2qfBVNILPtP6AgIQ9+cFhM76
mnMf/dIWHYZLIagOxB/EZDn+WFdOo7v65SRcn/iZqJzHwfw7zeXn+e6XHdX7ZWai
Ua984YeOchzStLe10VyrBqbmtCUuCtkFP9QtEOLYgNqXju0zooDYDgglEV5P
-----END CERTIFICATE-----
"""
STORES = {"risk": "risk-engine-bank/v1/", "pm": "asset-picker-bank/pm/", "sell": "sell-rules-bank/v1/", "stat": "stat-arb-bank/v1/px/", "builder": "portfolio-builder-bank/v1/", "rr": "risk-reward-bank/v1/",
          "quant": "quant-tools-bank/v1/", "regime": "regime-board-bank/v1/", "hide": "where-to-hide-bank/v1/a/", "event": "event-desk-bank/v1/px/", "returns": "asset-returns-bank/", "ways": "ways-in-bank/v1/px/", "season": "season-bank/v1/"}
FAR = .3
_c = None


def s3():
    global _c
    if _c is None:
        import boto3
        from botocore.config import Config
        _c = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64, retries={"max_attempts": 8}))
    return _c


def raw(k):
    b = s3().get_object(Bucket=BUCKET, Key=k)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def js(k):
    return json.loads(raw(k))


def keys(prefix):
    return [o["Key"] for p in s3().get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix) for o in p.get("Contents", []) if o["Key"].endswith(".json.gz")]


def lines(d):
    """(daily [(day, close)] , monthly {ym: close}) of a stored document"""
    if isinstance(d.get("m"), list):
        return [(x[0], x[1]) for x in d.get("tail") or []], {x[0][:7]: x[1] for x in d["m"]}
    if isinstance(d.get("px"), dict):
        return [], {k[:7]: v for k, v in d["px"].items()}
    rows = [(str(x[0])[:10], x[1]) for x in d.get("rows") or [] if x and x[1]]
    m = {}
    for a, v in rows:
        m[a[:7]] = v
    return rows, m


def nxt(ym):
    y, m = int(ym[:4]), int(ym[5:7])
    return "%d-%02d" % ((y, m + 1) if m < 12 else (y + 1, 1))


def main():
    t0 = time.time()
    m1, m2 = js("sharadar-bank/m/sep.json.gz")["t"], js("sharadar-bank/m/sfp.json.gz")["t"]
    truth = {**m1, **m2}
    print("months of", len(truth), "names", round(time.time() - t0), "s", flush=True)
    meta = js("explosive-bank/v1/meta.json")
    days, at = meta["days"], {d: i for i, d in enumerate(meta["days"])}
    pack = {}

    def shard(a):
        z = np.load(io.BytesIO(s3().get_object(Bucket=BUCKET, Key="explosive-bank/v1/px-%s-%02d.npz" % a)["Body"].read()))
        nm, i0, n, c, ad = z["names"], z["i0"], z["n"], z["c"], z["a"]
        off = np.concatenate([[0], np.cumsum(n)])
        return a[0], {str(t): (int(i0[k]), c[off[k]:off[k + 1]], ad[off[k]:off[k + 1]]) for k, t in enumerate(nm)}
    for kind in ("sep", "sfp"):
        with ThreadPoolExecutor(6) as ex:
            for _, d in ex.map(shard, [(kind, k) for k in range(meta["shards"][kind])]):
                pack.update(d)
    print("days", len(days), days[-1], "names", len(pack), round(time.time() - t0), "s", flush=True)
    acts = {}
    for d, a, t, _, v, *_x in js("sharadar-bank/actions.json.gz")["rows"]:
        if a in ("dividend", "spinoffdividend", "split", "spinoff", "adrratiosplit", "spunofffrom", "acquisitionof", "mergerfrom"):
            acts.setdefault(t, {}).setdefault(d, []).append((a, v))
    out = {}
    for st, prefix in STORES.items():
        ks = keys(prefix)

        def one(k):
            s = k.rsplit("/", 1)[1][:-8].replace("%5E", "^")
            q = truth.get(s.replace("-", "."))
            try:
                rows, m = lines(js(k))
            except Exception as e:  # noqa: BLE001
                return s, {"err": repr(e)[:60]}
            if not q or len(m) < 14:
                return s, None
            ms = sorted(x for x in m if x in q and q[x][1] and m[x])[:-1]
            g = {b: 100 * (m[b] / m[a] - q[b][1] / q[a][1]) for a, b in zip(ms, ms[1:]) if nxt(a) == b}
            if not g:
                return s, None
            yr = 100 * (((m[ms[-1]] / m[ms[0]]) / (q[ms[-1]][1] / q[ms[0]][1])) ** (12 / (len(ms) - 1)) - 1)
            far = {b: round(v, 2) for b, v in g.items() if abs(v) > FAR}
            r = {"n": len(g), "far": far, "yr": round(yr, 3), "from": ms[0], "to": ms[-1]}
            if far and len(rows) > 400 and s.replace("-", ".") in pack:
                i0, c, ad = pack[s.replace("-", ".")]
                mv, ac, prev = [], acts.get(s.replace("-", "."), {}), None
                for d, v in rows:
                    i = at.get(d)
                    if i is None or not i0 <= i < i0 + len(c):
                        prev = None
                        continue
                    i -= i0
                    if prev and i == prev[0] + 1:
                        f = (float(ad[i]) / float(ad[i - 1])) / (v / prev[1]) - 1
                        if abs(f) > .001:
                            mv.append([d, round(100 * f, 3), [[a, None if x is None else (round(100 * x / float(c[i - 1]), 3) if "div" in a else x)] for a, x in ac.get(d, [])]])
                    prev = (i, v)
                r["days"] = mv
            return s, r
        with ThreadPoolExecutor(40) as ex:
            got = dict(ex.map(one, ks))
        good = {s: v for s, v in got.items() if v and "n" in v}
        out[st] = {s: v for s, v in good.items() if v["far"]}
        print("%-8s files %d, held %d, high >.3 %d, high >.1 %d, low <-.3 %d, any month off %d, 3+ months off %d, errors %d, %d s" % (st, len(ks), len(good), sum(v["yr"] > .3 for v in good.values()), sum(v["yr"] > .1 for v in good.values()), sum(v["yr"] < -.3 for v in good.values()),
              len(out[st]), sum(len(v["far"]) >= 3 for v in good.values()), sum(1 for v in got.values() if v and "err" in v), time.time() - t0), flush=True)
    print(seal(base64.b64encode(zlib.compress(json.dumps(out).encode(), 9)).decode(), CERT))


if __name__ == "__main__":
    main()
