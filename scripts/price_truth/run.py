"""Price truth, lab pass: where do the price stores part from the private second bank, and on which kind of day?  Reads only."""
import base64
import gzip
import io
import json
import math
import sys
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "aws/shared"), str(ROOT / "aws/ops/checks")]
from sealed_report import seal  # noqa: E402
import truth as T  # noqa: E402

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


def packed():
    """({name: {day: total return line}}, market {day: log move}, events {name: {day: {kinds}}}) of the second bank"""
    meta = js("explosive-bank/v1/meta.json")
    days, pack = meta["days"], {}

    def shard(a):
        z = np.load(io.BytesIO(s3().get_object(Bucket=BUCKET, Key="explosive-bank/v1/px-%s-%02d.npz" % a)["Body"].read()))
        nm, i0, n, ad = z["names"], z["i0"], z["n"], z["a"]
        off = np.concatenate([[0], np.cumsum(n)])
        return {str(t): (int(i0[k]), ad[off[k]:off[k + 1]]) for k, t in enumerate(nm)}
    for kind in ("sep", "sfp"):
        with ThreadPoolExecutor(6) as ex:
            for d in ex.map(shard, [(kind, k) for k in range(meta["shards"][kind])]):
                pack.update(d)
    acts = {}
    for d, a, t, _, v, *_x in js("sharadar-bank/actions.json.gz")["rows"]:
        if a in ("dividend", "spinoffdividend", "split", "spinoff", "adrratiosplit", "spunofffrom"):
            acts.setdefault(t, {}).setdefault(d, set()).add(a)
    return days, pack, acts


def line(days, x):
    i0, a = x
    return {days[i0 + i]: float(v) for i, v in enumerate(a) if v > 0}


def by_month(js_):
    """{month: (verdict, size)} of a judged daily line: the verdict of the month's largest step, the size of all of its steps"""
    m = {}
    for r in js_:
        m.setdefault(r["d"][:7], []).append(r)
    return {k: (max(v, key=lambda r: abs(r["s"]))["say"], sum(r["s"] for r in v)) for k, v in m.items()}


def look(st, doc, ln, ev, market, sure):
    """(judged steps, sessions, whole gap) of one stored document"""
    rows, m = lines(doc)
    if st == "pm" or not rows:
        pts = [(x[0], x[1]) for x in doc["m"]] if isinstance(doc.get("m"), list) else sorted(m.items())
        js_ = T.monthly(pts, ln, ev, market, sure, doc.get("last_day"))
        return js_, 21 * len(pts), None
    z = T.ratio(rows, ln)
    if len(z) < 60:
        return None, 0, None
    if not T.same_company(z):
        return "other company", len(z), None
    return T.judge(z, T.steps(z, ev), ev, market), len(z), z[-1][3] - z[0][3]


def main():
    t0 = time.time()
    days, pack, acts = packed()
    spy = line(days, pack["SPY"])
    ks = sorted(spy)
    market = {b: math.log(spy[b] / spy[a]) for a, b in zip(ks, ks[1:])}
    print("days", len(days), days[-1], "names", len(pack), round(time.time() - t0), "s", flush=True)
    out, known = {}, {}
    only = sys.argv[2:]
    for st in only or ("risk", "sell", "stat", "builder", "rr", "quant", "hide", "regime", "pm"):
        files = keys(STORES[st])
        with ThreadPoolExecutor(40) as ex:
            docs = list(ex.map(js, files))
        res, tally, old, novol, months = {}, {}, 0, 0, 0
        for k, doc in zip(files, docs):
            s = k.rsplit("/", 1)[1][:-8]
            t = s.replace("-", ".")
            if t not in pack or not isinstance(doc, dict):
                continue
            rows, m = lines(doc)
            old += bool((rows and rows[0][0] < "1997-12-01" and st != "pm") or (m and min(m) < "1997-12"))
            if st == "pm":
                v = [x[2] for x in doc.get("m") or []][12:]
                months += len(v)
                novol += sum(x is None for x in v)
            js_, n, whole = look(st, doc, line(days, pack[t]), acts.get(t, {}), market, known.get(s))
            if js_ == "other company":
                res[s] = {"other company": n}
                continue
            if not js_:
                continue
            if st in ("risk", "sell", "stat"):
                known.setdefault(s, by_month(js_))
            fix = T.worth(js_)
            net = {w: sum(r["s"] for r in js_ if r["say"] == w) for w in ("own", "other", "open")}
            res[s] = {"yrs": round(n / 252, 1), "fix": round(100 * sum(x for _, x in fix), 2), "net": {w: round(100 * v, 2) for w, v in net.items()}, "all": whole and round(100 * whole, 2),
                      "st": [[r["d"], round(100 * r["s"], 2), r["say"], round(r["lead"], 1), round(100 * r.get("own", 0), 1), round(100 * r.get("oth", 0), 1), "+".join(r["ev"]), r.get("why", "")] for r in js_ if r["say"] != "open" or abs(r["s"]) > .01]}
            for r in js_:
                tally[r["say"]] = tally.get(r["say"], 0) + 1
        out[st] = res
        fix = [v for v in res.values() if v.get("fix")]
        print("%-8s files %d, to put right %d (too high %d, too low %d; over .3 points a year high %d low %d), other company %d, steps %s, reach before 1998: %d, months without a swing %d of %d, %d s" % (
            st, len(files), len(fix), sum(v["fix"] < 0 for v in fix), sum(v["fix"] > 0 for v in fix), sum(v["fix"] / v["yrs"] < -.3 for v in fix), sum(v["fix"] / v["yrs"] > .3 for v in fix),
            sum("other company" in v for v in res.values()), tally, old, novol, months, time.time() - t0), flush=True)
    print(seal(base64.b64encode(zlib.compress(json.dumps(out).encode(), 9)).decode(), CERT))


if __name__ == "__main__":
    if sys.argv[1:2] == ["dump"]:
        import dump
        dump.main()
    else:
        main()
