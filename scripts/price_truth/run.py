"""Price truth: do the stored dividend-adjusted histories count every payout once?  Each stored line is held against the private second bank; steps
on which the stored line is the wrong one are taken out, after a copy of the file has gone to the private bucket.

  run.py check            reads only
  run.py dry              works the repair out, writes nothing
  run.py mend             repairs (weekly, .github/workflows/price-truth.yml); add store names to do only those
The log shows counts only; names and sizes are sealed or kept in the private bucket (price-truth/last.json)."""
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
PRIVATE = "justhodl-ops-private-857687956942"
MEND = ("risk", "sell", "stat", "quant", "pm", "rr", "builder", "hide")
# payouts that BOTH sources get wrong, from the company's own record: FMC gave 1.71986 shares of FMC Technologies for each share on Dec 31 2001
# a real crash that the stored line halves (MicroStrategy fell 62% on Mar 20 2000, the day it restated its accounts): the second source is right
REAL = {"MSTR": {"2000-03-20"}}
BOTH = {"FMC": {"2002-01-02": .62}}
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


def packed():
    """({name: {day: total return line}}, market {day: log move}, events {name: {day: {kinds}}}) of the second bank"""
    meta = js("explosive-bank/v1/meta.json")
    days, pack = meta["days"], {}

    def shard(a):
        z = np.load(io.BytesIO(s3().get_object(Bucket=BUCKET, Key="explosive-bank/v1/px-%s-%02d.npz" % a)["Body"].read()))
        nm, i0, n, ad, cl = z["names"], z["i0"], z["n"], z["a"], z["c"]
        off = np.concatenate([[0], np.cumsum(n)])
        return {str(t): (int(i0[k]), ad[off[k]:off[k + 1]], cl[off[k]:off[k + 1]]) for k, t in enumerate(nm)}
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
    i0, a = x[:2]
    return {days[i0 + i]: float(v) for i, v in enumerate(a) if v > 0}


def payouts(days, x):
    """{day: what the second source adds to the plain move of that day, in natural logs}"""
    i0, a, c = x[0], np.asarray(x[1], "f8"), np.asarray(x[2], "f8")
    with np.errstate(all="ignore"):
        p = np.diff(np.log(a)) - np.diff(np.log(c))
    return {days[i0 + 1 + int(i)]: float(p[i]) for i in np.flatnonzero(np.isfinite(p) & (np.abs(p) > .0005))}


def by_month(js_):
    """{month: (verdict, size)} of a judged daily line: the verdict of the month's largest step, the size of all of its steps"""
    m = {}
    for r in js_:
        m.setdefault(r["d"][:7], []).append(r)
    return {k: (max(v, key=lambda r: abs(r["s"]))["say"], sum(r["s"] for r in v)) for k, v in m.items()}


def look(st, doc, ln, ev, market, sure, pay):
    """(judged steps, sessions, whole gap) of one stored document"""
    rows, m = lines(doc)
    if st == "pm" or not rows:
        pts = [(x[0], x[1]) for x in doc["m"]] if isinstance(doc.get("m"), list) else sorted(m.items())
        return T.monthly(pts, ln, ev, market, sure, doc.get("last_day"), pay), 21 * len(pts), None
    z = T.ratio(rows, ln)
    if len(z) < 60:
        return None, 0, None
    if not T.same_company(z):
        return "other company", len(z), None
    return T.judge(z, T.steps(z, ev), ev, market, pay), len(z), z[-1][3] - z[0][3]


def swings(ln, me_days):
    """{month: the year's swing of the second line at that month's last close}, worked out as the picker does"""
    ds = sorted(ln)
    x = np.diff(np.log([ln[d] for d in ds]))
    last = {d[:7]: i for i, d in enumerate(ds)}
    return {ym: round(float(np.std(x[max(0, i - 251):i], ddof=1) * math.sqrt(252)), 4) for ym, i in last.items() if ym in me_days and i >= 151}


def mended(st, doc, fix, js_, ln, now):
    """the stored document with the wrong steps taken out; every other day keeps its own move, the newest close stays as it is"""
    new = dict(doc)
    size = [[d, round(s, 6)] for d, s in fix]
    if st == "pm":
        tail = [list(r) for r in doc.get("tail") or []]
        z = T.ratio([(r[0], r[1]) for r in tail], ln)
        jump = {b[0]: b[3] - a[3] for a, b in zip(z, z[1:])}
        exact = []
        for d, s in fix:                # inside the daily tail the step goes on its very day
            inside = [x for x in jump if x[:7] == d[:7]]
            exact.append((min(inside, key=lambda x: abs(jump[x] - s)) if tail and d >= tail[0][0] and inside else d, s))
        fix = sorted(exact)
        new["tail"] = [[r[0], short(r[1])] for r in T.put_right(tail, fix)]
        m = T.put_right(doc["m"], fix)
        shaky = {r["ym"] for r in js_ if r["say"] == "other" and abs(r["s"]) > .02}
        touched = set()
        for d, s in fix:
            if abs(s) > .01:
                y, k = int(d[:4]), int(d[5:7])
                touched |= {"%d-%02d" % (y + (k - 1 + i) // 12, (k - 1 + i) % 12 + 1) for i in range(13)}
        bad = {"%d-%02d" % (int(q[:4]) + (int(q[5:7]) - 1 + i) // 12, (int(q[5:7]) - 1 + i) % 12 + 1) for q in shaky for i in range(13)}
        sw = swings(ln, touched - bad)
        new["m"] = [[r[0], round(r[1], 6) if r[1] >= .01 else short(r[1]), sw.get(r[0][:7], r[2]) if r[2] is not None else r[2]] for r in m]
    else:
        new["rows"] = [[r[0], short(r[1]), *r[2:]] for r in T.put_right(doc["rows"], fix)]
    new["mended"] = {"at": now, "steps": (doc.get("mended") or {}).get("steps", []) + size}
    return new


def short(x):
    return float("%.9g" % x)


def main():
    do = sys.argv[1] if len(sys.argv) > 1 else "check"
    t0, now = time.time(), time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    days, pack, acts = packed()
    spy = line(days, pack["SPY"])
    ks = sorted(spy)
    market = {b: math.log(spy[b] / spy[a]) for a, b in zip(ks, ks[1:])}
    print("days", len(days), days[-1], "names", len(pack), round(time.time() - t0), "s", flush=True)
    out, known, report = {}, {}, {"at": now, "second": days[-1], "did": do, "stores": {}}
    for st in sys.argv[2:] or ("risk", "sell", "stat", "builder", "rr", "quant", "hide", "regime", "pm"):
        files = keys(STORES[st])
        with ThreadPoolExecutor(40) as ex:
            docs = list(ex.map(js, files))
        res, todo, tally = {}, [], {}
        for k, doc in zip(files, docs):
            s = k.rsplit("/", 1)[1][:-8]
            t = s.replace("-", ".")
            if t not in pack or not isinstance(doc, dict):
                continue
            ln, ev = line(days, pack[t]), acts.get(t, {})
            js_, n, whole = look(st, doc, ln, ev, market, known.get(s), payouts(days, pack[t]))
            if js_ == "other company":
                res[s] = {"other company": n}
                continue
            if not js_:
                continue
            for d, more in BOTH.get(s, {}).items():
                for r in js_:
                    if r["say"] == "own" and r["d"][:7] == d[:7] and abs(r["s"]) > .5:
                        r["s"] += more
            for r in js_:
                if any(abs(r["s"]) > .3 and (r["d"] == d or st == "pm" and r["d"][:7] == d[:7]) for d in REAL.get(s, ())):
                    r["say"] = "own"
            if st in ("risk", "sell", "stat"):
                known.setdefault(s, by_month(js_))
            fix = T.worth(js_)
            net = {w: sum(r["s"] for r in js_ if r["say"] == w) for w in ("own", "other", "open")}
            res[s] = {"yrs": round(n / 252, 1), "fix": round(100 * sum(x for _, x in fix), 2), "n": len(fix), "net": {w: round(100 * v, 2) for w, v in net.items()}, "all": whole and round(100 * whole, 2),
                      "st": [[r["d"], round(100 * r["s"], 2), r["say"], round(r["lead"], 1), round(100 * r.get("own", 0), 1), round(100 * r.get("oth", 0), 1), "+".join(r["ev"]), r.get("why", "")] for r in js_ if r["say"] != "open" or abs(r["s"]) > .01]}
            for r in js_:
                tally[r["say"]] = tally.get(r["say"], 0) + 1
            if fix:
                todo.append((k, s, t, doc, fix, js_, ln, ev))
        out[st] = res
        v = [res[x[1]] for x in todo]
        print("%-8s files %d, to put right %d (too high %d, too low %d; over .3 points a year high %d low %d), other company %d, steps %s, %d s" % (
            st, len(files), len(v), sum(x["fix"] < 0 for x in v), sum(x["fix"] > 0 for x in v), sum(x["fix"] / x["yrs"] < -.3 for x in v), sum(x["fix"] / x["yrs"] > .3 for x in v),
            sum("other company" in x for x in res.values()), tally, time.time() - t0), flush=True)
        report["stores"][st] = {"files": len(files), "names": {x[1]: [res[x[1]]["fix"], res[x[1]]["yrs"], res[x[1]]["n"]] for x in todo}}
        if do in ("mend", "dry") and todo and st in MEND:
            mend(st, todo, market, pack, days, known, now, do == "dry")
    if do == "mend":
        s3().put_object(Bucket=PRIVATE, Key="price-truth/%s.json" % now, Body=json.dumps(report).encode(), ContentType="application/json")
        s3().put_object(Bucket=PRIVATE, Key="price-truth/last.json", Body=json.dumps(report).encode(), ContentType="application/json")
    print(seal(base64.b64encode(zlib.compress(json.dumps(out).encode(), 9)).decode(), CERT))


def mend(st, todo, market, pack, days, known, now, dry):
    """copy the old file to the private bucket, write the repaired one, read it back and judge it again"""
    def one(x):
        k, s, t, doc, fix, js_, ln, ev = x
        new = mended(st, doc, fix, js_, ln, now)
        again = look(st, new, ln, ev, market, {k_: v for k_, v in known.get(s, {}).items() if v[0] != "own"}, payouts(days, pack[t]))
        left = [] if isinstance(again[0], str) or not again[0] else T.worth(again[0])
        left = sum(abs(v) for _, v in left)
        if abs(new["m"][-1][1] / doc["m"][-1][1] - 1) > 1e-4 if st == "pm" else new["rows"][-1][1] != short(doc["rows"][-1][1]):
            return s, "the newest close moved", left
        if left > max(.05, .25 * sum(abs(v) for _, v in fix)):
            return s, "does not settle", left
        if dry:
            return s, "would write", left
        h = s3().head_object(Bucket=BUCKET, Key=k)
        s3().copy_object(Bucket=PRIVATE, Key="backups/price-truth-%s/%s" % (now, k), CopySource={"Bucket": BUCKET, "Key": k})
        c = s3().head_object(Bucket=PRIVATE, Key="backups/price-truth-%s/%s" % (now, k))
        if c["ContentLength"] != h["ContentLength"]:
            return s, "copy failed", left
        keep = {a: h[a] for a in ("ContentType", "CacheControl", "ContentEncoding") if h.get(a)}
        body = gzip.compress(json.dumps(new, separators=(",", ":")).encode(), mtime=0)
        s3().put_object(Bucket=BUCKET, Key=k, Body=body, IfMatch=h["ETag"], **keep)
        back = js(k)
        return s, "written" if back == json.loads(json.dumps(new)) else "read back differs", left
    with ThreadPoolExecutor(16) as ex:
        r = list(ex.map(one, todo))
    n = {}
    for _, w, _l in r:
        n[w] = n.get(w, 0) + 1
    print("   ", st, n, "largest rest %.4f" % max(x[2] for x in r), flush=True)
    print("    unsettled:", len([x for x in r if x[1] not in ("written", "would write")]), flush=True)
    print(seal(base64.b64encode(zlib.compress(json.dumps(r).encode(), 9)).decode(), CERT))


if __name__ == "__main__":
    main()
