#!/usr/bin/env python3
"""ops 19628 - Asset returns repaired at its source: every payout of a fund counted once (coordinator's ask of Dec 30 2026, after XLU looked 3.3 points a
year too good).  1. a copy of every old bank file and published document goes to the private bucket, read back before anything is written  2. the
repository's own engine runs once  3. every fund's months are held against Sharadar's adjusted closes again  4. what changed in the published tables is
listed: counts in the clear, figures sealed.  Undo: copy the backup folder back."""
from datetime import datetime, timezone
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared", "aws/lambdas/justhodl-asset-returns/source"):
    sys.path.insert(0, str(ROOT / p))
NAME, BUCKET, PRIV = "ops_19628_asset_returns_repair", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
DOCS = ("data/asset-returns.json", "data/asset-returns/history.json", "data/asset-returns/_state.json", "data/asset-risk.json", "data/asset-risk/history.json", "data/fx-matrix.json", "data/fx-matrix/history.json")
CERT = """-----BEGIN CERTIFICATE-----
MIIEGTCCAoGgAwIBAgIUSm2AYVFBqoThHwb1Bf4g2yptkJswDQYJKoZIhvcNAQEL
BQAwHDEaMBgGA1UEAwwRb3BzLXNlYWxlZC1yZXBvcnQwHhcNMjYxMjMwMTc0MzI3
WhcNMjcwMjI4MTc0MzI3WjAcMRowGAYDVQQDDBFvcHMtc2VhbGVkLXJlcG9ydDCC
AaIwDQYJKoZIhvcNAQEBBQADggGPADCCAYoCggGBAL1p0yv52xzTE+s7Gd8VMS+4
REsPt2MPKlbeBMsE73xy3rcgu2CrOKLXKKe5bXvddZNP49AyQhXwlfJLDGujxu/u
fQsk4k+dE4n/5TJ5NDXzJ38Jq4knv3dDBIh6l0Z4aSZjZIs16Q/YM98iFhHRd8gx
mr5XJRqU8VkS+rmUnin1fkf3VU7tHXiPxt4isTu6+cLFkgXWQlhMTj/pGLowJHyB
MmJrmul+IMRr+U3VDnXMR74mqhnEfYvPJ6UDgr0mySP5YPTcTTkUeDGLRRL8kBM8
dtQacWH4Iy8dVCr9eHtB7N+V9g7JnFnTHGqFYLjbJQ6q7HvyEbYlugDDJBZXcMYb
SoexYglPDISCcQd0WidJ5nmx/ATdiOVPSAz9KLRBX3of88FBYDl0Pu6pqxr+t19j
53Hg8WbsPN+KQ0yCBB34kEDtF2QWQn3rC/2u9+ZTK40jhfEPBNrE0ROhaQrDMJvv
jLUpwtdWmfpGVUUglwQYvfEGeObMnU+9MeugKLc1XwIDAQABo1MwUTAdBgNVHQ4E
FgQUzerDFkbO+nowkr+Ltm2dkVhXf1cwHwYDVR0jBBgwFoAUzerDFkbO+nowkr+L
tm2dkVhXf1cwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAYEAAXeV
hlA+6cPdHww75+BYT/oQ2d6BhWF31qWyxeNlcIc/lJPJuuEv1BiLu+cctbuP6oHM
jl6mv4z5TDP71MB7xHqb61tO7tGDKgI7amxBYTiu1ZBEWoXgtApGREFhWkliGf0o
jzLwcDNftL1qylMVJASJ+YQvNyGkfxBXav2oVEhVdG59R44+vt4OFqa0/dCpotta
uafpxagvn1kG0qVdd8GWJpV2e/RgUPXC2uQW3/9ksbOHrXEvrB7rrUZ1dBYGmZyh
yu4g9LKg2UYY0YIQInKKMvpDe+r0cCgURK1Lo1lZnTpfh19t175xvEVcY5TFkd5l
S5UfHEAEWOBnwKpwX92YWKDZVbVNg4AYJTChUcNj7h9Gwp0poRfIIdn6HEdc6NI+
LMVeAWI4/e8cfI4TpV3G3v/yP24pV59fqt/kx5b4CoMw+5KhCY9MHs2UvXlySn0W
Y2jUJP6eORLsGY+oUo9MZh65bE3O2nU+hJP0Y+DHrtqwE462OyPTKN5hA5Ii
-----END CERTIFICATE-----
"""


def months(rows):
    out = {}
    for d, v in rows:
        out[d[:7]] = v
    ks = sorted(out)
    return {b: 100 * (out[b] / out[a] - 1) for a, b in zip(ks, ks[1:])}


def main():
    from ops_report import report
    from sealed_report import seal
    import boto3
    from botocore.config import Config
    import lambda_function as L
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40))

    def body(k):
        return s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()

    def read(raw):
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    fails = []
    with report(NAME) as r:
        keys = list(DOCS)
        for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=L.BANK):
            keys += [o["Key"] for o in p.get("Contents", [])]
        old = {k: body(k) for k in keys}
        home = "backups/asset-returns-%s/" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        with ThreadPoolExecutor(16) as ex:
            list(ex.map(lambda k: s3.put_object(Bucket=PRIV, Key=home + k, Body=old[k]), keys))
            back = list(ex.map(lambda k: s3.get_object(Bucket=PRIV, Key=home + k)["Body"].read() == old[k], keys))
        if not all(back):
            r.fail("the copy does not read back the same; nothing was written")
            sys.exit(1)
        r.ok("copy of %d files kept in %s, read back the same" % (len(keys), home))
        t0 = time.time()
        out = L.lambda_handler()
        r.log("engine %s: %s, %.0f s" % (L.VERSION, {k: v for k, v in out.items()}, time.time() - t0))
        new = {k: body(k) for k in keys}
        st = read(new["data/asset-returns/_state.json"])
        kinds = {}
        for t, n in st["notes"].items():
            kinds.setdefault(n, []).append(t)
        r.log("notes: %s" % {k: len(v) for k, v in kinds.items()})
        funds = [a[0] for a in L.U.ASSETS if not L.price_only(a[0])]
        truth, sfp = {}, read(body("sharadar-bank/m/sfp.json.gz"))["t"]
        for t in funds:
            q = sfp.get(t) or {}
            ks = sorted(k for k in q if q[k][1])[:-1]
            truth[t] = {b: 100 * (q[b][1] / q[a][1] - 1) for a, b in zip(ks, ks[1:])}
        res = {}
        for t in funds:
            k = L.bank_key(t)
            res[t] = {}
            for lab, src in (("old", old), ("new", new)):
                m = months(read(src[k])["rows"])
                both = [z for z in m if z in truth[t] and z >= "1998-02"]
                g = 1.0
                for z in both:
                    g *= (1 + m[z] / 100) / (1 + truth[t][z] / 100)
                res[t][lab] = {"n": len(both), "off": len([1 for z in both if abs(m[z] - truth[t][z]) > .3]), "yearly": round(100 * (g ** (12 / max(1, len(both))) - 1), 3)}
        far = [t for t in funds if abs(res[t]["new"]["yearly"]) > .1]
        (r.ok if not far else r.fail)("funds more than 0.1 points a year from the second source: before %d, now %s" % (len([1 for t in funds if abs(res[t]["old"]["yearly"]) > .1]), far))
        fails += far
        a, b = read(old[DOCS[0]]), read(new[DOCS[0]])
        A, B = {x["sym"]: x for x in a["assets"]}, {x["sym"]: x for x in b["assets"]}
        if len(B) != len(A):
            fails.append("assets %d, were %d" % (len(B), len(A)))
        moved = {p["id"]: [(t, A[t]["ret"].get(p["id"]), B[t]["ret"].get(p["id"])) for t in B if t in A and abs((A[t]["ret"].get(p["id"]) or 0) - (B[t]["ret"].get(p["id"]) or 0)) > .15] for p in b["periods"]}
        r.log("returns that changed by more than 0.15 points, by window: %s" % {k: len(v) for k, v in moved.items()})
        qa, qb = {x["sym"]: x for x in a["quilt"]["rows"]}, {x["sym"]: x for x in b["quilt"]["rows"]}
        years = [y for y in b["quilt"]["years"] if a["quilt"]["ranks"].get(y) != b["quilt"]["ranks"].get(y)]
        r.log("calendar-year table: years whose order changed %s" % years)
        lead = {p: (a["leaders"][p], b["leaders"][p]) for p in b["leaders"] if [x[0] for x in a["leaders"][p]["top"]] != [x[0] for x in b["leaders"][p]["top"]] or [x[0] for x in a["leaders"][p]["bottom"]] != [x[0] for x in b["leaders"][p]["bottom"]]}
        r.log("windows whose five best or worst changed: %s" % sorted(lead))
        c, d = ({x["sym"]: x for x in read(z["data/asset-risk.json"])["assets"]} for z in (old, new))
        pack = {"funds": res, "moved": moved, "lead": lead, "ranks": {y: (a["quilt"]["ranks"].get(y), b["quilt"]["ranks"].get(y)) for y in years}, "ann": {t: (qa[t]["ann"], qb[t]["ann"]) for t in qb if t in qa and qa[t]["ann"] != qb[t]["ann"]},
                "risk": {t: (c[t]["dd"], d[t]["dd"], c[t]["risk"], d[t]["risk"]) for t in d if t in c and (t in ("XLU", "XLB", "XLE", "QUAL", "RSP", "SPY"))}, "notes": kinds, "home": home}
        (ROOT / "aws/ops/reports/latest/ops_19628_sealed.md").write_text(seal(base64.b64encode(gzip.compress(json.dumps({"docs": pack, "shots": {}}).encode())).decode(), CERT))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
