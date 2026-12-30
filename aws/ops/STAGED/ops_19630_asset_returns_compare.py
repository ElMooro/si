#!/usr/bin/env python3
"""ops 19630 - read only: Asset returns before and after its repair, both cut at the same close.  After ops 19628 - Asset returns repaired at its source: every payout of a fund counted once (coordinator's ask of Dec 30 2026, after XLU looked 3.3 points a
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
NAME, BUCKET, PRIV = "ops_19630_asset_returns_compare", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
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


CUT, HOME = "2026-12-29", "backups/asset-returns-20261230T201441Z/"


def main():
    from ops_report import report
    from sealed_report import seal
    import boto3
    from botocore.config import Config
    import lambda_function as L
    U, s3 = L.U, boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40))

    def read(b, k):
        raw = s3.get_object(Bucket=b, Key=k)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    syms = list(dict.fromkeys(x for a in U.ASSETS for x in (a[0], a[3]) if x))
    with report(NAME) as r:
        side = {}
        for lab, b, pre in (("old", PRIV, HOME), ("new", BUCKET, "")):
            with ThreadPoolExecutor(16) as ex:
                got = dict(zip(syms, ex.map(lambda t: read(b, pre + L.bank_key(t)), syms)))
            ser = {t: [x for x in L.A.clean(g["rows"]) if x[0] <= CUT] for t, g in got.items()}
            bas = {t: g.get("basis") for t, g in got.items()}
            side[lab] = (L.build_assets(ser, bas, CUT)[0], L.build_risk(ser, bas, CUT)[0])
        (a, ra), (b, rb) = side["old"], side["new"]
        A, B = {x["sym"]: x for x in a["assets"]}, {x["sym"]: x for x in b["assets"]}
        moved = {p["id"]: [(t, A[t]["ret"].get(p["id"]), B[t]["ret"].get(p["id"])) for t in B if abs((A[t]["ret"].get(p["id"]) or 0) - (B[t]["ret"].get(p["id"]) or 0)) > .05] for p in b["periods"]}
        r.log("returns that changed by more than 0.05 points, by window: %s" % {k: v for k, v in moved.items() if v})
        rk = {y: (a["quilt"]["ranks"][y], b["quilt"]["ranks"][y]) for y in b["quilt"]["years"] if a["quilt"]["ranks"][y] != b["quilt"]["ranks"][y]}
        r.log("calendar-year table, places that changed: %s" % {y: [(i + 1, p, q) for i, (p, q) in enumerate(zip(*v)) if p != q] for y, v in rk.items()})
        lead = {p: (a["leaders"][p], b["leaders"][p]) for p in b["leaders"] if [[x[0] for x in a["leaders"][p][k]] for k in ("top", "bottom")] != [[x[0] for x in b["leaders"][p][k]] for k in ("top", "bottom")]}
        r.log("five best or worst changed: %s" % lead)
        qa, qb = {x["sym"]: x for x in a["quilt"]["rows"]}, {x["sym"]: x for x in b["quilt"]["rows"]}
        r.log("yearly rate since 1996 in the calendar table: %s" % {t: (qa[t]["ann"], qb[t]["ann"]) for t in qb if qa[t]["ann"] and abs(qa[t]["ann"]["pct"] - qb[t]["ann"]["pct"]) >= .05})
        ka, kb = {x["sym"]: x for x in ra["assets"]}, {x["sym"]: x for x in rb["assets"]}
        r.log("deepest fall and risk windows changed: %s" % {t: ({k: v for k, v in ka[t]["dd"].items() if v != kb[t]["dd"].get(k)}, {k: kb[t]["dd"].get(k) for k, v in ka[t]["dd"].items() if v != kb[t]["dd"].get(k)}, ka[t]["risk"], kb[t]["risk"]) for t in ("XLU", "XLB", "XLE", "QUAL", "RSP")})
        r.log("deepest fall of the others that moved by 0.5 points or more: %s" % {t: (ka[t]["dd"].get("worst"), kb[t]["dd"].get("worst")) for t in kb if t not in ("XLU", "XLB", "XLE", "QUAL", "RSP") and isinstance(ka[t]["dd"].get("worst"), (int, float)) and abs(ka[t]["dd"]["worst"] - kb[t]["dd"]["worst"]) >= .5})
        r.log("S&P 500 falls of 10%% or more the same: %s" % (ra["spx"]["declines"] == rb["spx"]["declines"]))


if __name__ == "__main__":
    main()
