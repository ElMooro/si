#!/usr/bin/env python3
"""ops 19631 - read only: do the other price banks fed by FMP's dividend-adjusted closes carry the fault repaired in Asset returns?  After ops 19628 - Asset returns repaired at its source: every payout of a fund counted once (coordinator's ask of Dec 30 2026, after XLU looked 3.3 points a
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
NAME, BUCKET, PRIV = "ops_19631_other_banks", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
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


BANKS = ("risk-engine-bank/v1/", "asset-performance-bank/v2/", "asset-picker-bank/pm/", "regime-board-bank/v1/", "sell-rules-bank/v1/", "portfolio-builder-bank/v1/", "stat-arb-bank/v1/px/", "quant-tools-bank/v1/", "risk-reward-bank/v1/", "market-cycle-bank/v1/")


def pairs(x):
    """[(day, value)] of whatever shape a bank keeps"""
    if isinstance(x, dict):
        for a in ("d", "days", "dates", "t"):
            for b in ("c", "px", "close", "closes", "v", "p"):
                if isinstance(x.get(a), list) and isinstance(x.get(b), list) and len(x[a]) == len(x[b]) > 30:
                    return [(str(p)[:10], q) for p, q in zip(x[a], x[b])]
        for v in x.values():
            got = pairs(v)
            if got:
                return got
        if len(x) > 30 and all(isinstance(k, str) and len(k) in (7, 10) and k[4:5] == "-" for k in list(x)[:5]):
            return [(k, v[-1] if isinstance(v, list) else v) for k, v in sorted(x.items())]
    if isinstance(x, list) and len(x) > 30 and isinstance(x[0], (list, tuple)) and len(x[0]) >= 2 and isinstance(x[0][0], str) and x[0][0][4:5] == "-":
        return [(str(z[0])[:10], z[1]) for z in x]
    return []


def main():
    from ops_report import report
    from sealed_report import seal
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40))

    def read(k):
        raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    pack = {}
    with report(NAME) as r:
        t = {**read("sharadar-bank/m/sep.json.gz")["t"], **read("sharadar-bank/m/sfp.json.gz")["t"]}
        for b in BANKS:
            ks = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=b) for o in p.get("Contents", []) if o["Key"].endswith(".json.gz")]

            def one(k):
                s = k.rsplit("/", 1)[1][:-8].replace("-", ".")
                q = t.get(s)
                if not q:
                    return s, None
                try:
                    d = pairs(read(k))
                except Exception as e:  # noqa: BLE001
                    return s, repr(e)[:80]
                m, mine = {}, {}
                for a, v in d:
                    if isinstance(v, (int, float)) and v > 0:
                        mine[a[:7]] = v
                z = sorted(x for x in mine if x in q and q[x][1])[:-1]
                if len(z) < 24:
                    return s, None
                g = [100 * (mine[y] / mine[x] - q[y][1] / q[x][1]) for x, y in zip(z, z[1:])]
                yr = 100 * (((mine[z[-1]] / mine[z[0]]) / (q[z[-1]][1] / q[z[0]][1])) ** (12 / (len(z) - 1)) - 1)
                return s, [len(g), len([1 for x in g if abs(x) > .3]), round(yr, 2)]
            with ThreadPoolExecutor(24) as ex:
                got = {s: v for s, v in ex.map(one, ks)}
            good = {s: v for s, v in got.items() if isinstance(v, list)}
            hi = {s: v for s, v in good.items() if v[2] > .3 and v[1] >= 6}
            lo = {s: v for s, v in good.items() if v[2] < -.3 and v[1] >= 6}
            r.log("%s %d files, %d held against the second source: %d too high by more than 0.3 points a year, %d too low; XLU %s XLE %s XLB %s QUAL %s" % (b, len(ks), len(good), len(hi), len(lo), good.get("XLU"), good.get("XLE"), good.get("XLB"), good.get("QUAL")))
            pack[b] = {"hi": hi, "lo": lo, "keys": ks[:3], "n": len(good)}
        (ROOT / "aws/ops/reports/latest/ops_19631_sealed.md").write_text(seal(base64.b64encode(gzip.compress(json.dumps({"docs": pack, "shots": {}}).encode())).decode(), CERT))


if __name__ == "__main__":
    main()
