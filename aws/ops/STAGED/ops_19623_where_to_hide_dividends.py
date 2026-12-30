#!/usr/bin/env python3
"""ops 19623 - read only: which names of Where to hide carry closes without their dividends?  Every ranked name that asset-returns-bank or the
other FMP banks also hold is worked out again from those closes; the names come out sealed, only counts stand here in the clear."""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared", "aws/lambdas/justhodl-where-to-hide/source"):
    sys.path.insert(0, str(ROOT / p))
NAME, BUCKET = "ops_19623_where_to_hide_dividends", "justhodl-dashboard-live"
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


def main():
    from ops_report import report
    from sealed_report import seal
    import boto3
    from botocore.config import Config
    import wh_core as C
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40))

    def get(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    with report(NAME) as r:
        doc, every = get("data/where-to-hide.json"), get("data/where-to-hide/all.json")
        c = {k: i for i, k in enumerate(every["cols"])}
        by, cs = {x[0]: x for x in every["rows"]}, [x for x in doc["crises"] if x["id"] in every["crises"]]
        held = set()
        for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="asset-returns-bank/"):
            held |= {o["Key"].split("/")[-1][:-8] for o in p.get("Contents", []) if o["Key"].endswith(".json.gz")}
        both = sorted(held & set(by))
        r.log("names %d, in the second bank %d, both %d" % (len(by), len(held), len(both)))

        def one(t):
            try:
                rows = [x for x in get("asset-returns-bank/%s.json.gz" % t)["rows"] if x[0] <= doc["as_of"] and x[1]]
                again = C.table([x[0] for x in rows], [x[1] for x in rows], cs)
                return t, [(q["id"], a, b) for a, b, q in zip(again, by[t][c["cr"]], cs) if a and b]
            except Exception as e:  # noqa: BLE001
                return t, repr(e)[:120]
        with ThreadPoolExecutor(24) as ex:
            out = list(ex.map(one, both))
        good = [(t, v) for t, v in out if not isinstance(v, str)]
        off = [(t, [z for z in v if abs(z[1][0] - z[2][0]) > .6]) for t, v in good]
        off = [(t, z) for t, z in off if z]
        r.log("read %d, failed %d, with a figure more than 0.6 points off: %d, with three or more: %d" % (len(good), len(out) - len(good), len(off), len([1 for _t, z in off if len(z) >= 3])))
        (ROOT / "aws/ops/reports/latest/ops_19623_sealed.md").write_text(seal(base64.b64encode(gzip.compress(json.dumps({"docs": {"off": off, "cols": every["cols"], "late": [(t, v[-1]) for t, v in good if v and v[-1][0] == cs[-1]["id"]], "bad": [x for x in out if isinstance(x[1], str)][:20]}, "shots": {}}).encode())).decode(), CERT))


if __name__ == "__main__":
    main()
