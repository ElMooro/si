#!/usr/bin/env python3
"""ops 19624 - read only: do the bank's adjusted closes carry every payout in full?  On the pay dates of twelve months between 2002 and 2026, for
every stock and fund: the step in (adjusted close / close) against the payout itself.  Counts in the clear, names sealed."""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from statistics import median
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared", "aws/lambdas/justhodl-where-to-hide/source"):
    sys.path.insert(0, str(ROOT / p))
NAME, BUCKET = "ops_19624_where_to_hide_payouts", "justhodl-dashboard-live"
MONTHS = ("2002-03", "2002-12", "2006-06", "2009-03", "2011-09", "2014-06", "2016-06", "2018-12", "2021-06", "2023-12", "2025-06", "2026-06")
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
        acts = get("sharadar-bank/actions.json.gz")
        r.log("actions columns %s, rows %d" % (acts.get("columns"), len(acts["rows"])))
        pay, split = {}, {}
        for x in acts["rows"]:
            if isinstance(x[4], (int, float)) and x[4] > 0:
                if x[1] in C.PAID and x[0][:7] in MONTHS:
                    pay.setdefault(x[0], []).append((x[2], x[4]))
                elif x[1] in C.SPLIT:
                    split.setdefault(x[2], []).append((x[0], x[4]))
        r.log("pay dates %d, payouts %d, names that split %d" % (len(pay), sum(map(len, pay.values())), len(split)))
        docs = {"cols": acts.get("columns")}
        for kind in ("sfp", "sep"):
            days = []
            for m in MONTHS:
                y = int(m[:4]) * 12 + int(m[5:]) - 2
                for q in ("%04d-%02d" % (y // 12, y % 12 + 1), m):
                    days += [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="sharadar-bank/%s/d/%s/%s" % (kind, q[:4], q)).get("Contents", [])]
            days = sorted(set(days))
            with ThreadPoolExecutor(24) as ex:
                book = dict(zip([k[-18:-8] for k in days], ex.map(get, days)))
            ds, per, seen = sorted(book), {}, 0
            r.log("%s: %d days read" % (kind, len(ds)))
            for d, items in pay.items():
                if d not in book or ds.index(d) == 0:
                    continue
                a, b = book[ds[ds.index(d) - 1]], book[d]
                for t, v in items:
                    p, q = a.get(t), b.get(t)
                    if not p or not q or len(p) < 6 or not all((p[3], p[5], q[3], q[5])):
                        continue
                    later = 1.0
                    for at, f in split.get(t, []):
                        if at > d:
                            later *= f
                    seen += 1
                    step = 1 - (p[5] / p[3]) / (q[5] / q[3])
                    per.setdefault(t, []).append((d, round(step * p[3], 4), v, round(later, 4)))
            plain, after = {t: x for t, x in per.items() if all(z[3] == 1 for z in x)}, {t: x for t, x in per.items() if any(z[3] != 1 for z in x)}
            for lab, g in (("never split since", plain), ("split later", after)):
                k = {t: median(z[1] / z[2] for z in x if z[3] != 1 or lab[0] == "n") for t, x in g.items()}
                r.log("%s, %s: %d names; payout counted / payout paid: within 10%% %d, under %d, over %d, near zero %d" % (kind, lab, len(k), len([1 for x in k.values() if .9 <= x <= 1.1]), len([1 for x in k.values() if .1 <= x < .9]), len([1 for x in k.values() if x > 1.1]), len([1 for x in k.values() if x < .1])))
            docs[kind] = {"after": after, "plain_off": {t: x for t, x in plain.items() if not .9 <= median(z[1] / z[2] for z in x) <= 1.1}}
        (ROOT / "aws/ops/reports/latest/ops_19624_sealed.md").write_text(seal(base64.b64encode(gzip.compress(json.dumps({"docs": docs, "shots": {}}).encode())).decode(), CERT))


if __name__ == "__main__":
    main()
