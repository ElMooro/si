#!/usr/bin/env python3
"""ops 19629 - the two engines that rank or test on asset-returns-bank run once on the repaired lines: Asset picker and Market cycle.  Their documents
are copied to the private bucket first; what changed in rankings and tests is listed (verdicts in the clear, tables sealed)."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared", "aws/lambdas/justhodl-asset-returns/source"):
    sys.path.insert(0, str(ROOT / p))
NAME, BUCKET, PRIV = "ops_19629_asset_returns_readers", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
SECT = ("XLK", "XLF", "XLV", "XLE", "XLI", "XLP", "XLY", "XLU", "XLB")
DOCS = {"justhodl-asset-picker": ["data/asset-picker.json", "data/asset-picker/record.json", "data/asset-picker/ideas.json", "data/asset-picker/live.json"],
        "justhodl-market-cycle": ["data/market-cycle.json", "data/market-cycle/history.json"] + ["data/market-cycle/a/%s.json" % x for x in SECT]}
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
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=930, retries={"max_attempts": 0}))

    def body(k):
        try:
            return s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
        except s3.exceptions.NoSuchKey:
            return None

    def read(raw):
        return None if raw is None else json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    import lambda_function as L
    fails, pack = [], {}
    with report(NAME) as r:
        z = L.lambda_handler()                                       # today's close on the repaired lines, before the readers take them
        r.log("Asset returns %s after the close: %s" % (L.VERSION, z))
        now, was = ({x[0]: x[1] for x in read(w)["rows"]} for w in (body(L.bank_key("DBC")), s3.get_object(Bucket=PRIV, Key="backups/asset-returns-20261230T201441Z/" + L.bank_key("DBC"))["Body"].read()))
        days = sorted(d for d in was if d >= "2026-11-20")
        r.log("DBC day moves, old line and new: %s" % [(b, round(100 * (was[b] / was[a] - 1), 2), round(100 * (now[b] / now[a] - 1), 2)) for a, b in zip(days, days[1:]) if a in now and b in now and abs(was[b] / was[a] - now[b] / now[a]) > .002])
        home = "backups/asset-returns-readers-%s/" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        for fn, keys in DOCS.items():
            old = {k: body(k) for k in keys}
            for k, v in old.items():
                if v is not None:
                    s3.put_object(Bucket=PRIV, Key=home + k, Body=v)
            t0 = time.time()
            try:
                a = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
                out, bad = a["Payload"].read().decode(), a.get("FunctionError")
            except Exception as e:  # noqa: BLE001
                out, bad = repr(e)[:200], True
            (r.fail if bad else r.ok)("%s ran %.0f s: %s" % (fn, time.time() - t0, out[:500]))
            if bad:
                fails.append(fn)
                continue
            new = {k: body(k) for k in keys}
            pack[fn] = {k: [read(old[k]), read(new[k])] for k in keys}
        p = pack.get("justhodl-asset-picker")
        if p:
            a, b = p["data/asset-picker.json"]
            r.log("asset picker top keys %s" % sorted(b))
        r.log("copies in %s" % home)
        (ROOT / "aws/ops/reports/latest/ops_19629_sealed.md").write_text(seal(base64.b64encode(gzip.compress(json.dumps({"docs": pack, "shots": {}}).encode())).decode(), CERT))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
