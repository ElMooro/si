#!/usr/bin/env python3
"""ops 19620 - the first live run of justhodl-where-to-hide (Khalid Dec 30 17:17 UTC: "add another engine and page called where to hide
for stocks and etfs and asset classes that are the least volatile and they dump the least during any crisis").

  1. waits until the engine is deployed at the version in the repository
  2. retries 0; its daily schedule goes into the bucket's schedule manifest (backup in the private bucket) and is on
  3. runs it once and checks the asset classes against what is known of them (public series, printed)
  4. seals the page's documents for the session that builds the page: names from the licensed bank never stand here in the clear"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "ops" / "checks"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-where-to-hide" / "source")]
NAME, FN = "ops_19620_where_to_hide_first_run", "justhodl-where-to-hide"
BUCKET, PRIV, T0 = "justhodl-dashboard-live", "justhodl-ops-private-857687956942", time.time()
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
    import boto3
    from botocore.config import Config
    from ops_report import report
    from sealed_report import seal
    import lambda_function as E
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:3000])
            if not ok:
                fails.append(text)
            return ok
        s3, sch = boto3.client("s3", region_name="us-east-1"), boto3.client("scheduler", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=640, retries={"max_attempts": 0}))

        def deployed():
            try:
                g = lam.get_function(FunctionName=FN)
                if g["Configuration"].get("LastUpdateStatus") != "Successful" or g["Configuration"]["State"] != "Active":
                    return False
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
                return '"%s"' % E.VERSION in z.read("lambda_function.py").decode()
            except Exception:  # noqa: BLE001
                return False
        while not deployed() and time.time() - T0 < 900:
            time.sleep(10)
        if not check(deployed(), "%s %s is deployed" % (FN, E.VERSION)):
            sys.exit(1)
        lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
        mine = [x for x in json.loads((ROOT / "config/schedule-manifest.json").read_text())["schedules"] if x["name"] == FN + "-daily"]
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        if mine[0]["name"] not in {x["name"] for x in m["schedules"]}:
            s3.put_object(Bucket=PRIV, Key="backups/where-to-hide-%s/schedule-manifest.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), Body=raw)
            m["schedules"] += mine
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.log("schedule added to the bucket's manifest")
        g = sch.get_schedule(Name=mine[0]["name"])
        check(g["State"] == "ENABLED" and g["ScheduleExpression"] == mine[0]["expr"], "schedule %s %s" % (g["State"], g["ScheduleExpression"]))
        a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        out = a["Payload"].read().decode()
        r.log(base64.b64decode(a.get("LogResult", "")).decode()[-2500:])
        if not check(not a.get("FunctionError"), "the engine finished: %s" % out[:1200]):
            sys.exit(1)
        d = E.get(E.DOC)
        r.log("crises: %s" % [(c["name"], c["d"], c["low"], c["fall"], c["open"]) for c in d["crises"]])
        for x in d["assets"]:
            if x.get("gone"):
                r.fail("%s has no source: %s" % (x["n"], x["missing"]))
                continue
            r.log("%s | score %s pain %s worst %s calm %s | lived %s rose %s | a year since 1998 %s, ten years %s, last year %s | swing %s was %s | good %s bad %s | from %s %s missing %s last %s | %s" % (x["n"], x.get("score"), x.get("pain"), x.get("worst"), x.get("calm"), x.get("lived"), x.get("rose"), x["ann"], x["ann10"], x["y1"], x["swing"], x["was"], x["good"], x["bad"], x["from"], x["parts"], x["missing"], x["last"], [c and c[:2] for c in x["cr"]]))
        r.log("kinds %s" % [(k["k"], k["count"], k["med"]) for k in d["kinds"]])
        r.log("sectors %s" % [(k["n"], k["count"], k["top"], k["med"]) for k in d["sectors"]])
        r.log("counts %s, calm now %s" % (d["counts"], d["calm_now"]))
        docs = {k: s3.get_object(Bucket=BUCKET, Key=k)["Body"].read() for k in (E.DOC, E.ALL, "data/where-to-hide/record.json")}
        pack = {k: json.loads(gzip.decompress(v) if v[:2] == b"\x1f\x8b" else v) for k, v in docs.items()}
        (ROOT / "aws/ops/reports/latest/ops_19620_sealed.md").write_text(seal(base64.b64encode(gzip.compress(json.dumps(pack).encode())).decode(), CERT))
        r.kv(problems=len(fails), sizes=str({k: len(v) for k, v in docs.items()}))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
