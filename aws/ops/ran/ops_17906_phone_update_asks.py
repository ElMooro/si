#!/usr/bin/env python3
"""ops 17906 - did the installed phone app ask for its update, and what did it get? Read only: Cloudflare's own request groups
for the app's name, and the bucket's access log for data/desktop/phone/. The findings leave encrypted (this repository and
its logs are public)."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import concurrent.futures as cf
import json
import os
import re
import subprocess
import tempfile
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
CF, LIVE = "https://api.cloudflare.com/client/v4", "justhodl-dashboard-live"
LINE = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) \S+ (\S+) (\S+) \S+ \S+ ("[^"]*"|-) ("[^"]*"|-)')


def call(path, body=None):
    h = {"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json", "User-Agent": "justhodl-ops"}
    try:
        with urllib.request.urlopen(urllib.request.Request(CF + path, data=json.dumps(body).encode() if body else None, headers=h), timeout=40) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        return json.loads(e.read() or b"{}")


def cloudflare():
    z = call("/zones?name=justhodl.ai")["result"][0]["id"]
    now = datetime.now(timezone.utc)
    f = 'datetime_geq:"%s",datetime_leq:"%s"' % ((now - timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M:%SZ"), now.strftime("%Y-%m-%dT%H:%M:%SZ"))
    out = {}
    for name, dims, more in (("phone", "datetime clientRequestPath edgeResponseStatus userAgent", ',userAgent_like:"JustHodl/%"'), ("phone_plain", "datetimeMinute edgeResponseStatus userAgent", ',userAgent_like:"JustHodl/%"'),
                             ("path", "datetime edgeResponseStatus userAgent clientRequestPath", ',clientRequestPath_like:"%desktop/phone%"')):
        q = 'query{viewer{zones(filter:{zoneTag:"%s"}){httpRequestsAdaptiveGroups(limit:3000,orderBy:[count_DESC],filter:{%s%s}){count sum{edgeResponseBytes} dimensions{%s}}}}}' % (z, f, more, dims)
        j = call("/graphql", {"query": q})
        rows = (((j.get("data") or {}).get("viewer") or {}).get("zones") or [{}])[0].get("httpRequestsAdaptiveGroups")
        out[name] = [[x["count"], x["sum"]["edgeResponseBytes"], x["dimensions"]] for x in rows] if rows is not None else [e.get("message") for e in j.get("errors") or []]
    return out


def bucket():
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40))
    lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
    now, keys = datetime.now(timezone.utc), []
    root = "%s857687956942/us-east-1/%s/%s/" % (lg.get("TargetPrefix") or "", LIVE, now.strftime("%Y/%m/%d"))
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=root):
        keys += [o["Key"] for o in p.get("Contents", []) if o["LastModified"] > now - timedelta(hours=3)]

    def one(k):
        return [m.groups() for m in map(LINE.match, s3.get_object(Bucket=lg["TargetBucket"], Key=k)["Body"].read().decode("utf-8", "replace").splitlines()) if m and "desktop/phone" in m.group(5)]
    with cf.ThreadPoolExecutor(40) as ex:
        rows = sorted(x for l in ex.map(one, keys) for x in l)
    return {"files": len(keys), "rows": [[t, req != "-", op, key, code, sent, ua[:60]] for t, _ip, req, op, key, code, sent, _s, _r, ua in rows if op.startswith("REST.GET") or op.startswith("WEBSITE")]}


def main():
    got = {}
    for n, f in (("cloudflare", cloudflare), ("bucket", bucket)):
        try:
            got[n] = f()
        except Exception as e:
            got[n] = f"{type(e).__name__} {str(e)[:200]}"
    import gzip
    with tempfile.TemporaryDirectory() as d:
        a, b = Path(d) / "a", Path(d) / "b"
        a.write_bytes(gzip.compress(json.dumps(got).encode()))
        subprocess.run(["openssl", "cms", "-encrypt", "-binary", "-aes-256-cbc", "-outform", "DER", "-in", str(a), "-out", str(b), str(ROOT / "mobile" / "test" / "pictures.pem")], check=True)
        print("sealed notes " + base64.b64encode(b.read_bytes()).decode())


if __name__ == "__main__":
    main()
