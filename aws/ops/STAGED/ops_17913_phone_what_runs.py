#!/usr/bin/env python3
"""ops 17913 - which screens does the owner's phone run, and do they load? Read only: the app's own notes about its stumbles
(justhodl-community op_trace) and Cloudflare's request groups for the app's name, by path and answer, day by day. The findings
leave encrypted (this repository and its logs are public)."""
import base64
import gzip
import json
import os
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "lambdas" / "justhodl-community" / "source")]
CF = "https://api.cloudflare.com/client/v4"


def call(path, body=None):
    h = {"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json", "User-Agent": "justhodl-ops"}
    try:
        with urllib.request.urlopen(urllib.request.Request(CF + path, data=json.dumps(body).encode() if body else None, headers=h), timeout=40) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        return json.loads(e.read() or b"{}")


def notes():
    import boto3
    from cf_store import Dynamo
    got = Dynamo("justhodl-community", boto3.client("dynamodb", region_name="us-east-1")).query("TRACE", limit=400, desc=True)
    return [{k: x.get(k) for k in ("s", "app", "rows")} for x in got]


def cloudflare():
    z, now, out = call("/zones?name=justhodl.ai")["result"][0]["id"], datetime.now(timezone.utc), {}
    for d in range(7):
        b = now - timedelta(days=d)
        a = b - timedelta(days=1)
        f = 'datetime_geq:"%s",datetime_leq:"%s",userAgent_like:"%%JustHodl/%% (Android)%%"' % (a.strftime("%Y-%m-%dT%H:%M:%SZ"), b.strftime("%Y-%m-%dT%H:%M:%SZ"))
        q = 'query{viewer{zones(filter:{zoneTag:"%s"}){httpRequestsAdaptiveGroups(limit:900,orderBy:[count_DESC],filter:{%s}){count dimensions{clientRequestPath edgeResponseStatus userAgent}} hours:httpRequestsAdaptiveGroups(limit:900,filter:{%s}){count dimensions{datetimeHour userAgent}}}}}' % (z, f, f)
        j = call("/graphql", {"query": q})
        z1 = (((j.get("data") or {}).get("viewer") or {}).get("zones") or [None])[0]
        out[b.strftime("%m-%d %H:%M")] = {k: [[x["count"], *x["dimensions"].values()] for x in v] for k, v in z1.items()} if z1 else [e.get("message") for e in j.get("errors") or []]
    return out


def main():
    got = {}
    for n, f in (("notes", notes), ("cloudflare", cloudflare)):
        try:
            got[n] = f()
        except Exception as e:
            got[n] = f"{type(e).__name__} {str(e)[:200]}"
    print({k: len(v) for k, v in got.items()})
    with tempfile.TemporaryDirectory() as d:
        a, b = Path(d) / "a", Path(d) / "b"
        a.write_bytes(gzip.compress(json.dumps(got, default=str).encode()))
        subprocess.run(["openssl", "cms", "-encrypt", "-binary", "-aes-256-cbc", "-outform", "DER", "-in", str(a), "-out", str(b), str(ROOT / "mobile" / "test" / "pictures.pem")], check=True)
        print("sealed notes " + base64.b64encode(b.read_bytes()).decode())


if __name__ == "__main__":
    main()
