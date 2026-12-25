"""ops 17235 - READ-ONLY, after 17234: is the program still trying, and was it the visitor of the earlier busy hours (Nov 30, Dec 3, Dec 7, Dec 11, Dec 22, Dec 24)?
(1) the data Worker's requests per five minutes today and the lock's tallies since 15:00, (2) Cloudflare's own Worker log, if our token may read it, (3) the live
bucket's access log for one hour of each earlier spike: which files our proxy read, and which outside programs read the bucket itself, (4) the web-socket
connection table's program names per day. Addresses stay inside the sealed part. Nothing is changed."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
API, LIVE, ACCOUNT = "https://api.cloudflare.com/client/v4", "justhodl-dashboard-live", os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")
KV = "/accounts/%s/storage/kv/namespaces/43a046649f05407dac2b9e50a489e2e9" % ACCOUNT
NOW = datetime.now(timezone.utc)
LINE = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) \S+ (\S+) (\S+) (\S+) (\S+) ("[^"]*"|-) ("[^"]*"|-)')
HOURS = ("2026-11-30T14", "2026-12-03T14", "2026-12-07T12", "2026-12-11T20", "2026-12-22T05", "2026-12-24T13", "2026-12-25T12")


def call(path, body=None):
    for i in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(API + path, data=json.dumps(body).encode() if body is not None else None, headers={
                    "Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json", "User-Agent": "justhodl-ops"}), timeout=60) as f:
                return json.loads(f.read())
        except urllib.error.HTTPError as e:
            if e.code == 429 and i < 2:
                time.sleep(20)
                continue
            return {"errors": [{"message": "%s %s" % (e.code, e.read()[:200])}]}


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    s3, OUT = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=80, retries={"max_attempts": 5})), {}

    def do(k, f):
        try:
            OUT[k] = f()
        except Exception as e:  # noqa: BLE001
            OUT[k] = "%s: %s" % (type(e).__name__, str(e)[:240])

    def now5():
        t = 'datetime_geq:"2026-12-25T13:00:00Z",datetime_leq:"%s"' % NOW.strftime("%Y-%m-%dT%H:%M:%SZ")
        j = call("/graphql", {"query": 'query{viewer{accounts(filter:{accountTag:"%s"}){workersInvocationsAdaptive(limit:5000,filter:{%s}){sum{requests subrequests} dimensions{scriptName datetimeFiveMinutes}}}}}' % (ACCOUNT, t)})
        g = (((j.get("data") or {}).get("viewer") or {}).get("accounts") or [{}])[0].get("workersInvocationsAdaptive")
        c = defaultdict(lambda: [0, 0])
        for x in g or []:
            k = x["dimensions"]["datetimeFiveMinutes"][11:16] + " " + x["dimensions"]["scriptName"]
            c[k][0] += x["sum"]["requests"]
            c[k][1] += x["sum"]["subrequests"]
        return dict(sorted(c.items())) if g is not None else str(j.get("errors"))[:300]

    def tallies():
        keys, cursor = [], ""
        while True:
            d = call(KV + "/keys?prefix=door:seen:&limit=1000" + ("&cursor=" + cursor if cursor else ""))
            keys += [k["name"] for k in d["result"]]
            cursor = (d.get("result_info") or {}).get("cursor") or ""
            if not cursor:
                break
        keys = [k for k in keys if k.split(":", 3)[3] >= "2026-12-25T15:25"]
        ten = defaultdict(Counter)
        with ThreadPoolExecutor(6) as ex:
            for d in ex.map(lambda g: call(KV + "/bulk/get", {"keys": g, "type": "text"}), [keys[i:i + 100] for i in range(0, len(keys), 100)]):
                for k, raw in ((((d or {}).get("result") or {}).get("values")) or {}).items():
                    for kind, c in json.loads(raw or "{}").items():
                        a = [x.strip() for x in kind.split("|")]
                        ten[k.split(":", 3)[3][11:16]][" | ".join(a[:3] + a[5:6])] += c
        return {h: c.most_common(40) for h, c in sorted(ten.items())}

    def cflog():
        out = {}
        base = "/accounts/%s/workers/observability/telemetry" % ACCOUNT
        for name, a, b in (("noon", datetime(2026, 12, 25, 12, 20, tzinfo=timezone.utc), datetime(2026, 12, 25, 12, 25, tzinfo=timezone.utc)), ("now", NOW - timedelta(minutes=10), NOW)):
            j = call(base + "/query", {"queryId": "justhodl-visitor-" + name, "timeframe": {"from": int(a.timestamp() * 1000), "to": int(b.timestamp() * 1000)}, "view": "events", "limit": 100, "dry": True,
                                       "parameters": {"datasets": ["cloudflare-workers"], "filters": [{"key": "$metadata.service", "operation": "eq", "type": "string", "value": "justhodl-data-proxy"}]}})
            out[name] = j if j.get("errors") else {"n": len((((j.get("result") or {}).get("events")) or {}).get("events") or []), "events": (((j.get("result") or {}).get("events")) or {}).get("events", [])[:100]}
        return out
    lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]

    def window(hour):
        """One hour of the access log.  A file's name ends in a random mark, so a day's list is read in 256 parts side by side."""
        at = datetime.strptime(hour, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
        root = "%s857687956942/us-east-1/%s/%s/" % (lg.get("TargetPrefix") or "", LIVE, at.strftime("%Y/%m/%d"))
        first = s3.list_objects_v2(Bucket=lg["TargetBucket"], Prefix=root, MaxKeys=3).get("Contents", [])
        if not first:
            return "no log kept"
        name = first[0]["Key"][len(root):]
        stem = root + name[:name.rfind("-") + 1]
        parts = [stem + a + b for a in "0123456789ABCDEF" for b in "0123456789ABCDEF"]

        def names(p):
            return [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=p) for o in page.get("Contents", []) if at <= o["LastModified"] <= at + timedelta(minutes=75)]
        with ThreadPoolExecutor(48) as ex:
            keys = [k for part in ex.map(names, parts) for k in part]
        proxy, direct, ips, n = Counter(), Counter(), Counter(), [0]
        end = time.time() + 100

        def one(k):
            if time.time() > end:
                return []
            n[0] += 1
            return [m.groups() for m in map(LINE.match, s3.get_object(Bucket=lg["TargetBucket"], Key=k)["Body"].read().decode("utf-8", "replace").splitlines()) if m and m.group(3) == "-"]
        with ThreadPoolExecutor(72) as ex:
            for rows in ex.map(one, keys):
                for _t, ip, _q, op, key, code, _s, _a, _b, _c, ref, ua in rows:
                    if "GET.OBJECT" not in op:
                        continue
                    if "Mozilla" in ua:
                        direct[(ua.strip('"')[:150], ref.strip('"').split("?")[0][:80], code)] += 1
                        ips[(ip, ua.strip('"')[:120])] += 1
                    elif ua in ("-", '"-"'):
                        proxy["/".join(key.split("/")[:3])[:90]] += 1
        return {"sample": name, "files": len(keys), "read": n[0], "proxy": proxy.most_common(90), "proxy_total": sum(proxy.values()), "direct": [[*k, v] for k, v in direct.most_common(60)], "ips": [[*k, v] for k, v in ips.most_common(200)]}

    def sockets():
        t = boto3.resource("dynamodb", region_name="us-east-1").Table("openbb-websocket-connections")
        rows, k = [], {}
        while True:
            r = t.scan(**k)
            rows += r["Items"]
            if not r.get("LastEvaluatedKey") or len(rows) > 20000:
                break
            k = {"ExclusiveStartKey": r["LastEvaluatedKey"]}
        return {"rows": len(rows), "by_day": Counter((str(x.get("connected_at"))[:10], str(x.get("user_agent"))[:125]) for x in rows).most_common(60)}
    with report("ops_17235_visitor_trail") as r:
        r.heading("ops 17235 - still trying, and the earlier busy hours (read only)")
        do("now5", now5)
        do("tallies", tallies)
        do("cflog", cflog)
        do("sockets", sockets)
        for h in HOURS:
            do("log " + h, lambda h=h: window(h))
        OUT = {k: ({" | ".join(map(str, a)): b for a, b in v.items()} if isinstance(v, Counter) else v) for k, v in OUT.items()}
        for k, v in OUT.items():
            r.log("%s: %s" % (k, "read" if not isinstance(v, str) else v[:160]))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())
