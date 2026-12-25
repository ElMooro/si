"""ops 16039 - read-only: what our own logs say about each request (Cloudflare's Worker log and request counts, the bucket's access log, the engines'
address counts), so that a watch can tell a refused stranger from one who got something. Sealed; public: counts only."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import os
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
API, ACCOUNT, LIVE = "https://api.cloudflare.com/client/v4", os.environ.get("CLOUDFLARE_ACCOUNT_ID", ""), "justhodl-dashboard-live"
NOW, SINCE = datetime.now(timezone.utc), datetime(2026, 12, 25, 19, 30, tzinfo=timezone.utc)
iso = lambda t: t.strftime("%Y-%m-%dT%H:%M:%SZ")  # noqa: E731


def call(path, body=None):
    try:
        with urllib.request.urlopen(urllib.request.Request(API + path, data=json.dumps(body).encode() if body is not None else None, headers={
                "Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json", "User-Agent": "justhodl-ops"}), timeout=60) as f:
            return json.loads(f.read())
    except urllib.error.HTTPError as e:
        return {"errors": [{"message": "%s %s" % (e.code, e.read()[:400].decode("utf-8", "replace"))}]}


def shape(x, at="", out=None):
    """Names of fields with a short sample; long values are cut so that no secret is kept."""
    out = {} if out is None else out
    if isinstance(x, dict):
        for k, v in x.items():
            shape(v, at + "." + str(k), out)
    elif isinstance(x, list):
        for v in x[:2]:
            shape(v, at + "[]", out)
    else:
        out.setdefault(at, str(x)[:14] if re.search(r"(?i)pass|door|token|cookie|referer|auth|key", at) else str(x)[:70])
    return out


def main():
    import boto3
    from ops_report import report
    import sealed_report
    out = {}

    def do(name, f):
        try:
            out[name] = f()
        except Exception as e:  # noqa: BLE001
            out[name] = "%s: %s" % (type(e).__name__, str(e)[:300])

    def worker_log(name):
        j = call("/accounts/%s/workers/observability/telemetry/query" % ACCOUNT, {"queryId": "jh-watch", "timeframe": {"from": int((NOW - timedelta(minutes=30)).timestamp() * 1000), "to": int(NOW.timestamp() * 1000)},
                 "view": "events", "limit": 5, "dry": True, "parameters": {"datasets": ["cloudflare-workers"], "filters": [{"key": "$metadata.service", "operation": "eq", "type": "string", "value": name}]}})
        ev = ((j.get("result") or {}).get("events") or {}).get("events") or []
        return {"errors": j.get("errors"), "n": len(ev), "count": ((j.get("result") or {}).get("events") or {}).get("count"), "shape": shape(ev[0]) if ev else None}

    def worker_calc(name):
        """Counts by the answer's status, asked as a calculation."""
        j = call("/accounts/%s/workers/observability/telemetry/query" % ACCOUNT, {"queryId": "jh-watch-c", "timeframe": {"from": int(SINCE.timestamp() * 1000), "to": int(NOW.timestamp() * 1000)}, "view": "calculations", "limit": 100, "dry": True,
                 "parameters": {"datasets": ["cloudflare-workers"], "filters": [{"key": "$metadata.service", "operation": "eq", "type": "string", "value": name}],
                                "calculations": [{"operator": "count"}], "groupBys": [{"type": "number", "value": "$workers.event.response.status"}], "limit": 100}})
        return {"errors": j.get("errors"), "res": json.dumps((j.get("result") or {}).get("calculations"))[:3000]}

    def zones():
        got = {}
        for z in call("/zones?per_page=50").get("result") or []:
            q = ('query{viewer{zones(filter:{zoneTag:"%s"}){httpRequestsAdaptiveGroups(limit:3000,orderBy:[count_DESC],filter:{datetime_geq:"%s",datetime_leq:"%s"}){count sum{edgeResponseBytes} '
                 'dimensions{clientRequestHTTPHost edgeResponseStatus clientRequestPath clientRequestHTTPMethodName clientASNDescription userAgent}}}}}') % (z["id"], iso(SINCE), iso(NOW))
            j = call("/graphql", {"query": q})
            g = (((j.get("data") or {}).get("viewer") or {}).get("zones") or [{}])[0].get("httpRequestsAdaptiveGroups")
            by = Counter()
            for x in g or []:
                d = x["dimensions"]
                by["%s %s" % (d["clientRequestHTTPHost"], d["edgeResponseStatus"])] += x["count"]
            got[z["name"]] = {"errors": j.get("errors"), "by": by.most_common(60), "ok": [[x["count"], x["sum"]["edgeResponseBytes"], *[str(v)[:80] for v in x["dimensions"].values()]] for x in g or [] if x["dimensions"]["edgeResponseStatus"] < 400][:400]}
        return got

    def addresses():
        lam, cw = boto3.client("lambda", region_name="us-east-1"), boto3.client("cloudwatch", region_name="us-east-1")
        names = [f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]
        listed = [m["Dimensions"] for p in cw.get_paginator("list_metrics").paginate(Namespace="AWS/Lambda", MetricName="UrlRequestCount", RecentlyActive="PT3H") for m in p["Metrics"]]
        fn = sorted({d["Value"] for dims in listed for d in dims if d["Name"] == "FunctionName"})
        res = {}
        for m in ("UrlRequestCount", "Url4xxCount", "Url5xxCount"):
            for i in range(0, len(fn), 400):
                r = cw.get_metric_data(StartTime=SINCE, EndTime=NOW, MetricDataQueries=[{"Id": "m%d" % n, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m, "Dimensions": [{"Name": "FunctionName", "Value": f}]}, "Period": 3600, "Stat": "Sum"}} for n, f in enumerate(fn[i:i + 400])])
                for x in r["MetricDataResults"]:
                    res.setdefault(fn[i + int(x["Id"][1:])], {})[m] = sum(x["Values"])
        gates = [[d for d in m["Dimensions"]] for p in cw.get_paginator("list_metrics").paginate(Namespace="AWS/ApiGateway", RecentlyActive="PT3H") for m in p["Metrics"]]
        return {"engines": len(names), "asked": res, "gates": gates[:80]}

    def bucket():
        s3 = boto3.client("s3", region_name="us-east-1")
        lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
        root = "%s857687956942/us-east-1/%s/%s/" % (lg.get("TargetPrefix") or "", LIVE, SINCE.strftime("%Y/%m/%d"))
        import door_bucket
        import service_secret as s
        ssm = boto3.client("ssm", region_name="us-east-1")
        words = {}
        for name in (s.FIRST, s.SECOND):
            try:
                words[door_bucket.made(s.value(ssm, name))] = "word of " + name.rsplit("/", 1)[1]
            except Exception:  # noqa: BLE001
                pass
        keys, n = [], 0
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=root):
            for o in page.get("Contents", []):
                n += 1
                if o["LastModified"] >= SINCE:
                    keys.append((o["LastModified"], o["Key"]))
        keys.sort()
        line = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) (\S+) (\S+) (\S+) (\S+) (\S+) ("[^"]*"|-) ("[^"]*"|-)')
        c, late = Counter(), []

        def one(k):
            return k[0], s3.get_object(Bucket=lg["TargetBucket"], Key=k[1])["Body"].read().decode("utf-8", "replace").splitlines()
        step = max(1, len(keys) // 3000)
        with ThreadPoolExecutor(48) as ex:
            for at, rows in ex.map(one, keys[::step]):
                for t in rows:
                    m = line.match(t)
                    if not m or m.group(3) != "-":
                        continue
                    when = datetime.strptime(m.group(1), "%d/%b/%Y:%H:%M:%S %z")
                    late.append((at - when).total_seconds())
                    if when < SINCE:
                        continue
                    ref, ua = m.group(12).strip('"'), m.group(13).strip('"')
                    c[" | ".join([m.group(6), m.group(4), words.get(ref, "other word" if ref != "-" else "none"), re.sub(r"[\d.]+", "#", ua)[:50], ".".join(m.group(2).split(".")[:1]), "/".join(m.group(5).split("/")[:2])[:40]])] += step
        late.sort()
        return {"files_day": n, "files_since": len(keys), "step": step, "late_s": [late[int(len(late) * q)] for q in (.5, .9, .99)] if late else None, "last_file": str(keys[-1][0]) if keys else None, "kinds": c.most_common(300)}

    with report("ops_16039_what_the_logs_know") as r:
        r.heading("ops 16039 - what our logs know about each request")
        for w in ("justhodl-door", "justhodl-data-proxy", "justhodl-ai-proxy", "justhodl-second-address", "justhodl-yahoo-proxy"):
            do("log " + w, lambda w=w: worker_log(w))
            do("calc " + w, lambda w=w: worker_calc(w))
        do("zones", zones)
        do("addresses", addresses)
        do("bucket", bucket)
        for k, v in out.items():
            r.log("%s: %s" % (k, v[:140] if isinstance(v, str) else "read"))
        for part in sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode()).splitlines():
            r.lines.append(part)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
