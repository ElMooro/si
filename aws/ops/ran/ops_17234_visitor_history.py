"""ops 17234 - READ-ONLY, after 17232: when the program behind the 2026-12-25 load first came, what it opened and whether it still tries. (1) every tally the
sign-in lock keeps (four days: network, program, first part of the path; no address), (2) Cloudflare's own count of requests per Worker and hour since late
November, (3) the symbol engine's meters and its own [asked] lines per hour. Nothing is changed. Sealed."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import os
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
API, FN = "https://api.cloudflare.com/client/v4", "justhodl-symdir"
ACCOUNT = os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")
KV = "/accounts/%s/storage/kv/namespaces/43a046649f05407dac2b9e50a489e2e9" % ACCOUNT
NOW = datetime.now(timezone.utc)


def call(path, body=None):
    for i in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(API + path, data=json.dumps(body).encode() if body is not None else None, headers={
                    "Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json", "User-Agent": "justhodl-ops"}), timeout=60) as f:
                return json.loads(f.read())
        except urllib.error.HTTPError as e:
            if e.code == 429 and i < 3:
                time.sleep(20)
                continue
            return {"errors": [{"message": "%s %s" % (e.code, e.read()[:200])}]}


def main():
    import boto3
    from ops_report import report
    import sealed_report
    logs, cw, OUT = boto3.client("logs", region_name="us-east-1"), boto3.client("cloudwatch", region_name="us-east-1"), {}

    def do(k, f):
        try:
            OUT[k] = f()
        except Exception as e:  # noqa: BLE001
            OUT[k] = "%s: %s" % (type(e).__name__, str(e)[:240])

    def tallies():
        keys, cursor = [], ""
        while True:
            d = call(KV + "/keys?prefix=door:seen:&limit=1000" + ("&cursor=" + cursor if cursor else ""))
            keys += [k["name"] for k in d["result"]]
            cursor = (d.get("result_info") or {}).get("cursor") or ""
            if not cursor:
                break
        hour, paths, errs, n = defaultdict(Counter), defaultdict(Counter), Counter(), [0]
        groups = [keys[i:i + 100] for i in range(0, len(keys), 100)]
        with ThreadPoolExecutor(8) as ex:
            for d in ex.map(lambda g: call(KV + "/bulk/get", {"keys": g, "type": "text"}), groups):
                vals = ((d or {}).get("result") or {}).get("values")
                if vals is None:
                    errs[str((d or {}).get("errors"))[:160]] += 1
                    continue
                for k, raw in vals.items():
                    if not raw:
                        continue
                    n[0] += 1
                    _, _, w, at = k.split(":", 3)
                    for kind, c in json.loads(raw).items():
                        a = [x.strip() for x in kind.split("|")] + [""] * 7
                        who = " | ".join([w, a[0], a[1], a[2][:90]])
                        hour[at[:13]][who] += c
                        paths[who][" ".join(a[3:6])] += c
        return {"keys": len(keys), "read": n[0], "errors": errs.most_common(5), "hour": {h: c.most_common(70) for h, c in sorted(hour.items())},
                "paths": {w: c.most_common(120) for w, c in sorted(paths.items(), key=lambda x: -sum(x[1].values()))[:260]}}

    def workers():
        out, day = [], datetime(2026, 11, 24, tzinfo=timezone.utc)
        while day < NOW:
            t = 'datetime_geq:"%s",datetime_leq:"%s"' % (day.strftime("%Y-%m-%dT%H:%M:%SZ"), (day + timedelta(days=1) - timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))
            j = call("/graphql", {"query": 'query{viewer{accounts(filter:{accountTag:"%s"}){workersInvocationsAdaptive(limit:5000,filter:{%s}){sum{requests subrequests errors} dimensions{scriptName datetimeHour}}}}}' % (ACCOUNT, t)})
            g = (((j.get("data") or {}).get("viewer") or {}).get("accounts") or [{}])[0].get("workersInvocationsAdaptive")
            c = Counter()
            for x in g or []:
                c[(x["dimensions"]["datetimeHour"][:13], x["dimensions"]["scriptName"])] += x["sum"]["requests"]
            out += [[*k, v] for k, v in sorted(c.items())] if g is not None else [[day.date().isoformat(), str(j.get("errors"))[:200], -1]]
            day += timedelta(days=1)
        return out

    def meters():
        out = {}
        for m, st in (("Invocations", "Sum"), ("Duration", "Sum"), ("Throttles", "Sum")):
            for name, start, per in (("hour", NOW - timedelta(days=45), 3600), ("5m", NOW - timedelta(hours=9), 300)):
                pts, a = {}, start.replace(minute=0, second=0, microsecond=0)
                while a < NOW:
                    b = min(a + timedelta(seconds=per * 1400), NOW)
                    for x in cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, Dimensions=[{"Name": "FunctionName", "Value": FN}], StartTime=a, EndTime=b, Period=per, Statistics=[st])["Datapoints"]:
                        pts[x["Timestamp"].strftime("%Y-%m-%d %H:%M")] = round(x[st])
                    a = b
                out[name + "_" + m] = dict(sorted(pts.items()))
        return out

    def asked():
        i = logs.start_query(logGroupName="/aws/lambda/" + FN, startTime=int((NOW - timedelta(days=14)).timestamp()), endTime=int(NOW.timestamp()), limit=10000, queryString=(
            r"filter @message like /\[asked\]/ | parse @message /\[asked\] (?<path>\S+) ms=(?<ms>\d+) ids=(?<ids>\d+) by=(?<kind>.*)/ | stats count() as n, sum(ms)/1000 as s by bin(1h) as h, path, kind"))["queryId"]
        for _ in range(170):
            r = logs.get_query_results(queryId=i)
            if r["status"] in ("Complete", "Failed", "Cancelled", "Timeout"):
                break
            time.sleep(1)
        return {"status": r["status"], "gb": r["statistics"]["bytesScanned"] / 1e9, "rows": [[x["value"].strip() for x in row] for row in r["results"]]}
    with report("ops_17234_visitor_history") as r:
        r.heading("ops 17234 - since when, how much and what (read only)")
        do("tallies", tallies)
        do("workers", workers)
        do("meters", meters)
        do("asked", asked)
        for k, v in OUT.items():
            r.log("%s: %s" % (k, "read" if not isinstance(v, str) else v[:120]))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())
