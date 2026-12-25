"""ops 16040 - read-only, for the stranger watch: who got an answer, by what they carried (labels, never a value). Sealed."""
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
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
API, ACCOUNT, LIVE = "https://api.cloudflare.com/client/v4", os.environ.get("CLOUDFLARE_ACCOUNT_ID", ""), "justhodl-dashboard-live"
NOW, SINCE = datetime.now(timezone.utc), datetime(2026, 12, 25, 19, 30, tzinfo=timezone.utc)
H = "$workers.event.request.headers."


def ask(service, groups, filters=(), since=SINCE, until=NOW, limit=500):
    body = {"queryId": "jh-watch", "timeframe": {"from": int(since.timestamp() * 1000), "to": int(until.timestamp() * 1000)}, "view": "calculations", "limit": limit, "dry": True,
            "parameters": {"datasets": ["cloudflare-workers"], "limit": limit, "calculations": [{"operator": "count"}], "groupBys": [{"type": t, "value": v} for v, t in groups],
                           "filters": [{"key": "$metadata.service", "operation": "eq", "type": "string", "value": service}, *filters]}}
    try:
        with urllib.request.urlopen(urllib.request.Request(API + "/accounts/%s/workers/observability/telemetry/query" % ACCOUNT, data=json.dumps(body).encode(), headers={
                "Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json", "User-Agent": "justhodl-ops"}), timeout=90) as f:
            j = json.loads(f.read())
    except urllib.error.HTTPError as e:
        return "%s %s" % (e.code, e.read()[:500].decode("utf-8", "replace"))
    calc = ((j.get("result") or {}).get("calculations") or [{}])[0].get("aggregates") or []
    return [[a["count"], *[g.get("value") for g in a["groups"]]] for a in calc]


def main():
    import boto3
    import door_bucket
    import service_secret as s
    from ops_report import report
    import sealed_report
    ssm = boto3.client("ssm", region_name="us-east-1")
    label = {}
    for name, which in ((s.FIRST, "in use"), (s.SECOND, "other one")):
        try:
            for use in ("key", "pass", "bucket"):
                label[door_bucket.made(s.value(ssm, name), use)] = "%s, %s" % (use, which)
        except Exception:  # noqa: BLE001
            pass
    said = lambda v: "none" if v in (None, "", "undefined") else label.get(str(v), "unknown value of %d" % len(str(v)))  # noqa: E731
    out = {}
    status, ua, ip, path = ("$workers.event.response.status", "number"), (H + "user-agent", "string"), (H + "cf-connecting-ip", "string"), ("$workers.event.path", "string")
    good = [{"key": status[0], "operation": "lt", "type": "number", "value": 400}, {"key": status[0], "operation": "gte", "type": "number", "value": 200}]
    empty = lambda *names: [{"key": H + n, "operation": "is_null", "type": "string"} for n in names]  # noqa: E731
    net = lambda v: ".".join(str(v).split(".")[:2]) if "." in str(v) else ":".join(str(v).split(":")[:3])  # noqa: E731
    with report("ops_16040_who_got_an_answer") as r:
        r.heading("ops 16040 - who got an answer")
        for w in ("justhodl-door", "justhodl-data-proxy", "justhodl-ai-proxy", "justhodl-second-address", "justhodl-yahoo-proxy"):
            a = ask(w, [(H + "x-jh-pass", "string"), (H + "x-jh-door", "string"), status], limit=300)
            out[w + " by value"] = a if isinstance(a, str) else Counter(" | ".join([said(x[1]), said(x[2]), str(x[3])]) for x in a for _ in range(1)).most_common() and sorted([[x[0], said(x[1]), said(x[2]), x[3]] for x in a], reverse=True)
            none = good + empty("x-jh-pass", "x-jh-door")
            out[w + " nothing said, answered"] = ask(w, [status, path, (H + "x-jh-app", "string")][:2] + [ua], none, limit=400)
            b = ask(w, [ip, ua, (H + "cf-ipcountry", "string")], none, limit=300)
            out[w + " nothing said, from"] = b if isinstance(b, str) else [[x[0], net(x[1]), *x[2:]] for x in b]
            p = ask(w, [(H + "x-jh-pass", "string"), ip, ua], good + [{"key": H + "x-jh-pass", "operation": "exists", "type": "string"}], limit=500)
            out[w + " pass, from"] = p if isinstance(p, str) else [[n, said(v), net(i), u] for n, v, i, u in p]
            k = ask(w, [(H + "x-jh-door", "string"), ip, ua], good + [{"key": H + "x-jh-door", "operation": "exists", "type": "string"}], limit=500)
            out[w + " door key, from"] = k if isinstance(k, str) else [[n, said(v), net(i), u] for n, v, i, u in k]
        ev = ask("justhodl-door", [(H + "cookie", "string"), (H + "x-jh-app", "string"), ua], good + empty("x-jh-pass", "x-jh-door"), limit=60)
        out["cookie as kept"] = ev if isinstance(ev, str) else [[x[0], str(x[1])[:10] + " %d" % len(str(x[1])), str(x[2])[:4] + " %d" % len(str(x[2])), x[3]] for x in ev]
        # the stored files' own log, one of its 16 name parts
        s3 = boto3.client("s3", region_name="us-east-1")
        lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
        day = SINCE.date().isoformat()
        prefix = "%s857687956942/us-east-1/%s/%s/%s-00-00-00-5" % (lg.get("TargetPrefix") or "", LIVE, day.replace("-", "/"), day)
        keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=prefix) for o in p.get("Contents", []) if o["LastModified"] >= SINCE + timedelta(minutes=60)]
        line = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) (\S+) (\S+) (\S+) (\S+) (\S+) ("[^"]*"|-) ("[^"]*"|-)')
        c, form = Counter(), Counter()

        def one(k):
            return s3.get_object(Bucket=lg["TargetBucket"], Key=k)["Body"].read().decode("utf-8", "replace").splitlines()
        with ThreadPoolExecutor(48) as ex:
            for rows in ex.map(one, keys):
                for t in rows:
                    m = line.match(t)
                    if not m or m.group(3) != "-" or datetime.strptime(m.group(1), "%d/%b/%Y:%H:%M:%S %z") < SINCE:
                        continue
                    ref, u = m.group(12).strip('"'), m.group(13).strip('"')
                    what = next((v for k, v in label.items() if k and k in ref), "none" if ref == "-" else "unknown")
                    form["%s len %d starts %s" % (what, len(ref), ref[:8] if ref.startswith("http") else ref[:2])] += 1
                    if m.group(6)[0] in "23":
                        c[" | ".join([m.group(6), what, re.sub(r"[\d.]+", "#", u)[:60], net(m.group(2)), "/".join(m.group(5).split("/")[:3])[:50]])] += 1
        out["files read"], out["bucket form"], out["bucket ok"] = len(keys), form.most_common(30), c.most_common(400)
        for k, v in out.items():
            r.log("%s: %s" % (k, "%d" % len(v) if isinstance(v, list) else str(v)[:160]))
        for part in sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode()).splitlines():
            r.lines.append(part)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
