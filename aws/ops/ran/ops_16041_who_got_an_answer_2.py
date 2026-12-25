"""ops 16041 - read-only, for the stranger watch: who got an answer, by what they carried (labels, never a value). Sealed."""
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
    now_used = s.value(ssm, s.FIRST)
    for name in (s.FIRST, s.SECOND):
        try:
            for v in ssm.get_parameter_history(Name=name, WithDecryption=True)["Parameters"]:
                for use in ("key", "pass", "bucket"):
                    label.setdefault(door_bucket.made(v["Value"], use), "%s, %s" % (use, "in use" if v["Value"] == now_used else "old"))
        except Exception:  # noqa: BLE001
            pass
    said = lambda v: "none" if v in (None, "", "undefined") else label.get(str(v), "unknown value of %d" % len(str(v)))  # noqa: E731
    out = {}
    status, ua, ip, path = ("$workers.event.response.status", "number"), (H + "user-agent", "string"), (H + "cf-connecting-ip", "string"), ("$workers.event.path", "string")
    good = [{"key": status[0], "operation": "lt", "type": "number", "value": 400}, {"key": status[0], "operation": "gte", "type": "number", "value": 200}]
    empty = lambda *names: [{"key": H + n, "operation": "is_null", "type": "string"} for n in names]  # noqa: E731
    net = lambda v: ".".join(str(v).split(".")[:2]) if "." in str(v) else ":".join(str(v).split(":")[:3])  # noqa: E731
    with report("ops_16041_who_got_an_answer_2") as r:
        r.heading("ops 16041 - who got an answer")
        none = good + empty("x-jh-pass", "x-jh-door")
        four = [(H + n, "string") for n in ("x-jh-app", "cookie", "x-jh-service-token", "authorization")]
        short = lambda v: "-" if v in (None, "") else ("REDACTED" if v == "REDACTED" else "%d long" % len(str(v)))  # noqa: E731
        for w in ("justhodl-door", "justhodl-data-proxy"):
            a = ask(w, four, none, limit=1000)
            c = Counter()
            for x in a if isinstance(a, list) else []:
                c[" | ".join(map(short, x[1:]))] += x[0]
            out[w + " what else"] = c.most_common() if isinstance(a, list) else a
            bare = none + empty("x-jh-app", "cookie", "x-jh-service-token")
            out[w + " bare paths"] = ask(w, [status, path, ip], bare, limit=1000)
            out[w + " bare truncated"] = ask(w, [("$workers.truncated", "boolean"), status], bare, limit=20)
            out[w + " old value"] = [[x[0], label.get(x[1], "?"), label.get(x[2], "?"), *x[3:]] for x in ask(w, [(H + "x-jh-pass", "string"), (H + "x-jh-door", "string"), ip, ua], good, limit=1500) if isinstance(x, list) and "old" in label.get(x[1], "") + label.get(x[2], "")][:300]
        out["labels"] = Counter(label.values()).most_common()
        for k, v in out.items():
            r.log("%s: %s" % (k, "%d" % len(v) if isinstance(v, list) else str(v)[:160]))
        for part in sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode()).splitlines():
            r.lines.append(part)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
