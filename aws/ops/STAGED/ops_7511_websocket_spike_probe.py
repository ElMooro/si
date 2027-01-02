#!/usr/bin/env python3
"""ops 7511 - openbb-websocket-handler run spikes (read-only). The spend governor held the handler on
2026-11-30 (608 runs/h), 2026-12-03 (1,505) and 2026-12-11 (1,242, hour to 22:07 UTC). Who connects?
Records: hourly invocations for 14 days; for each spike hour, runs by route and distinct connections from
the handler's own log lines; every connection now in the WebSocketConnections table (user agent, age);
the API stage's throttle and access-log settings. Ends green; exit 1 only when it cannot run."""
from pathlib import Path
from datetime import datetime, timedelta, timezone
from collections import Counter
import sys, time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7511_websocket_spike_probe"
FN = "openbb-websocket-handler"
API_ID, STAGE = "q7vco36knh", "prod"
SPIKES = ["2026-11-30T15:07:00Z", "2026-12-03T15:07:00Z", "2026-12-11T21:07:00Z"]


def ts(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def main():
    import boto3
    from ops_report import report
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    ddb = boto3.resource("dynamodb", region_name="us-east-1")
    apigw = boto3.client("apigatewayv2", region_name="us-east-1")
    out = []
    now = datetime.now(timezone.utc)
    m = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Invocations",
                                 Dimensions=[{"Name": "FunctionName", "Value": FN}],
                                 StartTime=now - timedelta(days=14), EndTime=now, Period=3600, Statistics=["Sum"])
    pts = sorted(m["Datapoints"], key=lambda d: d["Timestamp"])
    out.append("## Hours with more than 100 runs (14 days, UTC)")
    for d in pts:
        if d["Sum"] > 100:
            out.append(f"- {d['Timestamp']:%Y-%m-%d %H:00} {int(d['Sum'])}")
    out.append(f"\nTotal 14 days: {int(sum(d['Sum'] for d in pts))}")
    for s in SPIKES:
        t1 = ts(s); t0 = t1 - timedelta(hours=1)
        out.append(f"\n## Hour {t0:%Y-%m-%d %H:%M} to {t1:%H:%M} UTC")
        try:
            q = logs.start_query(logGroupName=f"/aws/lambda/{FN}", startTime=int(t0.timestamp()),
                                 endTime=int(t1.timestamp()), limit=10000,
                                 queryString="fields @message | filter @message like /\\[handler\\]/")
            r = {"status": "Running"}
            for _ in range(60):
                time.sleep(2)
                r = logs.get_query_results(queryId=q["queryId"])
                if r["status"] in ("Complete", "Failed", "Cancelled"):
                    break
            msgs = [next((f["value"] for f in row if f["field"] == "@message"), "") for row in r.get("results", [])]
            kinds = Counter(); conns = set(); per_min = Counter()
            for x in msgs:
                p = x.split()
                if "$connect" in x: kinds["connect"] += 1
                elif "$disconnect" in x: kinds["disconnect"] += 1
                elif "post_to_connection failed" in x: kinds["ack failed"] += 1
                else: kinds["other"] += 1
                for i, w in enumerate(p):
                    if w in ("$connect", "$disconnect") and i + 1 < len(p):
                        conns.add(p[i + 1])
            out.append(f"- log lines {len(msgs)}: {dict(kinds)}; distinct connections {len(conns)}")
            out.append("- (runs minus connects minus disconnects = messages: pings / subscribes)")
        except Exception as e:  # noqa: BLE001
            out.append(f"- logs query failed: {e}")
    out.append("\n## Connections open now")
    try:
        items = ddb.Table("WebSocketConnections").scan().get("Items", [])
        ua = Counter((i.get("user_agent") or "?")[:120] for i in items)
        out.append(f"- {len(items)} open")
        for k, v in ua.most_common(15):
            out.append(f"  - {v} x {k}")
        for i in sorted(items, key=lambda i: i.get("connected_at", ""))[:20]:
            out.append(f"  - since {i.get('connected_at')} last ping {i.get('last_ping')} ch {sorted(i.get('channels') or [])}")
    except Exception as e:  # noqa: BLE001
        out.append(f"- table scan failed: {e}")
    out.append("\n## API stage")
    try:
        st = apigw.get_stage(ApiId=API_ID, StageName=STAGE)
        out.append(f"- default route settings: {st.get('DefaultRouteSettings')}")
        out.append(f"- route settings: {st.get('RouteSettings')}")
        out.append(f"- access log: {st.get('AccessLogSettings')}")
    except Exception as e:  # noqa: BLE001
        out.append(f"- get_stage failed: {e}")
    with report(NAME) as r:
        for line in out:
            r.log(line)


if __name__ == "__main__":
    main()
