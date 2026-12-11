#!/usr/bin/env python3
"""ops 7512 - cap the OpenBB websocket API (apply once). Sets the prod stage's default route throttle to
1 request a second with bursts of 5, so no client, ours or a stranger's, can run openbb-websocket-handler
more than ~3,600 times an hour (it ran 1,242 in the hour to 2026-12-11 22:07 UTC). Records the setting it
replaces; undo = put that back with apigatewayv2 update-stage."""
from pathlib import Path
import json, sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7512_websocket_throttle"
API_ID, STAGE = "q7vco36knh", "prod"


def main():
    import boto3
    from ops_report import report
    apigw = boto3.client("apigatewayv2", region_name="us-east-1")
    before = apigw.get_stage(ApiId=API_ID, StageName=STAGE).get("DefaultRouteSettings") or {}
    apigw.update_stage(ApiId=API_ID, StageName=STAGE, DefaultRouteSettings={
        **{k: v for k, v in before.items() if k in ("DataTraceEnabled", "DetailedMetricsEnabled", "LoggingLevel")},
        "ThrottlingRateLimit": 1.0, "ThrottlingBurstLimit": 5})
    after = apigw.get_stage(ApiId=API_ID, StageName=STAGE).get("DefaultRouteSettings") or {}
    ok = after.get("ThrottlingRateLimit") == 1.0 and after.get("ThrottlingBurstLimit") == 5
    with report(NAME) as r:
        r.log(f"before: {json.dumps(before, default=str)}")
        r.log(f"after: {json.dumps(after, default=str)}")
        r.log(f"read back ok: {ok}")
        if not ok:
            sys.exit(1)


if __name__ == "__main__":
    main()
