"""ops 16023 - two gateways of 2025 could not be deployed again (a method of theirs has nothing behind it), so ops 16021 left them
answering. Their stages now let no question through (rate 0). Undo: UNDO = True takes the limit off."""
from pathlib import Path
import http.client
import sys
import time

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ops_report import report  # noqa: E402

UNDO, R, OLD, bad = False, "us-east-1", ("5caueylrke", "i3y8tfdp1k"), 0
with report("ops_16023_two_old_gateways") as rep:
    a1 = boto3.client("apigateway", region_name=R)
    for api in OLD:
        for s in a1.get_stages(restApiId=api)["item"]:
            ops = [{"op": "remove", "path": "/*/*"}] if UNDO else [{"op": "replace", "path": "/*/*/throttling/" + k, "value": "0"} for k in ("rateLimit", "burstLimit")]
            a1.update_stage(restApiId=api, stageName=s["stageName"], patchOperations=ops)
    time.sleep(45)
    seen = []
    for api in OLD:
        for s in a1.get_stages(restApiId=api)["item"]:
            for r in a1.get_resources(restApiId=api, limit=500)["items"]:
                if not set(r.get("resourceMethods", {})) & {"GET", "ANY"}:
                    continue
                c = http.client.HTTPSConnection("%s.execute-api.%s.amazonaws.com" % (api, R), timeout=20)
                c.request("GET", "/" + s["stageName"] + r["path"].replace("{proxy+}", "x"))
                seen.append(c.getresponse().status)
                c.close()
    bad = sum(x == 200 for x in seen)
    rep.log("%d questions to the two gateways, %d answered (%s)" % (len(seen), bad, sorted(set(seen))))
sys.exit(1 if bad and not UNDO else 0)
