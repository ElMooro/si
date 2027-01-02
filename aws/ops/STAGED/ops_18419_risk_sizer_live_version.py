"""ops 18419 - failing-engines task, Dec 27. justhodl-risk-sizer runs through alias `live` -> version 7 (Dec 22), frozen with
the service secret from before Dec 25, so its private file is refused (HTTP 401) every morning. $LATEST holds the current
secret and main's code (commit 43ecf19ad of Dec 24, which ops 17006 put in $LATEST but never published; 20 tests pass).
Publishes $LATEST, moves `live` to it, then runs `live` once with the daily rule's own input and reads the result.
UNDO: update_alias(FunctionName="justhodl-risk-sizer", Name="live", FunctionVersion="7"). No value is printed."""
from pathlib import Path
import base64
import hashlib
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FN = "justhodl-risk-sizer"


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")
    cur = hashlib.sha256(boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"].encode()).hexdigest()
    with report("ops_18419_risk_sizer_live_version") as r:
        r.heading("ops 18419 - risk sizer: live version with the current secret")
        latest = lam.get_function_configuration(FunctionName=FN)
        env = (latest.get("Environment") or {}).get("Variables") or {}
        if hashlib.sha256(env.get("JH_SERVICE_TOKEN", "").encode()).hexdigest() != cur:
            r.fail("$LATEST does not hold the current secret; nothing changed")
            return
        old = lam.get_alias(FunctionName=FN, Name="live")["FunctionVersion"]
        new = lam.publish_version(FunctionName=FN, CodeSha256=latest["CodeSha256"], Description="ops 18419: main's code (43ecf19ad), current service secret")["Version"]
        lam.update_alias(FunctionName=FN, Name="live", FunctionVersion=new)
        r.ok("live moved from version %s to %s. UNDO: update_alias FunctionVersion=%s" % (old, new, old))
        payload = "{}"
        for t in ev.list_targets_by_rule(Rule="justhodl-risk-sizer-daily").get("Targets", []):
            r.kv(rule_target=t["Arn"].split(":function:")[-1], has_input=bool(t.get("Input")))
            payload = t.get("Input") or payload
        time.sleep(3)
        res = lam.invoke(FunctionName=FN, Qualifier="live", Payload=payload.encode(), LogType="Tail")
        tail = base64.b64decode(res.get("LogResult", "")).decode(errors="replace")
        r.kv(status=res.get("StatusCode"), function_error=res.get("FunctionError") or "none", version=res.get("ExecutedVersion"))
        for line in tail.splitlines()[-14:]:
            line = re.sub(r"(https?://[^\s?'\"]+)\?[^\s'\"]*", r"\1?...", line)
            if line.startswith(("START", "END")):
                continue
            r.log(line[:260])
        body = res["Payload"].read()[:600].decode(errors="replace")
        r.log("answer (start): " + re.sub(r"[A-Za-z0-9_\-]{32,}", "<long>", body)[:400])


if __name__ == "__main__":
    main()
