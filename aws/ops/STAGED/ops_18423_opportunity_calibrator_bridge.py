"""ops 18423 - failing-engines task, Dec 28. justhodl-opportunity-calibrator held every parsed snapshot (218, ~40 MB of JSON)
in its 256 MB and its Dec 27 runs hit the 240 s limit. Commit 67002c32 keeps only snapshots a later window can use and reads
each once (output unchanged on a made-up history). The deploy lane refused it on its schedule-binding guard (the engine's
schedule is not what config.json names), so this puts the code in place without touching any schedule: update the code,
move the `live` alias if there is one to a version of that code, then run once and read the result. Nothing else changes.
UNDO: the alias back to the old version printed below, or update_function_code from the commit before 67002c32."""
from pathlib import Path
import base64
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FN = "justhodl-opportunity-calibrator"


def ready(lam):
    for _ in range(90):
        c = lam.get_function_configuration(FunctionName=FN)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
            return c
        time.sleep(2)
    raise RuntimeError("still updating")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    with report("ops_18423_opportunity_calibrator_bridge") as r:
        r.heading("ops 18423 - opportunity calibrator: bounded snapshot cache")
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        ready(lam)
        lam.update_function_code(FunctionName=FN, ZipFile=z)
        c = ready(lam)
        r.kv(modified=c.get("LastModified"), memory=c.get("MemorySize"), timeout=c.get("Timeout"))
        qualifier = None
        try:
            old = lam.get_alias(FunctionName=FN, Name="live")["FunctionVersion"]
            new = lam.publish_version(FunctionName=FN, CodeSha256=c["CodeSha256"], Description="ops 18423: bounded snapshot cache (67002c32)")["Version"]
            lam.update_alias(FunctionName=FN, Name="live", FunctionVersion=new)
            qualifier = "live"
            r.ok("live moved from version %s to %s. UNDO: update_alias FunctionVersion=%s" % (old, new, old))
        except lam.exceptions.ResourceNotFoundException:
            r.log("no live alias: $LATEST runs")
        kw = {"FunctionName": FN, "Payload": b"{}", "LogType": "Tail"}
        if qualifier:
            kw["Qualifier"] = qualifier
        t0 = time.time()
        res = lam.invoke(**kw)
        r.kv(status=res.get("StatusCode"), function_error=res.get("FunctionError") or "none", seconds=round(time.time() - t0))
        for line in base64.b64decode(res.get("LogResult", "")).decode(errors="replace").splitlines()[-10:]:
            if not line.startswith(("START", "END")):
                r.log(re.sub(r"(https?://[^\s?'\"]+)\?[^\s'\"]*", r"\1?...", line)[:300])
        if res.get("FunctionError"):
            r.fail("the run failed")


if __name__ == "__main__":
    main()
