"""ops 20260 - the Copp buy rule on every engine, read back from AWS: each engine's live package carries the shared door, the switch runs once and holds
every live list against today's reading, the options volume engine runs once, both schedules are on. Reads packages, starts two of our own engines, changes nothing else."""
import glob
import gzip
import io
import json
import sys
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"


def main():
    s3, fn = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=295, retries={"max_attempts": 2}, max_pool_connections=12))

    def doc(k):
        b = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    want = sorted({Path(p).parts[-3] for p in glob.glob(str(ROOT / "aws/lambdas/*/source/lambda_function.py")) if "copp_gate_docs" in Path(p).read_text(encoding="utf-8")} | {"justhodl-paper-book"})

    def look(name):
        try:
            g = fn.get_function(FunctionName=name)
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=90).read()))
            src = z.read("lambda_function.py").decode("utf-8", "replace")
            good = ("copp_gate_docs" in src and "copp_gate_docs.py" in z.namelist() or name == "justhodl-paper-book" and "copp_gate" in src) and "copp_gate.py" in z.namelist()
            return name, "in" if good else "NOT IN", g["Configuration"]["LastModified"][:16]
        except fn.exceptions.ResourceNotFoundException:
            return name, "no such engine", ""
        except Exception as exc:  # noqa: BLE001
            return name, type(exc).__name__, ""
    with report("ops_20260_copp_rule_everywhere") as r:
        r.heading("The Copp buy rule on every engine")
        with ThreadPoolExecutor(8) as ex:
            got = list(ex.map(look, want))
        r.log("%d engines carry the door of %d" % (sum(x[1] == "in" for x in got), len(got)))
        out = [x for x in got if x[1] != "in"]
        for x in out:
            r.log("  %s: %s %s" % x)
        ok = not [x for x in out if x[1] != "no such engine"]
        for name in ("justhodl-copp-gate", "justhodl-spx-options-volume"):
            x = fn.invoke(FunctionName=name, InvocationType="RequestResponse", Payload=b"{}")
            r.log("%s %s %s" % (name, x.get("FunctionError") or "ran", x["Payload"].read().decode()[:700]))
            ok = ok and not x.get("FunctionError")
            s = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=name + "-daily")
            r.log("  schedule %s %s" % (s["ScheduleExpression"], s["State"]))
            ok = ok and s["State"] == "ENABLED"
        a = doc("data/copp-gate/audit.json")
        r.log("lists held %s, put right %s, not read %s, still saying buy %s" % (a["documents"], len(a["put_right"]), json.dumps(a["not_read"])[:600], json.dumps(a["still_say_buy"])[:900]))
        g, o, p = doc("data/copp-gate.json"), doc("data/spx-options-volume.json"), doc("data/copp-gate/n/N.json")
        r.log("switch open %s by %s; options day %s, %s days; NVDA %s" % (g["now"]["open"], g["now"]["by"], o["day"], o["days"], p["rows"].get("NVDA")))
        ok = ok and a["ok"] and o["days"] > 5000
        (r.ok if ok else r.fail)("the rule stands on every engine and list" if ok else "something is left")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
