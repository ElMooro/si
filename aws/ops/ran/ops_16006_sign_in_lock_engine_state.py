"""ops 16006 - read-only: how each engine of ops 16005 stands (entry point, update state, answer, start errors).

GET and Describe calls only; findings are committed encrypted (checks/sealed_report.py)."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import ast
import re
import sys
import time
import traceback
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402
from botocore.config import Config  # noqa: E402
import jh_pass  # noqa: E402

SRC = next(ROOT.glob("aws/ops/*/ops_16005_sign_in_lock_engine_addresses.py")).read_text()
ENGINES = ast.literal_eval(re.search(r"^ENGINES = (\{.*?^\})", SRC, re.S | re.M)[1])
CFG = Config(max_pool_connections=20, connect_timeout=10, read_timeout=30, retries={"max_attempts": 4})
lam = boto3.client("lambda", region_name="us-east-1", config=CFG)
logs = boto3.client("logs", region_name="us-east-1", config=CFG)


def asked(url):
    """As a stranger would ask: jh_pass is imported for ops scripts, so the plain opener is used on purpose."""
    req = urllib.request.Request(url, headers={"User-Agent": "justhodl-door-check"})
    try:
        with jh_pass.plain_open(urllib.request.build_opener(), req, None, 25) as f:
            return f.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception as e:  # noqa: BLE001
        return type(e).__name__


def look(name):
    row = {"name": name}
    try:
        c = lam.get_function_configuration(FunctionName=name)
        row.update(entry=c["Handler"], state=c.get("State"), update=c.get("LastUpdateStatus"), at=c["LastModified"][11:19])
        try:
            row["answer"] = asked(lam.get_function_url_config(FunctionName=name)["FunctionUrl"])
        except lam.exceptions.ResourceNotFoundException:
            row["answer"] = "no address"
        if c["Handler"].startswith("door_guard."):
            t = c["LastModified"][:19]
            since = int(time.mktime(time.strptime(t, "%Y-%m-%dT%H:%M:%S")) - time.timezone) * 1000
            try:
                got = logs.filter_log_events(logGroupName="/aws/lambda/" + name, startTime=since, filterPattern='?"[door]" ?ImportModuleError ?"Runtime." ?Traceback', limit=50)["events"]
                row["door"] = sum("would be refused" in e["message"] for e in got)
                row["mode not read"] = sum("mode not read" in e["message"] for e in got)
                row["errors"] = [e["message"].strip()[:140] for e in got if re.search(r"ImportModule|Runtime\.|Traceback", e["message"])][:2]
            except logs.exceptions.ResourceNotFoundException:
                row["errors"] = ["no log yet"]
    except Exception as e:  # noqa: BLE001
        row["stopped"] = "%s %s" % (type(e).__name__, str(e)[:120])
    return row


def main():
    import sealed_report
    out, stopped = [], False
    with report("ops_16006_sign_in_lock_engine_state") as rep:
        rep.heading("16006 - engines with an address of their own, read only")
        try:
            try:
                out.append("mode " + boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/door/mode")["Parameter"]["Value"])
            except Exception as e:  # noqa: BLE001
                out.append("mode: " + type(e).__name__)
            with ThreadPoolExecutor(12) as ex:
                rows = list(ex.map(look, ENGINES))
            out.append("guarded %d of %d" % (sum(r.get("entry", "").startswith("door_guard.") for r in rows), len(rows)))
            out += [" | ".join("%s=%s" % kv for kv in r.items() if kv[1] not in ([], 0)) for r in rows]
        except Exception:  # noqa: BLE001
            stopped = True
            out.append("stopped " + traceback.format_exc()[-1200:])
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed")
    if stopped:
        sys.exit(1)


if __name__ == "__main__":
    main()
