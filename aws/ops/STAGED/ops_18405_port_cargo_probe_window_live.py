"""ops 18405 - port cargo, second fix: the engine's own field probe (discover_fields) also asked an unbounded newest row and now uses the same 90-day window. Since Dec 24 the IMF's Daily_Ports_Data refuses an unbounded "newest row" question
(order by date over its whole history) after ~55 s with code 400; a 90-day window answers at once (ops 18403).
Main asks the newest row inside that window. This op deploys it, runs it live and reads data/port-cargo.json back.
It also gives justhodl-ka-metrics a 600 s limit (Dec 24 runs hit 300 s; Dec 25 took 232 s). No keys printed."""
from pathlib import Path
import base64
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-port-cargo"


def settle(lam, fn):
    c = {}
    for _ in range(60):
        time.sleep(5)
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
            return c
    return c


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=840, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_18405_port_cargo_probe_window_live") as r:
        r.heading("ops 18405 - port cargo asks the newest day inside a window; live run")
        src = (ROOT / "aws" / "lambdas" / FN / "source" / "cargo_measurements.py").read_text()
        if "NEWEST_WINDOW_DAYS" not in src or "timedelta(days=90)).isoformat()" not in (ROOT / "aws" / "lambdas" / FN / "source" / "lambda_function.py").read_text():
            r.fail("main does not carry the window change")
            sys.exit(1)
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        for _ in range(10):
            try:
                lam.update_function_code(FunctionName=FN, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(15)
        c = settle(lam, FN)
        if c.get("LastUpdateStatus") != "Successful":
            r.fail("update did not settle")
            sys.exit(1)
        r.ok("port cargo code in place (%d bytes), modified %s" % (len(z), c.get("LastModified")))
        for _ in range(10):
            try:
                lam.update_function_configuration(FunctionName="justhodl-ka-metrics", Timeout=600)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(15)
        k = settle(lam, "justhodl-ka-metrics")
        r.kv(ka_metrics_timeout=k.get("Timeout"), ka_status=k.get("LastUpdateStatus"))
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, Payload=b"{}", LogType="Tail")
        body = out["Payload"].read() or b"{}"
        tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
        r.kv(seconds=round(time.time() - t0), function_error=out.get("FunctionError"), body=body.decode("utf-8", "replace")[:300])
        for line in tail.splitlines():
            if "[port-cargo]" in line or "ERROR" in line or line.startswith("REPORT"):
                r.log(line.strip()[:300])
        h = s3.head_object(Bucket=BUCKET, Key="data/port-cargo.json")
        d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/port-cargo.json")["Body"].read())
        r.kv(written=h["LastModified"].isoformat(), generated_at=d.get("generated_at"), status=d.get("status"),
             data_through=d.get("data_through") or d.get("latest_date") or d.get("as_of"), ports=d.get("n_ports") or len(d.get("ports") or []))
        if h["LastModified"].strftime("%Y-%m-%d") == time.strftime("%Y-%m-%d", time.gmtime()):
            r.ok("port cargo published live")
        else:
            r.warn("port cargo did not publish")


if __name__ == "__main__":
    main()
