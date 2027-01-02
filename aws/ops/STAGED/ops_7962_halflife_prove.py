"""ops 7962 - prove justhodl-signal-halflife 2.0.0 live: check the deployed code is 2.0.0, invoke once (sync), then
read the REPORT line (duration, memory) and data/signal-halflife.json (LastModified, version, scan, summary)."""
from pathlib import Path
import base64
import json
import re
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-signal-halflife"
KEY = "data/signal-halflife.json"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=660, retries={"max_attempts": 0}))
    with report("ops_7962_halflife_prove") as r:
        r.heading("ops 7962 - signal-halflife 2.0.0 live run")
        r.section("deployed code")
        c = lam.get_function_configuration(FunctionName=FN)
        r.kv(memory=c.get("MemorySize"), timeout=c.get("Timeout"), modified=c.get("LastModified"), sha=c.get("CodeSha256"))
        import io
        import urllib.request
        import zipfile
        loc = lam.get_function(FunctionName=FN)["Code"]["Location"]
        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(loc, timeout=60).read()))
        src = z.read("lambda_function.py").decode()
        m = re.search(r'ENGINE_VERSION = "([^"]+)"', src)
        ver = m.group(1) if m else None
        if ver != "2.0.0":
            r.fail("deployed code version is %s, not 2.0.0 - deploy not finished" % ver)
            sys.exit(1)
        r.ok("deployed code is %s" % ver)
        before = s3.head_object(Bucket=B, Key=KEY)["LastModified"]
        r.kv(doc_before=str(before))
        r.section("invoke")
        t0 = time.time()
        started = datetime.now(timezone.utc)
        o = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        secs = round(time.time() - t0, 1)
        tail = base64.b64decode(o.get("LogResult", "")).decode(errors="replace")
        body = o["Payload"].read().decode(errors="replace")
        r.kv(started=started.isoformat(), wall_s=secs, status=o.get("StatusCode"), func_error=o.get("FunctionError") or "")
        r.log("response: " + body[:600])
        for line in tail.splitlines():
            if "REPORT" in line or "scanned" in line or "WARN" in line or "ERROR" in line or "computed" in line:
                r.log(line.strip()[:400])
        rep = re.search(r"Duration: ([\d.]+) ms.*Max Memory Used: (\d+) MB", tail)
        if rep:
            r.kv(duration_ms=rep.group(1), max_memory_mb=rep.group(2))
        if o.get("FunctionError"):
            r.fail("function error")
            sys.exit(1)
        r.section("document")
        h = s3.head_object(Bucket=B, Key=KEY)
        d = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
        r.kv(last_modified=str(h["LastModified"]), size=h["ContentLength"], computed_at=d.get("computed_at"),
             version=d.get("version"), n_outcomes=d.get("n_outcomes_scanned"), elapsed=d.get("elapsed_seconds"))
        r.log("scan " + json.dumps(d.get("scan")))
        r.log("summary " + json.dumps(d.get("summary")))
        for row in (d.get("rankings") or {}).get("strongest_edge", [])[:5]:
            r.log("strongest %s edge=%s peak@%sd half-life=%s n=%s" % (row["engine"], row["peak_edge"], row["peak_horizon_days"],
                                                                      row["half_life_days"], row["n_signals"]))
        hks = sorted({c["window_key"] for e in (d.get("engines") or {}).values() for c in e.get("decay_curve", [])},
                     key=lambda k: int(k[4:]) if k[4:].isdigit() else 0)
        r.log("horizons in curves: " + ", ".join(hks))
        hist = json.loads(s3.get_object(Bucket=B, Key="data/history/signal-halflife-history.json")["Body"].read())
        r.log("history last: " + json.dumps((hist.get("snapshots") or [])[-2:]))
        good = (h["LastModified"] > before and d.get("version") == "2.0.0" and (d.get("scan") or {}).get("complete")
                and (d.get("summary") or {}).get("n_engines", 0) > 100)
        if good:
            r.ok("document rewritten by 2.0.0 with a complete scan")
        else:
            r.fail("document not as expected")
            sys.exit(1)


if __name__ == "__main__":
    main()
