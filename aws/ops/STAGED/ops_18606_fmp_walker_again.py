"""ops 18606 - the FMP walker's daily run was cut short at 23:28 UTC (2026-12-25) when FMP refused the old key: it runs once more on the new key (its own limits hold: time, bytes,
one at a time), then read-only: which lists FMP still refuses, and whether any engine's log speaks of a refused FMP key since the change.  Sealed; public: counts only."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
B, N = "justhodl-dashboard-live", "justhodl-fmp-walker"
SINCE = datetime(2026, 12, 25, 23, 36, tzinfo=timezone.utc)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    cfg = Config(retries={"max_attempts": 10, "mode": "adaptive"}, max_pool_connections=20)
    s3, lam, logs, cw = (boto3.client(n, region_name="us-east-1", config=cfg) for n in ("s3", "lambda", "logs", "cloudwatch"))
    out = {}

    def read(key):
        b = s3.get_object(Bucket=B, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report("ops_18606_fmp_walker_again") as r:
        r.heading("ops 18606 - the FMP walker once more")
        while datetime.now(timezone.utc).strftime("%Y-%m-%d") == "2026-12-25":     # it asks a refused list again on the next UTC day
            time.sleep(10)
        t = time.time()
        before = (read("data/warm/fmp/_state/state.json").get("last_run") or {}).get("finished_at")
        lam.invoke(FunctionName=N, InvocationType="Event", Payload=b"{}")
        st = {}
        while time.time() - t < 1080:
            time.sleep(20)
            st = read("data/warm/fmp/_state/state.json")
            if (st.get("last_run") or {}).get("finished_at") != before:
                break
        run = st.get("last_run") or {}
        cat = (read("data/warm/fmp/catalog.json") or {}).get("datasets") or {}
        out["walker"] = {"run": run, "key": st.get("key_status"), "hold": st.get("bandwidth_hold_until"), "refused": sorted(k for k, v in cat.items() if v.get("last_verdict") == "http401")}
        r.log("walker: key %s, %s seconds, answers %s, still refused for the key: %d lists" % (st.get("key_status"), run.get("seconds"), json.dumps(run.get("http")), len(out["walker"]["refused"])))
        names = [f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"] if any(k.startswith("FMP") for k in (f.get("Environment") or {}).get("Variables") or {})]
        names += ["justhodl-portfolio"]
        ran, now = {}, datetime.now(timezone.utc)
        for i in range(0, len(names), 240):
            q = [{"Id": "%s%d" % (m[0].lower(), i + j), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m, "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 60, "Stat": "Sum"}}
                 for j, n in enumerate(names[i:i + 240]) for m in ("Invocations", "Errors")]
            for part in range(0, len(q), 480):
                for x in cw.get_metric_data(MetricDataQueries=q[part:part + 480], StartTime=SINCE, EndTime=now)["MetricDataResults"]:
                    if sum(x["Values"]):
                        ran.setdefault(names[int(x["Id"][1:])], {})[x["Id"][0]] = sum(x["Values"])
        hide = re.compile(r"(?i)(key=)[A-Za-z0-9%._-]+")

        def words(n):
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + n, startTime=int(SINCE.timestamp() * 1000), filterPattern='?"HTTP Error 401" ?"http401" ?"HTTP 401" ?"Invalid API KEY" ?"Invalid API key"', limit=20)["events"]
                return n, [hide.sub(r"\1...", e["message"].strip())[:240] for e in ev]
            except Exception as e:  # noqa: BLE001
                return n, [type(e).__name__]
        with ThreadPoolExecutor(10) as ex:
            out["words"] = {n: m for n, m in ex.map(words, sorted(ran)) if m}
        out["ran"] = ran
        r.log("since the change: %d engines that hold the key ran %d times, %d errors, %d logs speak of a refusal" % (len(ran), sum(v.get("i", 0) for v in ran.values()), sum(v.get("e", 0) for v in ran.values()), len(out["words"])))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return 0 if st.get("key_status") == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
