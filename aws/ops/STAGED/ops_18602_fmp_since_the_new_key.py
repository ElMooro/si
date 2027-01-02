"""ops 18602 - after the new FMP key (ops 18601): the one JavaScript engine that reads the parameter starts again; then read-only: which engines that hold the
key ran while the old one may already have been refused (from 23:20 UTC, 2026-12-25), with what errors, and which logs speak of a refusal by FMP, before and after the switch;
the state of the two FMP banks; engines in the other region and published versions.  Sealed; public: counts only."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "scripts"):
    sys.path.insert(0, str(ROOT / p))
A = datetime(2026, 12, 25, 23, 10, tzinfo=timezone.utc)
SWITCHED = datetime(2026, 12, 25, 23, 35, tzinfo=timezone.utc)
WORDS = '?"HTTP Error 401" ?"HTTP Error 403" ?"401" ?"Invalid API" ?"Error Message" ?"Task timed out" ?"Traceback"'
HIDE = re.compile(r"(?i)(apikey=|api_key=|key=)[A-Za-z0-9%._-]+")


def main():
    import boto3
    from botocore.config import Config
    import service_secret as ss
    from ops_report import report
    import sealed_report
    cfg = Config(retries={"max_attempts": 10, "mode": "adaptive"}, max_pool_connections=20)
    lam, logs, cw, s3 = (boto3.client(n, region_name="us-east-1", config=cfg) for n in ("lambda", "logs", "cloudwatch", "s3"))
    out, now = {}, datetime.now(timezone.utc)
    with report("ops_18602_fmp_since_the_new_key") as r:
        r.heading("ops 18602 - engines around the change of the FMP key")
        r.log("justhodl-portfolio: " + ss.start_again(lam, "justhodl-portfolio"))
        text, names = re.compile(r"FMP_KEY|FMP_API_KEY|/justhodl/fmp"), set()
        for p in (ROOT / "aws/lambdas").glob("*/source/**/*"):
            if p.suffix in (".py", ".js", ".mjs") and text.search(p.read_text(errors="replace")):
                names.add(p.relative_to(ROOT / "aws/lambdas").parts[0])
        live, versions = set(), []
        for page in lam.get_paginator("list_functions").paginate():
            for f in page["Functions"]:
                live.add(f["FunctionName"])
                if any(k.startswith("FMP") for k in (f.get("Environment") or {}).get("Variables") or {}):
                    names.add(f["FunctionName"])
        names = sorted(names & live)

        def alias(n):
            return [(n, a["Name"], a["FunctionVersion"]) for a in lam.list_aliases(FunctionName=n)["Aliases"] if a["FunctionVersion"] != "$LATEST"]
        with ThreadPoolExecutor(6) as ex:
            versions = [x for v in ex.map(alias, names) for x in v]
        west = boto3.client("lambda", region_name="us-west-2", config=cfg)
        out["other region"] = [f["FunctionName"] for p in west.get_paginator("list_functions").paginate() for f in p["Functions"] if any(k.startswith("FMP") for k in (f.get("Environment") or {}).get("Variables") or {})]
        out["aliases"] = versions
        got = {}
        for i in range(0, len(names), 240):
            q = [{"Id": "%s%d" % (m[0].lower(), i + j), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m, "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 60, "Stat": "Sum"}}
                 for j, n in enumerate(names[i:i + 240]) for m in ("Invocations", "Errors")]
            for part in range(0, len(q), 480):
                for x in cw.get_metric_data(MetricDataQueries=q[part:part + 480], StartTime=A, EndTime=now)["MetricDataResults"]:
                    n = names[int(x["Id"][1:])]
                    for t, v in zip(x["Timestamps"], x["Values"]):
                        if v:
                            got.setdefault(n, {}).setdefault(t.strftime("%H:%M"), {})[x["Id"][0]] = v
        out["ran"] = got

        def words(n):
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + n, startTime=int(A.timestamp() * 1000), endTime=int(now.timestamp() * 1000), filterPattern=WORDS, limit=60)["events"]
                return n, [(datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S"), HIDE.sub(r"\1...", e["message"].strip())[:240]) for e in ev]
            except Exception as e:  # noqa: BLE001
                return n, [["", type(e).__name__]]
        with ThreadPoolExecutor(10) as ex:
            out["words"] = {n: m for n, m in ex.map(words, sorted(got)) if m}
        for n in ("justhodl-fmp-walker", "justhodl-fmp-bank"):
            ev = [e for p in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + n, startTime=int(A.timestamp() * 1000)) for e in p["events"]]
            out["log " + n] = [HIDE.sub(r"\1...", e["message"].strip())[:700] for e in ev[-40:]]
        late = {n: [t for t in v if t >= SWITCHED.strftime("%H:%M")] for n, v in got.items()}
        r.log("%d engines, %d ran since 23:10 UTC (%d of them since the switch); with errors: %d; whose log holds such words: %d; other region: %d; pinned versions: %d" % (
            len(names), len(got), sum(bool(v) for v in late.values()), sum(any("e" in m for m in v.values()) for v in got.values()), len(out["words"]), len(out["other region"]), len(versions)))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
