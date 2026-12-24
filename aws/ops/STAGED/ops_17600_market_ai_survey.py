#!/usr/bin/env python3
"""ops 17600 - READ-ONLY survey for the market AI (Khalid Dec 24 17:56 UTC: an AI trained on all the system's data that predicts
assets, stocks, ETFs, liquidity, risk and plumbing and keeps learning). What ai.html's documents hold today, what SageMaker runs,
which dated histories the engines keep (first day, last day, fields), and the size of the private month-end banks. No licensed
row, note text or key is printed."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B, PRIV = "justhodl-dashboard-live", "justhodl-ai-857687956942"
DAY = re.compile(r"^(19|20)\d\d-\d\d(-\d\d)?")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1", config=Config(max_pool_connections=24))

    def get(k, b=B):
        try:
            raw = s3.get_object(Bucket=b, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), len(raw)
        except Exception as ex:  # noqa: BLE001
            return type(ex).__name__, 0

    def shape(x, depth=0):
        if isinstance(x, dict):
            ks = list(x)
            dated = [k for k in ks if DAY.match(str(k))]
            if len(dated) > 5:
                return "{%s..%s n=%d: %s}" % (min(dated), max(dated), len(dated), shape(x[dated[-1]], depth + 1))
            if depth > 3:
                return "{%d}" % len(ks)
            return "{" + ", ".join("%s:%s" % (k, shape(x[k], depth + 1)) for k in ks[:26]) + (", +%d" % (len(ks) - 26) if len(ks) > 26 else "") + "}"
        if isinstance(x, list):
            if not x:
                return "[]"
            if isinstance(x[0], str) and DAY.match(x[0]):
                return "[days %s..%s n=%d]" % (x[0][:10], str(x[-1])[:10], len(x))
            return "[n=%d %s]" % (len(x), shape(x[-1], depth + 2))
        return type(x).__name__ if not isinstance(x, str) else ("day" if DAY.match(x) else "s")

    src = "\n".join(p.read_text("utf-8", "ignore") for p in (ROOT / "aws/lambdas").glob("*/source/lambda_function.py"))
    keys = sorted(set(re.findall(r'"(data/[a-zA-Z0-9_./-]*(?:history|series)[a-zA-Z0-9_.-]*json(?:\.gz)?)"', src)))
    with report("ops_17600_market_ai_survey") as r:
        r.section("AI page documents")
        ai, n = get("data/ai.json")
        if isinstance(ai, dict):
            r.log("ai.json %d bytes, as of %s" % (n, ai.get("generated_at") or ai.get("as_of")))
            for k in ("market_model", "market_exam", "reasoning_exam", "coding_exam", "scoreboard", "student_wall", "gear_b", "market_read", "learning", "spend"):
                r.log("%s: %s" % (k, json.dumps(ai.get(k), default=str)[:1500]))
        for k in ("data/ai-student-desk.json", "data/ai/wall/student-latest.json", "data/student-state.json"):
            d, n = get(k)
            r.log("%s %d %s" % (k, n, json.dumps(d, default=str)[:900]))
        r.section("SageMaker")
        try:
            sm = boto3.client("sagemaker", "us-east-1")
            r.log("endpoints %s" % [(e["EndpointName"], e["EndpointStatus"]) for e in sm.list_endpoints()["Endpoints"]])
            r.log("jobs %s" % [(j["TrainingJobName"], j["TrainingJobStatus"], str(j["CreationTime"])[:16]) for j in sm.list_training_jobs(MaxResults=5)["TrainingJobSummaries"]])
        except Exception as ex:  # noqa: BLE001
            r.log("sagemaker read: %s" % str(ex)[:300])
        for k in ("factory/control/gearb.json", "factory/control/inference.json", "factory/exams/market/quant-latest.json"):
            d, n = get(k, PRIV)
            r.log("%s %s" % (k, json.dumps(d, default=str)[:900]))
        r.section("Private month-end banks (shape only)")
        for pre in ("sharadar-bank/m/", "sharadar-bank/sf1/t/", "sharadar-bank/sf2/m/", "sharadar-bank/holders/", "data/warm/gdelt-full/_state/", "data/warm/gdelt-full/v1/", "sharadar-bank/sfp/d/2026/"):
            n = size = 0
            tok, first, last = {}, None, None
            while True:
                q = s3.list_objects_v2(Bucket=B, Prefix=pre, **tok)
                for o in q.get("Contents", []):
                    n += 1
                    size += o["Size"]
                    first = first or o["Key"]
                    last = o["Key"]
                if not q.get("IsTruncated"):
                    break
                tok = {"ContinuationToken": q["NextContinuationToken"]}
            r.log("%s %d files %.1f MB %s .. %s" % (pre, n, size / 1e6, first, last))
        r.section("Dated histories, %d keys" % len(keys))
        with ThreadPoolExecutor(12) as ex:
            for k, (d, n) in zip(keys, ex.map(get, keys)):
                if n:
                    r.log("%s %d | %s" % (k, n, shape(d)[:900]))
                else:
                    r.log("%s missing" % k)


if __name__ == "__main__":
    main()
