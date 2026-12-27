#!/usr/bin/env python3
"""ops 18900 - READ-ONLY survey of the September coding model (Khalid Dec 27 14:00 UTC: "My ai should also learn and practice how to
code EVERYTHING"): the weights kept, every exam result, every training job, the lessons and their families, what stopped it.
Counts and scores only: no task text, no note, no key."""
from collections import Counter
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
P, LIVE = "justhodl-ai-857687956942", "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")

    def ls(pre):
        tok = {}
        while True:
            q = s3.list_objects_v2(Bucket=P, Prefix=pre, **tok)
            yield from q.get("Contents", [])
            if not q.get("IsTruncated"):
                return
            tok = {"ContinuationToken": q["NextContinuationToken"]}

    def get(k, b=P):
        try:
            return json.loads(s3.get_object(Bucket=b, Key=k)["Body"].read())
        except Exception as ex:  # noqa: BLE001
            return {"_error": type(ex).__name__}

    def short(d, n=900):
        return json.dumps(d, default=str)[:n]

    with report("ops_18900_coding_model_survey") as r:
        r.section("Folders")
        for pre in ("factory/models/base/", "factory/curriculum/code/verified/", "factory/curriculum/code/", "factory/exams/code/", "factory/gearb/", "factory/champions/", "factory/bursts/", "factory/traces/", "factory/pairs/"):
            n = size = 0
            last = None
            for o in ls(pre):
                n, size = n + 1, size + o["Size"]
                last = max(last, o["LastModified"]) if last else o["LastModified"]
            r.log("%s %d files, %.2f GB, newest %s" % (pre, n, size / 1e9, str(last)[:16]))
        r.section("Exam results")
        for o in sorted(ls("factory/exams/code/results/"), key=lambda x: x["LastModified"]):
            d = get(o["Key"])
            r.log("%s %s %s" % (str(o["LastModified"])[:16], o["Key"].split("/")[-1], short({k: d.get(k) for k in ("generation", "n", "score", "critical_failures", "decision", "delta", "evaluation_id")})))
        for k in ("factory/gearb/champion.json", "factory/control/gearb.json", "factory/control/inference.json", "factory/gearb/last_tick.json", "factory/exams/reasoning/latest.json"):
            r.log("%s %s" % (k, short(get(k))))
        r.section("Training jobs")
        rows = [(o["LastModified"], o["Key"]) for o in ls("factory/gearb/jobs/")]
        r.log("%d job files" % len(rows))
        for t, k in sorted(rows)[-24:]:
            d = get(k)
            r.log("%s %s %s" % (str(t)[:16], k.split("/")[-1], short({x: d.get(x) for x in ("job_name", "generation", "status", "kind", "mode", "estimated_usd", "rows", "launched_at")}, 400)))
        r.section("Datasets")
        for o in sorted(ls("factory/gearb/datasets/"), key=lambda x: x["LastModified"]):
            if o["Key"].endswith("manifest.json"):
                d = get(o["Key"])
                r.log("%s %s %s" % (str(o["LastModified"])[:16], o["Key"], short({x: d.get(x) for x in ("kept", "rows", "families", "by_family", "unique_tasks", "mode", "pairs")}, 300)))
        r.section("Lessons by family")
        c, lic, kb = Counter(), Counter(), 0
        keys = [o["Key"] for o in ls("factory/curriculum/code/verified/")]
        for k in keys:
            c["/".join(k.split("/")[4:-1]) or k.split("/")[-1].split("-")[0]] += 1
        r.log("%d files: %s" % (len(keys), short(c, 1200)))
        for k in keys[:: max(1, len(keys) // 25)][:25]:
            d = get(k)
            lic[(d.get("family"), d.get("source"), d.get("license"), d.get("kind"), d.get("checker"))] += 1
        r.log("sample of 25: %s" % [(list(map(str, a)), n) for a, n in lic.items()])
        r.log("keys of one: %s" % sorted(get(keys[0]))[:40] if keys else "none")
        ai = get("data/ai.json", LIVE)
        for k in ("coding_exam", "reasoning_exam", "gear_b"):
            r.log("ai.json %s: %s" % (k, short(ai.get(k), 1600)))
        r.section("SageMaker now")
        sm = boto3.client("sagemaker", "us-east-1")
        try:
            r.log("endpoints %s" % [(e["EndpointName"], e["EndpointStatus"]) for e in sm.list_endpoints()["Endpoints"]])
            r.log("last jobs %s" % [(j["TrainingJobName"], j["TrainingJobStatus"], str(j["CreationTime"])[:16]) for j in sm.list_training_jobs(MaxResults=6)["TrainingJobSummaries"]])
        except Exception as ex:  # noqa: BLE001
            r.log("sagemaker: %s" % str(ex)[:200])


if __name__ == "__main__":
    main()
