#!/usr/bin/env python3
"""ops 7357 - back up everything the grading-loop fix (2026-12-11 audit fix 1) changes, before it changes.

Copies only; nothing is deleted or overwritten in place:
  * on-demand DynamoDB backups of justhodl-signals and justhodl-outcomes (point-in-time recovery stays on as well)
  * S3 copies of the calibration and scorecard outputs, the SSM /justhodl/calibration/* values, and the live code
    package + configuration of justhodl-outcome-checker, justhodl-signal-scorecard and justhodl-calibrator,
    all under data/backups/grading-loop-20261211/
  * the EventBridge rules that start those three functions (listed, not changed)
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7357_grading_loop_backup"
BUCKET = "justhodl-dashboard-live"
PREFIX = "data/backups/grading-loop-20261211/"
FUNCTIONS = ["justhodl-outcome-checker", "justhodl-signal-scorecard", "justhodl-calibrator"]
S3_KEYS = ["calibration/weights.json", "calibration/latest.json", "data/signal-scorecard.json", "data/engine-alpha.json"]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    ddb = boto3.client("dynamodb", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    with report(NAME) as r:
        r.heading("Grading loop fix: backups before any change")
        r.section("DynamoDB on-demand backups")
        for table in ("justhodl-signals", "justhodl-outcomes"):
            try:
                b = ddb.create_backup(TableName=table, BackupName="%s-pre-grading-loop-%s" % (table, stamp))
                d = b["BackupDetails"]
                r.ok("%s backup %s status=%s bytes=%s" % (table, d["BackupArn"].split("/")[-1], d["BackupStatus"], d.get("BackupSizeBytes")))
            except Exception as e:  # noqa: BLE001
                r.fail("%s backup failed: %s" % (table, e))
            try:
                pitr = ddb.describe_continuous_backups(TableName=table)["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"]
                r.kv(table + " PITR", "%s earliest=%s" % (pitr.get("PointInTimeRecoveryStatus"), pitr.get("EarliestRestorableDateTime")))
            except Exception as e:  # noqa: BLE001
                r.warn("%s PITR read failed: %s" % (table, e))

        r.section("S3 outputs")
        for key in S3_KEYS:
            try:
                s3.copy_object(Bucket=BUCKET, Key=PREFIX + "s3/" + key, CopySource={"Bucket": BUCKET, "Key": key})
                h = s3.head_object(Bucket=BUCKET, Key=PREFIX + "s3/" + key)
                r.ok("%s -> %s (%d bytes)" % (key, PREFIX + "s3/" + key, h["ContentLength"]))
            except Exception as e:  # noqa: BLE001
                r.warn("%s copy failed: %s" % (key, e))

        r.section("SSM /justhodl/calibration/")
        params, token = [], None
        while True:
            kw = {"Path": "/justhodl/calibration", "Recursive": True, "WithDecryption": False}
            if token:
                kw["NextToken"] = token
            resp = ssm.get_parameters_by_path(**kw)
            params += [{"Name": p["Name"], "Type": p["Type"], "Value": p["Value"], "Version": p.get("Version"),
                        "LastModifiedDate": str(p.get("LastModifiedDate"))} for p in resp.get("Parameters", [])]
            token = resp.get("NextToken")
            if not token:
                break
        s3.put_object(Bucket=BUCKET, Key=PREFIX + "ssm/calibration-params.json", Body=json.dumps(params, indent=1).encode(),
                      ContentType="application/json")
        r.ok("%d parameters -> %sssm/calibration-params.json (%s)" % (len(params), PREFIX, ", ".join(p["Name"] for p in params)))

        r.section("Live Lambda code and configuration")
        for fn in FUNCTIONS:
            try:
                f = lam.get_function(FunctionName=fn)
                cfg = f["Configuration"]
                with urllib.request.urlopen(f["Code"]["Location"], timeout=60) as resp:
                    code = resp.read()
                s3.put_object(Bucket=BUCKET, Key=PREFIX + "lambda/%s.zip" % fn, Body=code)
                s3.put_object(Bucket=BUCKET, Key=PREFIX + "lambda/%s.config.json" % fn,
                              Body=json.dumps(cfg, indent=1, default=str).encode(), ContentType="application/json")
                r.ok("%s code %d bytes sha=%s mem=%s timeout=%s arch=%s modified=%s" % (
                    fn, len(code), cfg.get("CodeSha256"), cfg.get("MemorySize"), cfg.get("Timeout"),
                    cfg.get("Architectures"), cfg.get("LastModified")))
            except Exception as e:  # noqa: BLE001
                r.fail("%s backup failed: %s" % (fn, e))

        r.section("Schedules that start these functions")
        for fn in FUNCTIONS:
            arn = "arn:aws:lambda:us-east-1:857687956942:function:" + fn
            try:
                names = ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames", [])
                for n in names:
                    rule = ev.describe_rule(Name=n)
                    r.kv("%s <- %s" % (fn, n), "%s %s" % (rule.get("State"), rule.get("ScheduleExpression") or rule.get("EventPattern")))
                if not names:
                    r.kv(fn, "no rule targets this function directly")
            except Exception as e:  # noqa: BLE001
                r.warn("%s rule listing failed: %s" % (fn, e))


if __name__ == "__main__":
    main()
