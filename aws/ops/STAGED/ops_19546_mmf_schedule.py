"""ops 19546 - read-only: is the money fund flow engine in place, with its daily start?"""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "aws/ops"))
import boto3  # noqa: E402
from ops_report import report  # noqa: E402

FN = "justhodl-money-fund-flows"
with report("ops_19546_mmf_schedule") as r:
    c = boto3.client("lambda", region_name="us-east-1").get_function_configuration(FunctionName=FN)
    s = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=FN + "-daily")
    r.kv(modified=c["LastModified"], memory=c["MemorySize"], timeout=c["Timeout"], arch=c["Architectures"][0], state=s["State"], cron=s["ScheduleExpression"], zone=s["ScheduleExpressionTimezone"])
    r.ok("in place")
