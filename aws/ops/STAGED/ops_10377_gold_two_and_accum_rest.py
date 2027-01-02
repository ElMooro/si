"""ops 10377 - (1) wire UAE and China gold reserves (IMF International Liquidity gold at SDR 35 an ounce, in tonnes):
both equal TradingView's figure; the Trading Economics value is a quarter older and was not part of the match.
(2) Put the today-only ("accum") Yahoo rows that are not yet on a daily top-up schedule (ops 10362 covered the 787
from ops 10361; ops 10363 / 10364 added more) on one more schedule, justhodl-symdir-accum-warm-4 at 22:52 UTC, under
Khalid's Dec 20 14:40 UTC "Add the daily job" for the today-only rows.  Same target, input shape and role as ops 10362;
listed in the bucket schedule manifest (the repo manifest entry is committed beside this op).  Undo: delete it."""
import json
import pathlib
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
F_GOLD = 8.886707657142857e-07
FN_ARN = "arn:aws:lambda:us-east-1:857687956942:function:justhodl-symdir"
PICKS = {
    "ECONOMICS:AEGRES": {"kind": "imfsdmx", "flow": "IL", "ver": "13.0.1", "key": "ARE.GOLD35P_REVS.XDR.M", "scale": F_GOLD,
                         "name": "United Arab Emirates Gold Reserves", "why": "IMF International Liquidity gold volume in tonnes; equals TradingView's figure (ops 10377)"},
    "ECONOMICS:CNGRES": {"kind": "imfsdmx", "flow": "IL", "ver": "13.0.1", "key": "CHN.GOLD35P_REVS.XDR.M", "scale": F_GOLD,
                         "name": "China Gold Reserves", "why": "IMF International Liquidity gold volume in tonnes; equals TradingView's figure (ops 10377)"},
}


def load(name, rel):
    import importlib.util as iu
    s = iu.spec_from_file_location(name, ROOT / rel)
    m = iu.module_from_spec(s)
    s.loader.exec_module(m)
    return m


def main():
    import boto3
    from ops_report import report
    P = load("p", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    W = load("w70", "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    s3 = boto3.client("s3")
    sch = boto3.client("scheduler", region_name="us-east-1")
    with report("ops_10377_gold_two_and_accum_rest") as r:
        covered = set()
        for n in (1, 2, 3):
            try:
                covered |= set(json.loads(sch.get_schedule(Name="justhodl-symdir-accum-warm-%d" % n)["Target"]["Input"]).get("ids") or [])
            except Exception as ex:  # noqa: BLE001
                r.log("schedule %d: %r" % (n, ex))
        mp = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read()).get("map") or {}
        rest = sorted(t for t, e in mp.items() if isinstance(e, dict) and e.get("kind") == "yahoo" and e.get("accum") is True and t not in covered)
        r.kv(covered=len(covered), accum_in_map=sum(1 for e in mp.values() if isinstance(e, dict) and e.get("accum") is True), rest=len(rest))
        if rest:
            role = sch.get_schedule(Name="justhodl-symdir-accum-warm-1")["Target"]["RoleArn"]
            inp = json.dumps({"mode": "fmp-warm", "ids": rest[:300], "nocache": True, "budget_s": 600})
            args = dict(Name="justhodl-symdir-accum-warm-4", GroupName="default", ScheduleExpression="cron(52 22 * * ? *)",
                        ScheduleExpressionTimezone="UTC", State="ENABLED", FlexibleTimeWindow={"Mode": "OFF"},
                        Description="Daily top-up of today-only watchlist rows (ops 10377)",
                        Target={"Arn": FN_ARN, "RoleArn": role, "Input": inp, "RetryPolicy": {"MaximumRetryAttempts": 0}})
            try:
                sch.create_schedule(**args)
            except sch.exceptions.ConflictException:
                sch.update_schedule(**args)
            raw = s3.get_object(Bucket=P.BUCKET, Key="config/schedule-manifest.json")["Body"].read()
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            s3.put_object(Bucket="justhodl-ops-private-857687956942", Key="backups/accum-warm-%s/schedule-manifest.json" % stamp, Body=raw)
            m = json.loads(raw)
            m["schedules"] = [x for x in m.get("schedules") or [] if x.get("name") != "justhodl-symdir-accum-warm-4"] + [
                {"expr": "cron(52 22 * * ? *)", "group": "default", "kind": "scheduler", "name": "justhodl-symdir-accum-warm-4", "state": "ENABLED",
                 "timezone": "UTC", "targets": [{"arn": FN_ARN, "input": inp, "path": None}]}]
            s3.put_object(Bucket=P.BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.log("schedule 4 ids: %s" % rest)
            r.log("schedule 4 input: %s" % inp)
        tf = pathlib.Path(tempfile.gettempdir()) / "ops_10377_picks.json"
        tf.write_text(json.dumps(PICKS))
    sys.argv = [sys.argv[0], "--picks", str(tf)]
    W.main()


if __name__ == "__main__":
    main()
