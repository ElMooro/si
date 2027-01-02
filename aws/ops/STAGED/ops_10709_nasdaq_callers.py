"""ops 10709 (watchlist task, read only): which engines have been calling Nasdaq Data Link since the account lock (Dec 16).
Daily Lambda invocations Dec 12-21 for every function that reads the Nasdaq Data Link key, plus who triggers
nasdaq-datalink-agent (its resource policy / event sources).  Nasdaq's lock note says the account went over its speed limit;
calls made while locked may keep it locked."""
import datetime as dt
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
FNS = ["nasdaq-datalink-agent", "justhodl-sharadar-bank", "justhodl-retail-flow", "justhodl-provider-catalog"]


def main():
    import boto3
    from ops_report import report
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    end = dt.datetime.now(dt.timezone.utc)
    start = end - dt.timedelta(days=9)
    with report("ops_10709_nasdaq_callers") as r:
        for fn in FNS:
            try:
                d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Invocations", Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                             StartTime=start, EndTime=end, Period=86400, Statistics=["Sum"])
                pts = sorted((p["Timestamp"].strftime("%m-%d"), int(p["Sum"])) for p in d["Datapoints"])
                r.log("%-28s %s" % (fn, " ".join("%s:%d" % p for p in pts) or "no invocations"))
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %r" % (fn, ex))
        try:
            pol = json.loads(lam.get_policy(FunctionName="nasdaq-datalink-agent")["Policy"])
            for s in pol.get("Statement") or []:
                r.log("agent may be invoked by: %s %s" % (s.get("Principal"), json.dumps(s.get("Condition"))[:200]))
        except Exception as ex:  # noqa: BLE001
            r.log("agent policy: %r" % ex)
        try:
            for m in lam.list_event_source_mappings(FunctionName="nasdaq-datalink-agent").get("EventSourceMappings") or []:
                r.log("event source: %s %s" % (m.get("EventSourceArn"), m.get("State")))
            for u in lam.list_function_url_configs(FunctionName="nasdaq-datalink-agent").get("FunctionUrlConfigs") or []:
                r.log("function URL present (auth %s)" % u.get("AuthType"))
        except Exception as ex:  # noqa: BLE001
            r.log("agent sources: %r" % ex)
        r.ok("done")


if __name__ == "__main__":
    main()
