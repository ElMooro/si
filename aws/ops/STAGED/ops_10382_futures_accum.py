"""ops 10382 - wire the front-month futures rows (and the Nifty SmallCap 100 index) for which Yahoo gives only
today's figure, equal to TradingView's close (ops 10380), as "accum" aliases (symdir free_lanes 2.7): each row shows
today's figure and its line grows a day at a time.  Then adds them to the daily top-up schedule
justhodl-symdir-accum-warm-4 (Khalid Dec 20 14:40 UTC "Add the daily job" covers the today-only rows).
Names from TradingView's own descriptions (Khalid Dec 20 16:32 UTC)."""
import json
import pathlib
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
ROWS = {"CBOT_MINI:10Y1!": ("10Y=F", "10-Year Yield Futures"), "CBOT_MINI:2YY1!": ("2YY=F", "2-Year Yield Futures"),
        "CBOT_MINI:30Y1!": ("30Y=F", "30-Year Yield Futures"), "CME:SR31!": ("SR3=F", "Three-Month SOFR Futures"),
        "CME_MINI:E71!": ("E7=F", "E-mini Euro FX Futures"), "CME_MINI:J71!": ("J7=F", "E-mini Japanese Yen Futures"),
        "CME_MINI:EMD1!": ("EMD=F", "E-mini S&P MidCap 400 Futures"), "COMEX_MINI:MHG1!": ("MHG=F", "Micro Copper Futures"),
        "CBOT:AW1!": ("AW=F", "Bloomberg Commodity Index Futures"), "CME:NDA1!": ("NDA=F", "Nasdaq-100 Annual Dividend Index Futures"),
        "CME:RDA1!": ("RDA=F", "Russell 2000 Annual Dividend Index Futures"), "NSE:CNXSMALLCAP": ("^CNXSC", "Nifty SmallCap 100 Index")}


def load(name, rel):
    import importlib.util as iu
    s = iu.spec_from_file_location(name, ROOT / rel)
    m = iu.module_from_spec(s)
    s.loader.exec_module(m)
    return m


def main():
    import boto3
    from ops_report import report
    W = load("w70", "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    P = load("p", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    picks = {t: {"kind": "yahoo", "symbol": s, "accum": True, "name": d,
                 "why": "same contract on Yahoo, named from TradingView's own description; today's figure equals TradingView's close (ops 10380/10382)"}
             for t, (s, d) in ROWS.items()}
    sch = boto3.client("scheduler", region_name="us-east-1")
    s3 = boto3.client("s3")
    with report("ops_10382_futures_accum") as r:
        g = sch.get_schedule(Name="justhodl-symdir-accum-warm-4")
        inp = json.loads(g["Target"]["Input"])
        ids = sorted(set(inp.get("ids") or []) | set(ROWS))
        inp["ids"] = ids
        tgt = dict(g["Target"], Input=json.dumps(inp))
        sch.update_schedule(Name=g["Name"], GroupName=g.get("GroupName", "default"), ScheduleExpression=g["ScheduleExpression"],
                            ScheduleExpressionTimezone=g.get("ScheduleExpressionTimezone", "UTC"), State=g["State"],
                            FlexibleTimeWindow=g["FlexibleTimeWindow"], Description=g.get("Description", ""), Target=tgt)
        raw = s3.get_object(Bucket=P.BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        s3.put_object(Bucket="justhodl-ops-private-857687956942", Key="backups/accum-warm-%s/schedule-manifest.json" % stamp, Body=raw)
        m = json.loads(raw)
        for x in m.get("schedules") or []:
            if x.get("name") == "justhodl-symdir-accum-warm-4":
                x["targets"][0]["input"] = json.dumps(inp)
        s3.put_object(Bucket=P.BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
        r.kv(schedule4_ids=len(ids))
        r.log("schedule 4 input: %s" % json.dumps(inp))
        tf = pathlib.Path(tempfile.gettempdir()) / "ops_10382_picks.json"
        tf.write_text(json.dumps(picks))
    sys.argv = [sys.argv[0], "--picks", str(tf)]
    W.series.__defaults__ = (1,)                                   # accum rows answer from their first day
    W.main()


if __name__ == "__main__":
    main()
