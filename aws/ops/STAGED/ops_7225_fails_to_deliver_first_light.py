#!/usr/bin/env python3
"""ops 7225 - APPLY ONCE: first light of justhodl-fails-to-deliver.

The engine was deployed by the commit that carries this op. Its own schedule first fires at 14:10 UTC tomorrow; the
desk's page and the chart's button need its documents today. This op checks the deployed code is the reviewed code
and its schedule exists, then runs the engine ONCE by hand - a one-off run, disclosed to the owner - and reads what it
published: the desk, the whole table, a history file, as a page will read them from the site.

NEVER re-run as a check (every run of this op runs the engine again): ops 7224 (dry run) and ops 7226 (the live
proof) are the re-runnable ones. No key is read; a signed code address is used and never logged.
"""
from pathlib import Path
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-fails-to-deliver" / "source"))
NAME = "ops_7225_fails_to_deliver_first_light"
BUCKET, FN = "justhodl-dashboard-live", "justhodl-fails-to-deliver"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import ftd_build as B
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=330, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7225 - first light of the fails-to-deliver engine (apply once)")
        r.section("A. what is deployed")
        info = lam.get_function(FunctionName=FN)
        cfg = info["Configuration"]
        with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
            z = zipfile.ZipFile(io.BytesIO(resp.read()))
        same = all(z.read(name).decode("utf-8") == (ROOT / "aws/lambdas" / FN / "source" / name).read_text(encoding="utf-8") for name in ("ftd_build.py", "lambda_function.py"))
        r.log("code of %s; %s MB, %s s; state %s" % (str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("State")))
        check(same, "the deployed code is the repository's, byte for byte (ftd_build %s)" % B.VERSION)
        try:
            s = sched.get_schedule(Name="justhodl-fails-to-deliver-daily")
            check(s.get("State") == "ENABLED" and s.get("ScheduleExpression") == "cron(10 14 * * ? *)", "its schedule: %s %s (%s)" % (s.get("ScheduleExpression"), s.get("State"), s.get("ScheduleExpressionTimezone")))
        except Exception as e:  # noqa: BLE001
            check(False, "its schedule could not be read: %s" % type(e).__name__)
        if fails:
            r.fail("the engine was not run")
            return

        r.section("B. one run")
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        took = time.time() - t0
        r.log("ran %.0f s; status %s; function error %s" % (took, resp.get("StatusCode"), resp.get("FunctionError")))
        r.log("returned: %s" % json.dumps({k: v for k, v in out.items() if k not in ("headline", "boards")})[:900])
        if not check(out.get("ok") is True and not resp.get("FunctionError"), "the run completed"):
            return
        check(out.get("history_written") == out.get("history_files") == 256, "all 256 history files written on the first run (%s)" % out.get("history_written"))

        r.section("C. what it published")
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver.json")["Body"].read())
        table = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver/table.json")["Body"].read())
        h = desk["headline"]
        r.log("%s: %s securities, %s shares, $%sM; by class %s" % (desk["as_of"], format(h["securities"], ","), format(h["shares"], ","), format(round(h["usd"] / 1e6, 1), ","),
              "; ".join("%s $%sM" % (k, format(round(v["usd"] / 1e6, 1), ",")) for k, v in sorted(h["by_class"].items(), key=lambda t: -t[1]["usd"]))))
        check(set(h["by_class"]) <= set(B.CLASSES) and abs(sum(v["usd"] for v in h["by_class"].values()) - h["usd"]) < 1.0, "the classes are the six the page draws and add up to the total")
        r.log("share counts used for %s on the list; set aside as not fitting: %s; volume for %s" % (h["with_share_count"], h["share_count_set_aside"], h["with_volume"]))
        top = desk["boards"]["largest_of_shares_out"][:10]
        r.log("largest against shares outstanding: %s" % "; ".join("%s %.2f%%" % (x["s"], x["pso"]) for x in top))
        check(all(x["pso"] <= 50.0 for x in desk["boards"]["largest_of_shares_out"]), "no balance is measured against a share count it exceeds by half")
        r.log("threshold-like (%d): %s" % (h["threshold_like"], "; ".join("%s %d days %.2f%%" % (x["s"], x["thr"], x["pso"]) for x in desk["boards"]["threshold_like"][:12])))
        r.log("standing %d+ days with size (%d): %s" % (desk["rules"]["standing_days"], h["standing"], "; ".join("%s %d days" % (x["s"], x["run"]) for x in desk["boards"]["standing"][:10])))
        check(len(table["rows"]) == desk["table"]["rows"] == out["rows"], "the table carries every row the desk says (%s)" % format(len(table["rows"]), ","))
        for sym in ("NVDA", "IREN", desk["boards"]["largest_usd"][0]["s"]):
            key = "data/fails-to-deliver/h/%s.json" % B.bucket_of(sym)
            one = (json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()).get("symbols") or {}).get(sym)
            check(bool(one) and len(one["d"]) == len(one["sh"]) == len(one["px"]), "%s: its series is in %s (%s dates, latest %s shares)" % (sym, key, len(one["d"]) if one else 0, format(one["sh"][-1], ",") if one else "-"))

        r.section("D. as a page reads them, from the site")
        for path in ("data/fails-to-deliver.json", "data/fails-to-deliver/table.json", "data/fails-to-deliver/h/%s.json" % B.bucket_of("NVDA")):
            try:
                req = urllib.request.Request("https://justhodl.ai/%s?t=%d" % (path, time.time() * 1000), headers={"User-Agent": UA, "Accept-Encoding": "gzip"})
                with urllib.request.urlopen(req, timeout=40) as resp:
                    raw = resp.read()
                    check(resp.status == 200 and len(raw) > 1000, "https://justhodl.ai/%s answers %s (%s B on the wire, %s)" % (path, resp.status, format(len(raw), ","), resp.headers.get("Content-Encoding") or "not packed"))
            except Exception as e:  # noqa: BLE001
                check(False, "https://justhodl.ai/%s: %s" % (path, str(e)[:120]))
        r.kv(seconds=round(took), securities=h["securities"], usd_millions=round(h["usd"] / 1e6, 1), rows=len(table["rows"]), hand_runs=1, problems=len(fails))
        if not fails:
            r.ok("first light: the desk, the table and 256 history files are published")


if __name__ == "__main__":
    main()
