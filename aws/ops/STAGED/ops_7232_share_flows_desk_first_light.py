#!/usr/bin/env python3
"""ops 7232 - APPLY ONCE: first light of justhodl-share-flows-desk.

The engine was deployed by the commit before this run. Its own schedule first fires at 08:20 UTC tomorrow; the desk's
page needs its documents today. This op

  A. checks the deployed code is the reviewed code and its schedule exists
  B. declares, in the bucket's schedule manifest (the copy the reconciler reads), the two schedules added today -
     justhodl-fails-to-deliver-daily and justhodl-share-flows-desk-daily - exactly as the repository's manifest
     declares them, after backing the previous copy up; nothing else in that document is touched
  C. runs the engine ONCE by hand - a one-off run, disclosed to the owner
  D. reads what it published, as a page will read it from the site

NEVER re-run as a check (every run of this op runs the engine again): ops 7231 (dry run) and ops 7233 (the live proof)
are the re-runnable ones. No key is read; a signed code address is used and never logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-share-flows-desk" / "source"))
NAME = "ops_7232_share_flows_desk_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE, FN = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT, "justhodl-share-flows-desk"
MANIFEST = "config/schedule-manifest.json"
DECLARE = ("justhodl-fails-to-deliver-daily", "justhodl-share-flows-desk-daily")
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"


def usd(v):
    if v is None:
        return "-"
    a = abs(v)
    return ("-" if v < 0 else "") + ("$%.1fbn" % (a / 1e9) if a >= 1e9 else "$%.1fM" % (a / 1e6) if a >= 1e6 else "$%.0fK" % (a / 1e3))


def pc(v, d=1):
    return "-" if v is None else ("%+." + str(d) + "f%%") % v


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sf_build as B
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=930, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7232 - first light of the Share Flows desk engine (apply once)")
        r.section("A. what is deployed")
        info = lam.get_function(FunctionName=FN)
        cfg = info["Configuration"]
        with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
            z = zipfile.ZipFile(io.BytesIO(resp.read()))
        same = all(z.read(name).decode("utf-8") == (ROOT / "aws/lambdas" / FN / "source" / name).read_text(encoding="utf-8") for name in ("sf_build.py", "lambda_function.py"))
        r.log("code of %s; %s MB, %s s; state %s" % (str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("State")))
        check(same, "the deployed code is the repository's, byte for byte (sf_build %s)" % B.VERSION)
        try:
            s = sched.get_schedule(Name="justhodl-share-flows-desk-daily")
            check(s.get("State") == "ENABLED" and s.get("ScheduleExpression") == "cron(20 8 * * ? *)", "its schedule: %s %s (%s)" % (s.get("ScheduleExpression"), s.get("State"), s.get("ScheduleExpressionTimezone")))
        except Exception as e:  # noqa: BLE001
            check(False, "its schedule could not be read: %s" % type(e).__name__)
        if fails:
            r.fail("nothing was changed and the engine was not run")
            return

        r.section("B. the bucket's schedule manifest")
        repo = json.loads((ROOT / MANIFEST).read_text(encoding="utf-8"))
        wanted = {x["name"]: x for x in repo["schedules"] if x["name"] in DECLARE}
        check(set(wanted) == set(DECLARE), "the repository's manifest declares both: %s" % sorted(wanted))
        live_text = s3.get_object(Bucket=BUCKET, Key=MANIFEST)["Body"].read().decode("utf-8")
        live = json.loads(live_text)
        have = {x["name"] for x in live.get("schedules") or []}
        add = [wanted[n] for n in DECLARE if n in wanted and n not in have]
        r.log("the bucket's copy declares %d rules and %d schedules; to add: %s" % (len(live.get("rules") or []), len(live.get("schedules") or []), [x["name"] for x in add] or "nothing"))
        if add and not fails:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.before.json" % stamp, Body=live_text.encode("utf-8"), ContentType="application/json")
            live["schedules"] = list(live.get("schedules") or []) + add
            new_text = json.dumps(live, indent=1, ensure_ascii=False) + "\n"
            s3.put_object(Bucket=BUCKET, Key=MANIFEST, Body=new_text.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
            back = json.loads(s3.get_object(Bucket=BUCKET, Key=MANIFEST)["Body"].read())
            names = [x["name"] for x in back["schedules"]]
            check(all(n in names for n in DECLARE) and len(names) == len(have) + len(add) and len(set(names)) == len(names) and back.get("rules") == json.loads(live_text).get("rules"),
                  "the bucket's manifest now declares %s; its rules and its other %d schedules are as they were (previous copy under s3://%s/backups/schedule-manifest/%s/)" % (
                      [x["name"] for x in add], len(have), PRIVATE, stamp))
        else:
            r.log("the bucket's manifest was not changed")

        r.section("C. one run")
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        took = time.time() - t0
        r.log("ran %.0f s; status %s; function error %s" % (took, resp.get("StatusCode"), resp.get("FunctionError")))
        r.log("returned: %s" % json.dumps({k: v for k, v in out.items() if k not in ("shown",)})[:1000])
        if not check(out.get("ok") is True and not resp.get("FunctionError") and out.get("written") == ["data/share-flows-desk/table.json", "data/share-flows-desk.json"], "the run completed and wrote the table, then the desk"):
            return
        check(took < 700, "the run took %.0f s of the function's 900" % took)
        try:
            conf = lam.get_function_configuration(FunctionName=FN)
            r.log("memory set %s MB" % conf.get("MemorySize"))
        except Exception:  # noqa: BLE001
            pass

        r.section("D. what it published")
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/share-flows-desk.json")["Body"].read())
        table = json.loads(s3.get_object(Bucket=BUCKET, Key="data/share-flows-desk/table.json")["Body"].read())
        rows = {x[0]: dict(zip(table["cols"], x)) for x in table["rows"]}
        h = desk["headline"]
        r.log("%s companies (old %s); a share count for %s; a market value for %s; insider trades for %s; price day %s" % (
            format(h["companies"], ","), h["old"], format(h["with_share_count"], ","), format(h["with_market_value"], ","), h["with_insider_trades"], desk["price_day"]))
        r.log("reads: %s" % "; ".join("%s %s" % (k, v) for k, v in h["reads"].items()))
        r.log("flags: %s" % "; ".join("%s %s" % (k, v) for k, v in h["flags"].items()))
        r.log("twelve months: buybacks %s; dividends %s; stock pay %s; stock sold %s; the middle company's count %s" % (
            usd(h["buybacks_ttm_usd"]), usd(h["div_ttm_usd"]), usd(h["sbc_ttm_usd"]), usd(h["issuance_ttm_usd"]), pc(h["median_sh_yoy_pct"], 2)))
        for key, found in desk["boards"].items():
            r.log("%-28s (%2d rows): %s" % (key, len(found), "; ".join("%s%s" % (x["ticker"], "" if x["market_cap"] is None else " " + usd(x["market_cap"])) for x in found[:9])))
        check(all(desk["boards"].values()), "every board has rows")
        check(len(rows) == desk["table"]["rows"] == out["rows"] and len(rows) >= 2800, "the table carries every row the desk says (%s)" % format(len(rows), ","))
        for t in ("AAPL", "MSFT", "NVDA", "JPM", "GME"):
            x = rows.get(t) or {}
            r.log("   %-5s %-16s count %s | buyback %s (%s) | pay %s | div %s | cap %s (%s x %s sh)" % (
                t, x.get("read"), pc(x.get("sh_yoy_pct"), 2), usd(x.get("buyback_ttm_usd")), pc(x.get("buyback_yield_pct"), 2), usd(x.get("sbc_ttm_usd")), usd(x.get("div_ttm_usd")),
                usd(x.get("market_cap")), x.get("price"), format(x.get("shares_outstanding") or 0, ",")))
        aapl = rows.get("AAPL") or {}
        check(aapl.get("market_cap") and 1e12 < aapl["market_cap"] < 1e13 and 60e9 <= (aapl.get("buyback_ttm_usd") or 0) <= 130e9, "Apple reads as its 10-K does and its market value is the close times its shares")
        text = json.dumps(desk) + json.dumps(table)
        check('"cik"' not in text and "CIK0" not in text and '"accn"' not in text, "no filer number or filing number is copied")

        r.section("E. as a page reads them, from the site")
        for path in ("data/share-flows-desk.json", "data/share-flows-desk/table.json"):
            try:
                req = urllib.request.Request("https://justhodl.ai/%s?t=%d" % (path, time.time() * 1000), headers={"User-Agent": UA, "Accept-Encoding": "gzip"})
                with urllib.request.urlopen(req, timeout=40) as resp:
                    raw = resp.read()
                    check(resp.status == 200 and len(raw) > 1000, "https://justhodl.ai/%s answers %s (%s B on the wire, %s)" % (path, resp.status, format(len(raw), ","), resp.headers.get("Content-Encoding") or "not packed"))
            except Exception as e:  # noqa: BLE001
                check(False, "https://justhodl.ai/%s: %s" % (path, str(e)[:120]))
        r.kv(seconds=round(took), companies=h["companies"], rows=len(rows), hand_runs=1, schedules_declared=len(add), problems=len(fails))
        if not fails:
            r.ok("first light: the Share Flows desk and its table are published")


if __name__ == "__main__":
    main()
