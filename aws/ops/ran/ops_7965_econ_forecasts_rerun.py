#!/usr/bin/env python3
"""ops 7965 - APPLY ONCE: economic forecasts 1.0.1 rerun (the IMF read one at a time, with a kept copy and the warehouse copy
behind it), and both daily schedules looked at again (7963 looked a few seconds before the deploy made them).

Khalid, 2026-12-15: "Go add all Bloomberg features and all the important and cool features from the top charting sites
and financial systems used by large institutions and hedge funds to my system"

  justhodl-commodity-monitor (new) data/commodity-monitor.json + history + _state (first run fills the price bank)
  justhodl-econ-forecasts    (new) data/econ-forecasts.json + history + _state

For each: the deployed code is the repository's, the daily schedule is on, a run by hand, the documents read back and
public, a few figures looked at. No key is logged.
"""
from pathlib import Path
import gzip
import io
import json
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7965_econ_forecasts_rerun"
RUN = {"justhodl-econ-forecasts"}
BUCKET = "justhodl-dashboard-live"
ENGINES = [
    ("justhodl-commodity-monitor", ("lambda_function.py", "cm_core.py"), "justhodl-commodity-monitor-daily", "data/commodity-monitor/_state.json", 660),
    ("justhodl-econ-forecasts", ("lambda_function.py", "ef_core.py"), "justhodl-econ-forecasts-daily", "data/econ-forecasts/_state.json", 660),
]


def stranger(key):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    fails = []

    def read(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), len(raw)

    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7965 - economic forecasts rerun, schedules")
        for fn, files, schedule, state_key, wait in ENGINES:
            if fn not in RUN:
                r.section("%s: schedule" % fn)
                try:
                    sch = sched.get_schedule(Name=schedule)
                    check(sch.get("State") == "ENABLED", "schedule %s: %s %s" % (schedule, sch.get("ScheduleExpression"), sch.get("State")))
                except Exception as e:  # noqa: BLE001
                    check(False, "schedule %s not found: %s" % (schedule, str(e)[:200]))
                continue
            r.section("%s: deployed" % fn)
            differ, cfg = list(files), {}
            for _ in range(40):
                try:
                    info = lam.get_function(FunctionName=fn)
                    with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                        z = zipfile.ZipFile(io.BytesIO(resp.read()))
                    held = set(z.namelist())
                    differ = [n for n in files if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / fn / "source" / n).read_bytes())]
                    cfg = info["Configuration"]
                    if not differ and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                        r.log("code of %s; %s MB, %s s" % (str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
                        break
                except lam.exceptions.ResourceNotFoundException:
                    pass
                time.sleep(30)
            if not check(not differ, "deployed code is the repository's" if not differ else "deployed code differs: %s" % differ):
                continue
            try:
                sch = sched.get_schedule(Name=schedule)
                check(sch.get("State") == "ENABLED", "schedule %s: %s %s" % (schedule, sch.get("ScheduleExpression"), sch.get("State")))
            except Exception as e:  # noqa: BLE001
                check(False, "schedule %s not found: %s" % (schedule, str(e)[:200]))

            r.section("%s: run by hand" % fn)
            before = None
            try:
                before = read(state_key)[0].get("at")
            except Exception:  # noqa: BLE001
                pass
            t0 = time.time()
            lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
            st = None
            while time.time() - t0 < wait:
                time.sleep(15)
                try:
                    s = read(state_key)[0]
                except Exception:  # noqa: BLE001
                    continue
                if s.get("at") and s.get("at") != before:
                    st = s
                    break
            if not check(st is not None, "run finished in %.0f s" % (time.time() - t0) if st else "no new state file after %d s" % wait):
                continue
            r.log("state: %s" % json.dumps({k: v for k, v in st.items() if k != "x"})[:2500])

            if fn == "justhodl-commodity-monitor":
                doc, n = read("data/commodity-monitor.json")
                check(stranger("data/commodity-monitor.json") == 200, "data/commodity-monitor.json public (%d bytes)" % n)
                check(stranger("data/commodity-monitor/history.json") == 200, "history public")
                rows = doc.get("rows") or []
                r.log("as_of %s, cot %s, %d rows" % (doc.get("as_of"), doc.get("cot_report"), len(rows)))
                check(len(rows) >= 26, "%d markets on the board" % len(rows))
                check(rows and rows[0]["sym"] == "ESUSD", "S&P 500 future first (%s)" % (rows[0]["sym"] if rows else None))
                for x in rows:
                    r.log("  %-7s %-26s %-9s last %-10s from %s 1d %s ytd %s 1y %s range %s high %s (%s) yc %s/%s cot %s corr %s/%s %s" % (
                        x["sym"], x["name"][:26], x["group"], x["last"], x["from"], x["ret"].get("1d"), x["ret"].get("ytd"), x["ret"].get("1y"), x["range52"],
                        x["from_high"], x["high_date"], x["yc"], x["yc_pct"], (x.get("cot") or {}).get("net_pct"), x.get("corr_stocks"), x.get("corr_dollar"), x.get("note")))
                gold = next((x for x in rows if x["sym"] == "GCUSD"), None)
                check(gold and 1000 < gold["last"] < 10000, "gold in dollars an ounce: %s" % (gold or {}).get("last"))
                oil = next((x for x in rows if x["sym"] == "CLUSD"), None)
                check(oil and 10 < oil["last"] < 200, "WTI in dollars a barrel: %s" % (oil or {}).get("last"))
                old = [x["sym"] for x in rows if x["from"] <= "1996-01-31"]
                check(len(old) >= 15, "%d markets reach back to 1996" % len(old))
                check(sum(1 for x in rows if x.get("cot")) >= 20, "%d markets carry positioning" % sum(1 for x in rows if x.get("cot")))
                hist, hn = read("data/commodity-monitor/history.json")
                r.log("history %d bytes stored, %d weekly lines" % (hn, len(hist.get("weekly") or {})))
                r.log("gold years: %s" % doc.get("years", {}).get("GCUSD"))
                r.log("gold seasonality: %s" % doc.get("seasonality", {}).get("GCUSD"))
            else:
                doc, n = read("data/econ-forecasts.json")
                check(stranger("data/econ-forecasts.json") == 200, "data/econ-forecasts.json public (%d bytes)" % n)
                check(stranger("data/econ-forecasts/history.json") == 200, "history public")
                im = doc.get("imf") or {}
                rows = im.get("rows") or []
                r.log("notes: %s" % doc.get("notes"))
                r.log("IMF source: %s" % json.dumps(im.get("source")))
                check((im.get("source") or {}).get("kind") == "imf", "IMF outlook read from the IMF (or its kept copy)")
                r.log("first rows: %s" % [(x["id"], x["name"], x["kind"], x["shown"], x["ppp_bn"]) for x in rows[:20]])
                check(rows and rows[0]["id"] == "USA", "United States first")
                check(sum(1 for x in rows if x["kind"] == "country") >= 180, "%d economies" % sum(1 for x in rows if x["kind"] == "country"))
                us = rows[0]["v"] if rows else {}
                r.log("US: %s" % us)
                g = (us.get("NGDP_RPCH") or {}).get("now")
                check(g is not None and -5 < g < 8, "US growth this year %s" % g)
                for s in (doc.get("fed") or {}).get("series") or []:
                    r.log("Fed %s: median %s | range %s..%s | %d paths, last %s | longer run %s" % (s["key"], s.get("median"), (s.get("rl") or [])[-4:], (s.get("rh") or [])[-4:],
                          len(s.get("paths") or []), (s.get("paths") or [[None]])[-1], (s.get("longer_run") or [])[-1:]))
                ff = next((s for s in (doc.get("fed") or {}).get("series") or [] if s["key"] == "ff"), {})
                check(len(ff.get("paths") or []) >= 30, "%d funds-rate projections since 2015" % len(ff.get("paths") or []))
                r.log("actual: %s" % (doc.get("fed") or {}).get("actual"))
                sp = doc.get("spf") or {}
                r.log("survey: %s" % {k: (v[-3:] if isinstance(v, list) else v) for k, v in sp.items()})
                check(len(sp.get("unemployment") or []) >= 30, "%d years of unemployment forecasts against outcomes" % len(sp.get("unemployment") or []))
                check(len(sp.get("cpi10") or []) >= 100, "%d quarters of 10-year inflation expectations" % len(sp.get("cpi10") or []))
                check(len(sp.get("recession_next_q") or []) >= 100, "%d quarters of recession odds" % len(sp.get("recession_next_q") or []))
        r.kv(status="RED" if fails else "GREEN")
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
