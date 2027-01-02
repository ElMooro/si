#!/usr/bin/env python3
"""ops 7960 - APPLY ONCE: market scatter and drawdowns engines are deployed, run once by hand and their documents checked.

Khalid, 2026-12-14: "Keep adding popular features that would enhance my system and also add visuals that would make it
easier to digest the vast data"

  justhodl-market-scatter  (new) data/market-scatter.json + history + _state
  justhodl-asset-returns   1.1.0 adds data/asset-risk.json + data/asset-risk/history.json (gzipped)

For each: the deployed code is the repository's, the daily schedule is on, a run by hand, the documents read back and
public, units looked at on a few large companies. No key is logged.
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
NAME = "ops_7960_scatter_drawdowns_first_light"
BUCKET = "justhodl-dashboard-live"
ENGINES = [
    ("justhodl-market-scatter", ("lambda_function.py", "ms_core.py"), "justhodl-market-scatter-daily", "data/market-scatter/_state.json", 300),
    ("justhodl-asset-returns", ("lambda_function.py", "ar_core.py", "ar_universe.py", "ar_risk.py"), "justhodl-asset-returns-daily", "data/asset-returns/_state.json", 840),
]
LOOK = ("AAPL", "MSFT", "NVDA", "JPM", "XOM", "KO")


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

        r.heading("ops 7960 - market scatter and drawdowns: first light")
        for fn, files, schedule, state_key, wait in ENGINES:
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
            r.log("state: %s" % json.dumps({k: v for k, v in st.items() if k not in ("notes", "bases", "dow_members")})[:2500])

            if fn == "justhodl-market-scatter":
                doc, n = read("data/market-scatter.json")
                check(stranger("data/market-scatter.json") == 200, "data/market-scatter.json public (%d bytes)" % n)
                check(stranger("data/market-scatter/history.json") == 200, "history public")
                u = doc.get("universe") or {}
                r.log("as_of %s universe %s" % (doc.get("as_of"), u))
                check(u.get("n", 0) > 1500, "%s companies of $500M or more" % u.get("n"))
                check(450 <= u.get("sp500", 0) <= 505, "%s S&P 500 members" % u.get("sp500"))
                cols, rows = doc["cols"], doc["rows"]
                ix = {c: i for i, c in enumerate(cols)}
                r.log("first rows: %s" % [(x[0], x[4], x[5]) for x in rows[:12]])
                check(rows and rows[0][5] == 1, "industry leaders come first (%s)" % rows[0][:6])
                cov = {f["id"]: f["n"] for f in doc["fields"]}
                r.log("coverage: %s" % cov)
                thin = [k for k, v in cov.items() if v < u.get("n", 1) * 0.3]
                check(not thin, "every measure covers at least 30%% of companies (thin: %s)" % thin)
                for t in LOOK:
                    row = next((x for x in rows if x[0] == t), None)
                    r.log("  %s: %s" % (t, {c: row[i] for c, i in ix.items()} if row else None))
                aapl = next((x for x in rows if x[0] == "AAPL"), None)
                if aapl:
                    gm, br = aapl[ix["gross_margin"]], aapl[ix["beat_rate"]]
                    check(gm is None or 20 < gm < 80, "AAPL gross margin in percent: %s" % gm)
                    check(br is None or 0 <= br <= 100, "AAPL beat rate in percent: %s" % br)
                    check(aapl[ix["mcap"]] and aapl[ix["mcap"]] > 500, "AAPL market value in $B: %s" % aapl[ix["mcap"]])
                r.log("S&P 500 point: %s" % doc["spx"]["values"])
                check(doc["spx"]["values"].get("pe") and 10 < doc["spx"]["values"]["pe"] < 60, "S&P 500 median P/E %s" % doc["spx"]["values"].get("pe"))
                sm = doc.get("sector_medians") or {}
                check(len(sm) >= 9, "%d sector medians: %s" % (len(sm), {k: v["n"] for k, v in sm.items()}))
            else:
                doc, n = read("data/asset-risk.json")
                check(stranger("data/asset-risk.json") == 200, "data/asset-risk.json public (%d bytes)" % n)
                check(stranger("data/asset-risk/history.json") == 200, "risk history public")
                hist, hn = read("data/asset-risk/history.json")
                r.log("history %d bytes stored, %d weeks %s..%s, %d lines" % (hn, len(hist["weeks"]), hist["weeks"][0], hist["weeks"][-1], len(hist["series"])))
                check(hist["weeks"][0] <= "1996-01-08", "weekly line starts in 1996 (%s)" % hist["weeks"][0])
                a = doc.get("assets") or []
                check(a and a[0]["sym"] == "SPY", "S&P 500 first; %d assets, closes to %s" % (len(a), doc.get("as_of")))
                for x in a:
                    d, k = x["dd"], x["risk"]
                    r.log("  %-8s %-30s from %s now %s high %s worst %s %s..%s back %s | 10y %s | 1y %s" % (x["sym"], x["name"][:30], x.get("from"), d["now"], d["high_day"], d["worst"],
                          d["worst_high"], d["worst_low"], d["worst_recovered"], k.get("10y"), k.get("1y")))
                sx = doc.get("spx") or {}
                dec = sx.get("declines") or []
                for e in dec:
                    r.log("  decline %s -> %s %s%% down %s d, back %s (%s d)" % (e["high"], e["low"], e["depth"], e["down_days"], e["recovered"], e["up_days"]))
                bears = [e for e in dec if e["depth"] <= -20]
                check(len(dec) >= 10, "%d S&P 500 declines of 10%% or more since 1996" % len(dec))
                check(any("2008" <= e["low"] <= "2009-03-31" and e["depth"] < -45 for e in dec), "2007-09 bear market found (%s)" % [(e["low"], e["depth"]) for e in bears])
                check(any("2020-03" <= e["low"] <= "2020-04" for e in dec), "2020 crash found")
                mv = sx.get("moves") or {}
                r.log("moves: since %s n %s last %s on %s rank %s sigmas %s up share %s big up %s big down %s" % (mv.get("since"), mv.get("n"), mv.get("last"), mv.get("last_day"),
                      mv.get("last_rank"), mv.get("last_sigmas"), mv.get("up_share"), mv.get("biggest_up"), mv.get("biggest_down")))
                r.log("years: %s" % mv.get("years"))
                check(mv.get("n", 0) > 7000, "%s daily moves since 1996" % mv.get("n"))
        r.kv(status="RED" if fails else "GREEN")
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
