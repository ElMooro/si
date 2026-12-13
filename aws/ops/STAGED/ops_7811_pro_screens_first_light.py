#!/usr/bin/env python3
"""ops 7811 - APPLY ONCE: the three pro-platform screens are deployed, run once by hand and their documents checked.

Khalid, 2026-12-13: "Do deep research and add any popular features that are missing from my system from bloomberg or
other high end charting and financial platform"

  justhodl-asset-returns   data/asset-returns.json + history, data/fx-matrix.json + history (first run fills the
                           private bank asset-returns-bank/ from 1990)
  justhodl-index-movers    data/index-movers.json + history
  justhodl-corp-calendar   data/corp-calendar.json

For each: the deployed code is the repository's, the daily schedule is on, a run by hand, the document read back and
public, the bank private. Long runs are started as events and followed through their state file. No key is logged.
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
NAME = "ops_7811_pro_screens_first_light"
BUCKET = "justhodl-dashboard-live"
ENGINES = [
    ("justhodl-asset-returns", ("lambda_function.py", "ar_core.py", "ar_universe.py"), "justhodl-asset-returns-daily", "data/asset-returns/_state.json", 840),
    ("justhodl-index-movers", ("lambda_function.py", "im_core.py"), "justhodl-index-movers-daily", "data/index-movers/_state.json", 300),
    ("justhodl-corp-calendar", ("lambda_function.py", "cc_core.py"), "justhodl-corp-calendar-daily", "data/corp-calendar/_state.json", 300),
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

        r.heading("ops 7811 - cross-asset returns, currency matrix, index movers, corporate events: first light")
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
            r.log("state: %s" % json.dumps({k: v for k, v in st.items() if k not in ("notes", "bases", "dow_members")})[:1500])

            if fn == "justhodl-asset-returns":
                notes = st.get("notes") or {}
                r.log("bank notes: %s" % json.dumps(notes)[:2500])
                r.log("bases: %s" % json.dumps(st.get("bases"))[:2500])
                check(not st.get("missing"), "every symbol served (missing: %s)" % st.get("missing"))
                keys = s3.list_objects_v2(Bucket=BUCKET, Prefix="asset-returns-bank/", MaxKeys=3).get("Contents") or []
                if check(bool(keys), "the bank has files"):
                    check(stranger(keys[0]["Key"]) in (403, 404), "the bank is private")
                doc, n = read("data/asset-returns.json")
                check(stranger("data/asset-returns.json") == 200, "data/asset-returns.json public (%d bytes)" % n)
                check(stranger("data/asset-returns/history.json") == 200, "asset history public")
                a = doc.get("assets") or []
                check(a and a[0]["sym"] == "SPY", "S&P 500 first; %d assets, closes to %s" % (len(a), doc.get("as_of")))
                for x in a:
                    r.log("  %-9s %-34s %-12s from %s last %s %s | 1d %s 1m %s ytd %s 1y %s 10y %s | high %s vs200 %s vol %s%s" % (
                        x["sym"], x["name"][:34], x.get("basis"), x.get("from"), x.get("date"), x.get("last"), x["ret"].get("1d"), x["ret"].get("1m"),
                        x["ret"].get("ytd"), x["ret"].get("1y"), x["ret"].get("10y"), x.get("from_high"), x.get("vs200"), x.get("vol"),
                        (" carried to %s with %s" % (x["carried_to"], x["carried_with"])) if x.get("carried_to") else ""))
                q = doc.get("quilt") or {}
                for row in q.get("rows") or []:
                    r.log("  quilt %-6s carried %s: 1996 %s 2008 %s 2022 %s 2025 %s ann %s" % (row["sym"], row.get("carried_to"), row["years"].get("1996"), row["years"].get("2008"),
                          row["years"].get("2022"), row["years"].get("2025"), row.get("ann")))
                check(len((q.get("ranks") or {}).get("1996") or []) >= 6, "1996 ranks %d asset classes (7 have prices back that far)" % len((q.get("ranks") or {}).get("1996") or []))
                fx, n = read("data/fx-matrix.json")
                check(stranger("data/fx-matrix.json") == 200, "data/fx-matrix.json public (%d bytes)" % n)
                check(stranger("data/fx-matrix/history.json") == 200, "fx history public")
                cur = fx.get("currencies") or []
                check(cur and cur[0]["ccy"] == "USD", "the dollar first; %d currencies, rates to %s" % (len(cur), fx.get("as_of")))
                for c in cur:
                    r.log("  %s per usd %s from %s last %s 1m %s 1y %s" % (c["ccy"], c.get("per_usd"), c.get("from"), c.get("date"), (c.get("vs_usd") or {}).get("1m"), (c.get("vs_usd") or {}).get("1y")))
                r.log("strength 1m: %s" % fx.get("rank", {}).get("1m"))
                m = fx.get("matrix") or {}
                r.log("matrix %s; EUR row rates %s" % (m.get("ccys"), (m.get("rates") or [[]])[1][:6] if len(m.get("rates") or []) > 1 else None))
                eurjpy = None
                try:
                    i, j = m["ccys"].index("EUR"), m["ccys"].index("JPY")
                    eurjpy = m["rates"][i][j]
                except Exception:  # noqa: BLE001
                    pass
                check(eurjpy and 100 < eurjpy < 250, "EUR/JPY cross %s" % eurjpy)
                r.log("dollar equal weight now %s" % fx.get("dollar_now"))
            elif fn == "justhodl-index-movers":
                doc, n = read("data/index-movers.json")
                check(stranger("data/index-movers.json") == 200, "data/index-movers.json public (%d bytes)" % n)
                check(stranger("data/index-movers/history.json") == 200, "history public")
                check(not doc.get("errors"), "no index failed: %s" % doc.get("errors"))
                for ix in doc.get("indexes") or []:
                    r.log("%s level %s date %s coverage %s divisor %s notes %s err %s" % (ix["name"], ix.get("level"), ix.get("date"), ix.get("coverage"), ix.get("divisor"), ix.get("notes"), ix.get("error")))
                    for pid, p in (ix.get("periods") or {}).items():
                        r.log("  %s from %s %s: change %s pts (%s%%), members %s, explained %s%%, up %s down %s; top %s; bottom %s; sectors %s" % (
                            pid, p["start"], p["level_start"], p["change_pts"], p["change_pct"], p["members_pts"], p["explained"], p["up"], p["down"],
                            [(x["t"], x["pts"]) for x in p["top"][:5]], [(x["t"], x["pts"]) for x in p["bottom"][:5]], [(s["group"], s["pts"]) for s in p["sectors"][:4]]))
                    e = ((ix.get("periods") or {}).get("1d") or {}).get("explained")
                    check(e is not None and 80 <= e <= 120, "%s: members explain %s%% of the day's move" % (ix["name"], e))
            else:
                doc, n = read("data/corp-calendar.json")
                check(stranger("data/corp-calendar.json") == 200, "data/corp-calendar.json public (%d bytes)" % n)
                check(not doc.get("errors"), "every calendar answered: %s" % doc.get("errors"))
                r.log("counts %s window %s prices %s" % (doc.get("counts"), doc.get("window"), doc.get("prices_as_of")))
                check((doc.get("counts") or {}).get("dividends", 0) > 100, "dividends kept: %s" % (doc.get("counts") or {}).get("dividends"))
                for kind in ("dividends", "earnings", "splits", "ipos"):
                    for d in (doc.get(kind) or [])[:6]:
                        r.log("  %s %s: %d, first %s" % (kind, d["date"], d["n"], [(x.get("t"), x.get("sp"), x.get("amt") or x.get("ratio") or x.get("eps_est") or x.get("range")) for x in d["rows"][:4]]))
                r.log("highlights %s" % json.dumps(doc.get("highlights"))[:1500])
        r.kv(status="RED" if fails else "GREEN")
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
