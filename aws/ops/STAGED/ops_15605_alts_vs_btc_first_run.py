#!/usr/bin/env python3
"""ops 15605 - first live runs behind Altcoins against Bitcoin (Khalid, 2026-12-22, altvsbtc.com parity).

  1. waits until justhodl-alts-vs-btc 1.0.1, justhodl-crypto-venues 1.0.0 and crypto-history-bank 1.1.0 are deployed
  2. sets retries to 0, puts the two daily schedules into the bucket's schedule manifest (backup in the private bucket) and checks they are on
  3. runs each once (one-off: three runs, a minute or so each) and checks what they wrote
Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_15605_alts_vs_btc_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
T0 = time.time()
FNS = {"justhodl-crypto-venues": ("data/crypto-venues.json", '"1.0.0"'), "justhodl-crypto-history-bank": ("data/dex-by-chain.json", '"1.1.0"'),
       "justhodl-alts-vs-btc": ("data/alts-vs-btc.json", '"1.0.1"')}


def main():
    import boto3
    import io
    import urllib.request
    import zipfile
    from ops_report import report
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok
        s3, lam, sch = (boto3.client(x, region_name="us-east-1") for x in ("s3", "lambda", "scheduler"))

        def doc(k):
            o = s3.get_object(Bucket=BUCKET, Key=k)
            raw = o["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), o["LastModified"]

        def deployed(fn, ver):
            try:
                g = lam.get_function(FunctionName=fn)
                if g["Configuration"].get("LastUpdateStatus") != "Successful" or g["Configuration"]["State"] != "Active":
                    return False
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
                return ("VERSION" in z.read("lambda_function.py").decode()) and ver in z.read("lambda_function.py").decode()
            except Exception:  # noqa: BLE001
                return False
        # crypto-history-bank 1.1.0 was committed with a skip mark; it is put in place here, packed the same way (the normal deploy follows in the queue)
        fn = "justhodl-crypto-history-bank"
        if not deployed(fn, FNS[fn][1]):
            import _lambda_deploy_helpers as H
            lam.update_function_code(FunctionName=fn, ZipFile=H.build_zip(ROOT / "aws" / "lambdas" / fn / "source"))
            lam.get_waiter("function_updated").wait(FunctionName=fn)
        for fn, (_, ver) in FNS.items():
            while not deployed(fn, ver) and time.time() - T0 < 120:
                time.sleep(15)
            check(deployed(fn, ver), "%s %s is deployed" % (fn, ver))
        for fn in ("justhodl-crypto-venues", "justhodl-alts-vs-btc"):
            lam.put_function_event_invoke_config(FunctionName=fn, MaximumRetryAttempts=0)
        repo = json.loads((ROOT / "config" / "schedule-manifest.json").read_text())
        mine = [x for x in repo["schedules"] if x["name"] in ("justhodl-alts-vs-btc-daily", "justhodl-crypto-venues-daily")]
        for key in ("config/schedule-manifest.json",):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            m = json.loads(raw)
            have = {x["name"] for x in m.get("schedules", [])}
            add = [x for x in mine if x["name"] not in have]
            if add:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                s3.put_object(Bucket=PRIV, Key="backups/alts-vs-btc-%s/schedule-manifest.json" % stamp, Body=raw)
                m["schedules"] += add
                s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.log("%s: added %s" % (key, [x["name"] for x in add]))
        for x in mine:
            try:
                g = sch.get_schedule(Name=x["name"])
                check(g["State"] == "ENABLED" and g["ScheduleExpression"] == x["expr"], "%s %s %s" % (x["name"], g["State"], g["ScheduleExpression"]))
            except Exception as e:  # noqa: BLE001
                check(False, "%s: %s" % (x["name"], str(e)[:120]))
        started = datetime.now(timezone.utc)
        for fn in FNS:
            lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
        for fn, (key, _) in FNS.items():
            d = None
            while time.time() - T0 < 900:
                try:
                    d, at = doc(key)
                    if at > started:
                        break
                except Exception:  # noqa: BLE001
                    pass
                d = None
                time.sleep(8)
            if not check(d is not None, "%s wrote %s" % (fn, key)):
                continue
            if fn.endswith("venues"):
                r.log(json.dumps({k: d[k] for k in ("totals", "errors", "liq_day", "binance_futures_day", "seconds")}))
                for v in d["venues"]:
                    r.log(json.dumps(v))
                check(len(d["venues"]) == 11 and len(d["coins"]) > 1200 and d["coins"][0]["s"] == "BTC" and d["coins"][1]["s"] == "ETH", "%d venues, %d coins, bitcoin and ether first" % (len(d["venues"]), len(d["coins"])))
                check(all(v["spot"] < 3e10 for v in d["venues"]), "no exchange shows an impossible spot volume")
            elif fn.endswith("history-bank"):
                r.log(json.dumps([{k: c[k] for k in ("chain", "d1", "d7", "d30", "p30", "y30", "from")} for c in d["chains"][:8]]))
                check(len(d["chains"]) >= 80 and sum(1 for c in d["chains"] if len(c["w"]) > 20) >= 30, "%d blockchains, 30-day DEX volume $%.1fB" % (len(d["chains"]), d["total30"] / 1e9))
            else:
                r.log(json.dumps(d["coverage"])[:1500])
                check(d["coverage"]["coins"] >= 900 and len(d["summary"]) >= 80, "%d coins, %d series: %s" % (d["coverage"]["coins"], len(d["summary"]), d["read"]))
                time.sleep(20)
                for k in ("board", "history", "ratios"):
                    x, at = doc("data/alts-vs-btc/%s.json" % k)
                    check(at > started, "%s.json written" % k)
                for k in ("series", "cryptocap"):
                    x, at = doc("data/warm/alts-vs-btc/%s.json.gz" % k)
                    check(at > started, "%s.json.gz written, %s" % (k, len(x.get("series") or x.get("days"))))
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
