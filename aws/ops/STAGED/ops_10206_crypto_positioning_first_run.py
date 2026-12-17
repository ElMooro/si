#!/usr/bin/env python3
"""ops 10206 - first run of justhodl-crypto-positioning 1.0.0 (Khalid, 2026-12-17: "give me best crypto plan to improve crypto
data in my system exponentially"). New free engine: Binance public futures archive (open interest, long/short, taker flow,
premium, funding, daily since 2020-09), Korea premium (Upbit, since 2017) and Coinbase premium history, point-in-time crowding.

Waits for the deploy, sets no retries, checks the schedule and adds it to the bucket's schedule manifest (backup first),
runs the engine one coin at a time until each coin's archive is banked, then checks the documents. Prints the latest read.
No keys or presigned links are printed.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_10206_crypto_positioning_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-crypto-positioning", "justhodl-crypto-positioning-daily"
PUSHED = datetime(2026, 12, 17, 21, 15, 0, tzinfo=timezone.utc)
COINS = ["BTC", "ETH", "SOL", "XRP", "DOGE"]
FIRST = {"BTC": "2020-09-05", "ETH": "2021-12-05"}
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()


def table(r, head, rows):
    r.lines.append("")
    r.lines.append("| " + " | ".join(head) + " |")
    r.lines.append("|" + "---|" * len(head))
    for row in rows:
        r.lines.append("| " + " | ".join("" if v is None else str(v) for v in row) + " |")
    r.lines.append("")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=940, retries={"max_attempts": 0}))
        s3 = boto3.client("s3", region_name="us-east-1")

        def doc(key):
            try:
                return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
            except Exception:  # noqa: BLE001
                return None

        r.section("1. deploy")
        ready = False
        while time.time() - T0 < 50 * 60:
            try:
                cfg = lam.get_function(FunctionName=FN)["Configuration"]
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                if at > PUSHED and "since 2020" in (cfg.get("Description") or "") and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("deployed %s, %s MB, %s s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
                    ready = True
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not check(ready, "the engine is deployed"):
            sys.exit(1)
        try:
            lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
            r.ok("async runs are not retried")
        except Exception as e:  # noqa: BLE001
            r.warn("retry setting not changed: %s" % str(e)[:120])
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
            check(sch.get("State") == "ENABLED", "schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("schedule not read: %s" % str(e)[:100])
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
            m = json.loads(raw)
            if SCHED in {x.get("name") for x in m.get("schedules") or []}:
                r.ok("bucket schedule manifest already lists %s" % SCHED)
            else:
                s3.put_object(Bucket=PRIV, Key="backups/crypto-positioning-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup backups/crypto-positioning-%s/ in the private bucket)" % (SCHED, stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. runs, one coin at a time")
        for coin in COINS:
            for attempt in range(4):
                if time.time() - T0 > 150 * 60:
                    break
                t = time.time()
                try:
                    out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"symbols": [coin]}).encode())
                    body = json.loads(json.loads(out["Payload"].read()).get("body") or "{}")
                    err = out.get("FunctionError")
                except Exception as e:  # noqa: BLE001
                    body, err = {}, str(e)[:200]
                r.log("%s run %d (%.0f s): %s %s" % (coin, attempt + 1, time.time() - t, err or "", "; ".join(body.get("log") or [])[:900]))
                if err:
                    continue
                lines = [x for x in body.get("log") or [] if x.startswith(coin + " metrics +")]
                # "BTC metrics +N days (M listed)": done when everything listed was banked
                done = False
                for x in lines:
                    try:
                        got = int(x.split("+")[1].split()[0]); listed = int(x.split("(")[1].split()[0])
                        done = got >= listed - 2
                    except Exception:  # noqa: BLE001
                        pass
                if done:
                    break

        r.section("3. documents")
        d = doc("data/crypto-positioning.json") or {}
        check(d.get("version") == "1.0.0", "document version %s" % d.get("version"))
        r.log("interpretation: %s" % d.get("interpretation"))
        r.log("fx source: %s" % d.get("fx_source"))
        coins = d.get("coins") or []
        check([c.get("coin") for c in coins][:1] == ["BTC"], "BTC first: %s" % [c.get("coin") for c in coins])
        fresh = (datetime.now(timezone.utc).date() - timedelta(days=4)).isoformat()
        rows = []
        for c in coins:
            L = c.get("latest") or {}
            coin = c.get("coin")
            if not check(not c.get("_err"), "%s built (%s)" % (coin, c.get("_err") or c.get("first_date"))):
                continue
            if coin in FIRST:
                check((c.get("first_date") or "9") <= FIRST[coin], "%s metrics from %s (want by %s)" % (coin, c.get("first_date"), FIRST[coin]))
            check((L.get("date") or "") >= fresh, "%s latest day %s" % (coin, L.get("date")))
            check(L.get("crowding") is not None and 0 <= L["crowding"] <= 100, "%s crowding %s %s" % (coin, L.get("crowding"), L.get("crowding_label")))
            rows.append([coin, L.get("date"), "%.2fB" % (L["oi_usd"] / 1e9) if L.get("oi_usd") else None, L.get("oi_chg_30d_pct"),
                         "%s (%s pct)" % (L.get("oi_to_mcap_pct"), L.get("oi_to_mcap_pctile")), L.get("top_ls_pos"), L.get("taker_ratio_7d"),
                         L.get("perp_premium_7d_pct"), "%s through %s" % (L.get("funding_7d_ann_pct"), L.get("funding_through")),
                         "%s %s" % (L.get("crowding"), L.get("crowding_label")), L.get("quadrant_7d"), L.get("oi_yoy_pct")])
            kp, cp = c.get("korea_premium") or {}, c.get("coinbase_premium") or {}
            if kp:
                check(kp.get("pct") is not None and -15 < kp["pct"] < 60, "%s Korea premium %s%% (%s, from %s)" % (coin, kp.get("pct"), kp.get("date"), kp.get("first_date")))
            if cp:
                check(cp.get("pct") is not None and -5 < cp["pct"] < 5, "%s Coinbase premium %s%% (%s, from %s)" % (coin, cp.get("pct"), cp.get("date"), cp.get("first_date")))
            r.log("%s forward 30d by crowding: %s" % (coin, json.dumps(c.get("forward_30d_by_crowding"))[:600]))
            h = doc(c.get("history_file") or "") or {}
            hh = h.get("history") or {}
            r.log("%s history keys %s, days %s" % (coin, sorted(hh)[:12], len(hh.get("dates") or [])))
        table(r, ["coin", "day", "OI", "OI 30d %", "OI/value % (pct)", "top L/S", "taker 7d", "premium 7d %", "funding % a year",
                  "crowding", "quadrant 7d", "OI YoY %"], rows)
        r.log("engine log: %s" % "; ".join(d.get("log") or [])[:1500])

        r.section("4. served")
        try:
            req = urllib.request.Request("https://justhodl.ai/data/crypto-positioning.json", headers={"User-Agent": UA})
            j = json.loads(urllib.request.urlopen(req, timeout=30).read())
            check(j.get("version") == "1.0.0", "justhodl.ai serves %s (%s)" % (j.get("version"), j.get("generated_at")))
        except Exception as e:  # noqa: BLE001
            r.warn("site read: %s" % str(e)[:120])
        r.kv(failures=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
