#!/usr/bin/env python3
"""ops 10204 - first run of justhodl-crypto-etf-flows 2.0.0 (Khalid, 2026-12-17: "give me best crypto plan to improve crypto
data in my system exponentially"). 1.0's Polygon fund-flows source stopped answering, so data/crypto-etf-flows.json read
"no flow data" for every engine that uses it (crypto intel, confluence, KATLIN, signal logger, the chart's institutional panel).

Waits for the deploy, sets no retries on async runs, runs the engine once, then checks the document: both coins from Farside,
bitcoin from 2024-01-11 and ether from 2024-07-23, at least 10 funds each, every trading day in the history file, readers'
fields present. Prints the fund boards. No keys or presigned links are printed.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_10204_crypto_etf_flows_first_run"
BUCKET, FN = "justhodl-dashboard-live", "justhodl-crypto-etf-flows"
PUSHED = datetime(2026, 12, 17, 20, 50, 0, tzinfo=timezone.utc)
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()


def table(r, head, rows):
    r.lines.append("")
    r.lines.append("| " + " | ".join(head) + " |")
    r.lines.append("|" + "---|" * len(head))
    for row in rows:
        r.lines.append("| " + " | ".join("" if v is None else str(v) for v in row) + " |")
    r.lines.append("")


def bn(v):
    return None if v is None else "%.2fB" % (v / 1e9) if abs(v) >= 1e9 else "%.1fM" % (v / 1e6)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=330, retries={"max_attempts": 0}))
        s3 = boto3.client("s3", region_name="us-east-1")
        r.section("1. deploy")
        ready = False
        while time.time() - T0 < 45 * 60:
            cfg = lam.get_function(FunctionName=FN)["Configuration"]
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if at > PUSHED and "FMP names, assets" in (cfg.get("Description") or "") and cfg.get("LastUpdateStatus") in (None, "Successful"):
                r.log("deployed %s, %s MB, %s s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
                ready = True
                break
            time.sleep(30)
        if not check(ready, "2.0.0 is deployed"):
            sys.exit(1)
        try:
            lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
            r.ok("async runs are not retried")
        except Exception as e:  # noqa: BLE001
            r.warn("retry setting not changed: %s" % str(e)[:120])

        r.section("2. run")
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        body = json.loads(res["Payload"].read() or b"{}")
        r.log("answer: %s" % json.dumps(body)[:900])
        check(not res.get("FunctionError"), "the run ended without an error")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/crypto-etf-flows.json")["Body"].read())
        hist = json.loads(s3.get_object(Bucket=BUCKET, Key="data/crypto-etf-flows-history.json")["Body"].read())
        r.kv(version=doc.get("version"), generated=doc.get("generated_at"), history_n=doc.get("history_n"), diag=doc.get("_diag"))
        r.log("interpretation: %s" % doc.get("interpretation"))
        check(doc.get("version") == "2.0.0", "document version 2.0.0")
        for coin, first in (("btc", "2024-01-11"), ("eth", "2024-07-23")):
            leg = doc.get(coin + "_etf") or {}
            check(leg.get("source") == "farside" and not leg.get("stale"), "%s from Farside this run" % coin.upper())
            check(leg.get("first_date") == first, "%s first day %s (want %s)" % (coin.upper(), leg.get("first_date"), first))
            check((leg.get("n_etfs") or 0) >= 10, "%s funds: %s" % (coin.upper(), leg.get("n_etfs")))
            check((leg.get("table_check") or {}).get("days_off") == 0, "%s fund sums match Farside's daily totals: %s" % (coin.upper(), leg.get("table_check")))
            for k in ("flow_today_usd", "cum_5d_usd", "cum_30d_usd", "cum_30d_pctile", "regime", "aum_total_usd", "top_inflow", "top_outflow", "last_date", "event_study"):
                check(k in leg, "%s has %s" % (coin, k))
            r.log("%s: last day %s, day %s, 5d %s, 30d %s (%sth pct, %s), YTD %s, since launch %s, AUM %s, run %s, year-ago 30d %s, event study %s" % (
                coin.upper(), leg.get("last_date"), bn(leg.get("flow_today_usd")), bn(leg.get("cum_5d_usd")), bn(leg.get("cum_30d_usd")),
                leg.get("cum_30d_pctile"), leg.get("regime"), bn(leg.get("cum_ytd_usd")), bn(leg.get("cum_since_launch_usd")),
                bn(leg.get("aum_total_usd")), leg.get("streak"), (leg.get("yoy") or {}).get("cum_30d_year_ago_usd"),
                json.dumps(leg.get("event_study"))[:300]))
            table(r, ["fund", "name", "1d", "1w", "1m", "3m", "YTD", "since launch", "assets", "first"],
                  [[f["etf"], (f.get("name") or "")[:34], bn(f.get("flow_1d_usd")), bn(f.get("flow_1w_usd")), bn(f.get("flow_1m_usd")),
                    bn(f.get("flow_3m_usd")), bn(f.get("flow_ytd_usd")), bn(f.get("since_launch_usd")), bn(f.get("aum_usd")),
                    f.get("first_flow_date")] for f in leg.get("funds") or []])
        ser = hist.get("series") or []
        check(len(ser) >= 700 and ser[0].get("date") == "2024-01-11", "history file: %d days from %s" % (len(ser), ser[0].get("date") if ser else None))
        check(all(k in ser[-1] for k in ("btc_today", "btc_30d", "eth_today", "eth_30d")), "history rows keep the 1.0 fields")
        r.section("3. served")
        try:
            req = urllib.request.Request("https://justhodl.ai/data/crypto-etf-flows.json?t=%d" % time.time(), headers={"User-Agent": UA})
            live = json.loads(urllib.request.urlopen(req, timeout=60).read())
            check(live.get("version") == "2.0.0", "justhodl.ai serves 2.0.0 (%s)" % live.get("generated_at"))
        except Exception as e:  # noqa: BLE001
            r.warn("site copy not read: %s" % str(e)[:120])
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
