#!/usr/bin/env python3
"""ops 7393 - READ-ONLY: Khalid cancelled the Massive subscription (2026-12-11). Which engines still ask Massive
themselves (not through the stand-in), and what does the account still answer?

  1. Massive asked straight, once per kind of request the direct callers make (prints status and shape, never a key):
     prev bar, a daily range, the grouped day, the stocks snapshot, reference tickers, options contracts, Benzinga
     earnings, ETF Global constituents / fund flows / profiles, market status.
  2. Each direct caller's runs and errors over 7 days, and its last run's log lines that mention a refusal.
  3. The stand-in switch as it stands.
Nothing is written to AWS; nothing is invoked.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7393_massive_direct_callers_probe"
BUCKET = "justhodl-dashboard-live"
UA = "JustHodl-research/1.0 (personal, non-commercial)"
DIRECT = ["justhodl-benzinga-earnings", "justhodl-brief-compiler", "justhodl-capital-flow-radar", "justhodl-chart-vision",
          "justhodl-equity-research", "justhodl-estimate-revisions", "justhodl-etf-constituents", "justhodl-etf-fund-flows",
          "justhodl-etf-global-desk", "justhodl-fleet-monitor", "justhodl-flow-lookthrough", "justhodl-journal-grader",
          "justhodl-liquidity-inflection", "justhodl-options-flow-scanner", "justhodl-polygon-bank", "justhodl-polygon-daily-snapshot",
          "justhodl-polygon-full", "justhodl-polygon-today", "justhodl-provider-catalog", "justhodl-self-improvement",
          "justhodl-signal-logger", "justhodl-tv-bars", "justhodl-polygon-eod", "justhodl-symdir", "justhodl-daily-report-v3",
          "justhodl-risk-regime"]


def main():
    import boto3
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("Massive cancelled: what it still answers, and who still asks it directly")
        keys = {}
        for p in ("/justhodl/massive-api-key", "/justhodl/polygon/api-key"):
            try:
                keys[p] = ssm.get_parameter(Name=p, WithDecryption=True)["Parameter"]["Value"].strip()
                r.log("%s: stored (%d characters)" % (p, len(keys[p])))
            except Exception as e:                   # noqa: BLE001
                r.log("%s: %s" % (p, type(e).__name__))
        if len(set(keys.values())) > 1:
            r.log("the two parameters hold different keys; both are asked below")

        r.section("1. Massive asked straight")
        today = datetime.now(timezone.utc).date()
        day = today - timedelta(days=1)
        while day.weekday() >= 5:
            day -= timedelta(days=1)
        asks = [
            ("prev bar", "/v2/aggs/ticker/SPY/prev", {"adjusted": "true"}),
            ("daily range", "/v2/aggs/ticker/SPY/range/1/day/%s/%s" % (day - timedelta(days=10), day), {"adjusted": "true"}),
            ("grouped day", "/v2/aggs/grouped/locale/us/market/stocks/%s" % day, {"adjusted": "true"}),
            ("stocks snapshot", "/v2/snapshot/locale/us/markets/stocks/tickers/SPY", {}),
            ("reference tickers", "/v3/reference/tickers", {"limit": "1"}),
            ("options contracts", "/v3/reference/options/contracts", {"underlying_ticker": "SPY", "limit": "1"}),
            ("benzinga earnings", "/benzinga/v1/earnings", {"limit": "1"}),
            ("etf constituents", "/etf-global/v1/constituents", {"composite_ticker": "SPY", "limit": "1"}),
            ("etf fund flows", "/etf-global/v1/fund-flows", {"composite_ticker": "SPY", "limit": "1"}),
            ("etf profiles", "/etf-global/v1/profiles", {"composite_ticker": "SPY", "limit": "1"}),
            ("market status", "/v1/marketstatus/now", {}),
        ]
        answers = {}
        for n_key, key in enumerate(dict.fromkeys(keys.values())):
            r.log("key %d of %d" % (n_key + 1, len(set(keys.values()))))
            for what, path, q in (asks if n_key == 0 else asks[:1]):
                url = "https://api.polygon.io%s?%s" % (path, urllib.parse.urlencode(dict(q, apiKey=key)))
                try:
                    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=25) as resp:
                        body = json.loads(resp.read())
                        code = resp.status
                except urllib.error.HTTPError as e:
                    code = e.code
                    try:
                        body = json.loads(e.read())
                    except Exception:                 # noqa: BLE001
                        body = {}
                except Exception as e:                # noqa: BLE001
                    code, body = type(e).__name__, {}
                res = body.get("results")
                n = len(res) if isinstance(res, list) else (1 if res else 0)
                answers[what] = code
                r.log("%-18s HTTP %s  status=%s  results=%s  %s" % (what, code, body.get("status"), n,
                                                                    str(body.get("message") or body.get("error") or "")[:120]))
                time.sleep(13)                        # the free plan's 5 a minute, if that is what is left
        r.kv(**{k.replace(" ", "_"): v for k, v in answers.items()})

        r.section("2. The direct callers: runs and errors over 7 days")
        end = datetime.now(timezone.utc)
        start = end - timedelta(days=7)
        for fn in DIRECT:
            def total(metric):
                pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                               StartTime=start, EndTime=end, Period=86400, Statistics=["Sum"])["Datapoints"]
                return int(sum(p["Sum"] for p in pts))
            try:
                inv, err = total("Invocations"), total("Errors")
            except Exception as e:                    # noqa: BLE001
                r.log("%-34s %s" % (fn, type(e).__name__))
                continue
            refusals = 0
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=int((end - timedelta(days=2)).timestamp() * 1000),
                                            filterPattern='?"403" ?"NOT_AUTHORIZED" ?"not entitled" ?"401"', limit=50).get("events") or []
                refusals = len(ev)
            except Exception:                         # noqa: BLE001
                refusals = -1
            r.log("%-34s %4d runs  %3d errors  log lines naming a refusal in 2 days: %s" % (fn, inv, err, refusals))

        r.section("3. The stand-in switch")
        try:
            sw = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/polygon-full/_switch.json")["Body"].read())
            r.log(json.dumps({k: sw.get(k) for k in ("massive", "except", "only", "modes", "set_at", "set_by")})[:1500])
        except Exception as e:                        # noqa: BLE001
            r.log("switch: %s" % type(e).__name__)
    sys.exit(0)


if __name__ == "__main__":
    main()
