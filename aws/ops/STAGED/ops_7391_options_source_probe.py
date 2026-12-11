#!/usr/bin/env python3
"""ops 7391 - READ-ONLY: which options source can feed the options desk now that the fleet is off Massive (item 4 of
the 2026-12-11 engine audit).

Asks, once each, and prints only status codes and the shape of the answer (never a key):
  1. Alpha Vantage HISTORICAL_OPTIONS and REALTIME_OPTIONS for SPY with the key already held (2 of its 25 a day)
  2. Cboe's delayed chain for SPY as an honest client (no Origin / Referer: we do not pose as a browser)
  3. Massive's own option snapshot and contracts list for SPY, straight (not through the stand-in), to see whether
     the account still answers options at all
And reads, without invoking anything: the option engines' invocations and errors over 7 days (CloudWatch), the
stand-in switch, and the options bank's manifest (expected empty: the bank was never put in service).
Nothing is written to AWS.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7391_options_source_probe"
BUCKET = "justhodl-dashboard-live"
UA = "JustHodl-research/1.0 (personal, non-commercial)"
ENGINES = ["justhodl-equity-research", "justhodl-implied-prob", "justhodl-opex-calendar", "justhodl-options-analytics",
           "justhodl-options-gamma", "justhodl-polygon-options-flow", "justhodl-risk-regime", "justhodl-tail-risk",
           "justhodl-vol-regime", "justhodl-vol-surface", "justhodl-options-flow", "justhodl-options-flow-scanner",
           "justhodl-dealer-gex", "justhodl-options-confluence", "justhodl-vol-radar", "justhodl-cboe-options-chain",
           "justhodl-precatalyst-vol-expansion", "justhodl-vol-target-unwind", "justhodl-fifx-vol-migration"]


def get(url, headers=None, timeout=40):
    req = urllib.request.Request(url, headers={"User-Agent": UA, **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:2000]
    except Exception as e:  # noqa: BLE001
        return None, repr(e).encode()[:300]


def shape(b):
    try:
        j = json.loads(b)
    except Exception:  # noqa: BLE001
        return "not json: %r" % b[:200]
    if isinstance(j, dict):
        out = {k: (type(v).__name__, len(v) if hasattr(v, "__len__") else v) for k, v in list(j.items())[:12]}
        return json.dumps(out, default=str)[:600]
    return type(j).__name__


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")

    def key(name):
        try:
            return ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"].strip()
        except Exception as e:  # noqa: BLE001
            return None

    with report(NAME) as r:
        r.heading("ops 7391 - options source probe (read-only)")

        r.section("1. Alpha Vantage with the key already held")
        av = key("/justhodl/alphavantage/api-key")
        r.log("key held: %s" % bool(av))
        if av:
            for fn in ("HISTORICAL_OPTIONS", "REALTIME_OPTIONS"):
                st, b = get("https://www.alphavantage.co/query?" + urllib.parse.urlencode({"function": fn, "symbol": "SPY", "apikey": av}), timeout=90)
                r.log("%s -> HTTP %s, %d bytes" % (fn, st, len(b)))
                try:
                    j = json.loads(b)
                    data = j.get("data") if isinstance(j, dict) else None
                    if isinstance(data, list) and data:
                        r.log("  contracts=%d fields=%s" % (len(data), sorted(data[0].keys())))
                        r.log("  first row=%s" % json.dumps(data[0])[:500])
                        dates = sorted({d.get("date") for d in data if d.get("date")})
                        exps = sorted({d.get("expiration") for d in data if d.get("expiration")})
                        r.log("  dates=%s expirations=%d (%s .. %s) iv_present=%d oi_present=%d" % (
                            dates[-3:], len(exps), exps[:1], exps[-1:],
                            sum(1 for d in data if str(d.get("implied_volatility") or "0") not in ("0", "0.0", "0.00000")),
                            sum(1 for d in data if str(d.get("open_interest") or "0") != "0")))
                    else:
                        r.log("  answer: %s" % json.dumps({k: str(v)[:300] for k, v in j.items()} if isinstance(j, dict) else str(j)[:300]))
                except Exception:  # noqa: BLE001
                    r.log("  not json: %r" % b[:200])

        r.section("2. Cboe delayed chain as an honest client")
        st, b = get("https://cdn.cboe.com/api/global/delayed_quotes/options/SPY.json")
        r.log("Cboe SPY -> HTTP %s, %d bytes; %s" % (st, len(b), shape(b) if st == 200 else repr(b[:160])))

        r.section("3. Massive straight (not through the stand-in)")
        mk = key("/justhodl/massive-api-key") or key("/justhodl/polygon/api-key")
        r.log("key held: %s" % bool(mk))
        if mk:
            for path in ("/v3/snapshot/options/SPY?limit=2", "/v3/reference/options/contracts?underlying_ticker=SPY&limit=2",
                         "/v2/aggs/ticker/SPY/prev"):
                st, b = get("https://api.massive.com" + path + "&apiKey=" + mk if "?" in path else "https://api.massive.com" + path + "?apiKey=" + mk)
                txt = b.decode("utf-8", "replace").replace(mk, "<key>")
                r.log("%s -> HTTP %s; %s" % (path, st, txt[:300]))

        r.section("4. The stand-in switch and the options bank")
        for k in ("data/warm/polygon-full/_switch.json", "options-bank/cboe/manifest.json.gz"):
            try:
                o = s3.get_object(Bucket=BUCKET, Key=k)
                body = o["Body"].read()
                try:
                    body = gzip.decompress(body)
                except OSError:
                    pass
                r.log("%s (%s): %s" % (k, o["LastModified"].isoformat(), body[:500].decode("utf-8", "replace")))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (k, type(e).__name__))

        r.section("5. Option engines over seven days (CloudWatch)")
        end = datetime.now(timezone.utc)
        start = end - timedelta(days=7)
        lam = boto3.client("lambda", region_name="us-east-1")
        for fn in ENGINES:
            try:
                cfg = lam.get_function_configuration(FunctionName=fn)
                mod = cfg.get("LastModified")
            except Exception as e:  # noqa: BLE001
                r.log("%-42s missing (%s)" % (fn, type(e).__name__))
                continue
            tot = {}
            for m in ("Invocations", "Errors"):
                d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                             StartTime=start, EndTime=end, Period=86400, Statistics=["Sum"])
                tot[m] = int(sum(p["Sum"] for p in d["Datapoints"]))
            r.log("%-42s invocations=%4d errors=%4d modified=%s" % (fn, tot["Invocations"], tot["Errors"], mod))
    sys.exit(0)


if __name__ == "__main__":
    main()
