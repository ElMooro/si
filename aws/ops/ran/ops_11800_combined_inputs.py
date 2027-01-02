"""ops 11800 - read-only: inputs for the combined score, allocation tools and signal alerts (Khalid, 2026-12-19 14:02 UTC:
"Build all six" - combined score per asset, risk parity and hierarchical risk parity, Black-Litterman, trend-following
fund replica, earnings surprise drift, alerts when a tested signal flips).

Reads, changes nothing:
  * FMP earnings history (the system's key, already paid): stable /earnings per symbol (actual and estimated EPS by
    report date) for every current and past S&P 500 member FMP lists, to see how many years of surprise history exist
    before building the earnings drift test. One call per symbol, paced.
  * the SNS topic the freshness monitor's morning notice goes through (justhodl-fleet-alerts): how many subscriptions it
    has and of which kind. Endpoints are NOT printed (the report is public).

Writes aws/ops/reports/11800-earnings.json.gz (per symbol: [date, eps actual, eps estimate] rows). Exits 1 only when
nothing could be read.
"""
import gzip
import json
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_11800_combined_inputs"
UA = {"User-Agent": "JustHodl-CombinedScore/1.0"}
TOPIC = "arn:aws:sns:us-east-1:857687956942:justhodl-fleet-alerts"


def http_json(url, timeout=40, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:  # noqa: PERF203
            last = e
            if e.code == 429:
                time.sleep(5 + 5 * k)
                continue
            if e.code in (400, 401, 402, 403, 404):
                raise
            time.sleep(2 + 2 * k)
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 + 2 * k)
    raise last


def earnings(sym, key):
    q = urllib.parse.urlencode({"symbol": sym, "limit": 1000, "apikey": key})
    try:
        data = http_json("https://financialmodelingprep.com/stable/earnings?" + q)
    except Exception as e:  # noqa: BLE001
        return sym, None, type(e).__name__ + ":" + str(getattr(e, "code", ""))
    rows = []
    for x in data if isinstance(data, list) else []:
        if not isinstance(x, dict):
            continue
        d = x.get("date")
        a = x.get("epsActual", x.get("eps"))
        e_ = x.get("epsEstimated")
        if isinstance(d, str):
            rows.append([d[:10], a, e_])
    rows.sort(key=lambda x: x[0])
    return sym, rows, "ok"


def main():
    from managed_secret import managed_secret
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",)) or ""
    out = {"earnings": {}, "errors": {}}
    with report(NAME) as r:
        r.heading("Combined score inputs: FMP earnings surprise history, notice topic")
        try:
            import boto3
            sns = boto3.client("sns", region_name="us-east-1")
            subs = sns.list_subscriptions_by_topic(TopicArn=TOPIC).get("Subscriptions", [])
            kinds = {}
            for s in subs:
                k = (s.get("Protocol"), "pending" if s.get("SubscriptionArn") == "PendingConfirmation" else "confirmed")
                kinds["%s/%s" % k] = kinds.get("%s/%s" % k, 0) + 1
            r.kv(topic_subscriptions=len(subs), kinds=json.dumps(kinds))
            for s in subs:
                if s.get("Protocol") == "lambda":
                    r.log("lambda subscriber: %s" % (s.get("Endpoint") or "").split(":")[-1])
            out["topic"] = {"subscriptions": len(subs), "kinds": kinds}
        except Exception as e:  # noqa: BLE001
            r.log("topic read failed: %s" % type(e).__name__)
        if not key:
            r.fail("no FMP key")
            sys.exit(1)
        cons = http_json("https://financialmodelingprep.com/stable/sp500-constituent?apikey=" + key)
        hist = http_json("https://financialmodelingprep.com/stable/historical-sp500-constituent?apikey=" + key)
        syms = set()
        for x in cons if isinstance(cons, list) else []:
            if x.get("symbol"):
                syms.add(x["symbol"])
        for x in hist if isinstance(hist, list) else []:
            for f in ("symbol", "removedTicker"):
                if x.get(f):
                    syms.add(x[f])
        syms = sorted(s for s in syms if s and len(s) <= 6)
        r.kv(symbols=len(syms))
        t0 = time.time()

        def one(s):
            time.sleep(0.05)
            return earnings(s, key)

        with ThreadPoolExecutor(max_workers=4) as ex:
            for sym, rows, how in ex.map(one, syms):
                if rows:
                    out["earnings"][sym] = rows
                else:
                    out["errors"][sym] = how if rows is None else "empty"
        r.log("read %d of %d symbols in %.0f s" % (len(out["earnings"]), len(syms), time.time() - t0))
        first_years = {}
        with_est = 0
        for sym, rows in out["earnings"].items():
            good = [x for x in rows if x[1] is not None and x[2] is not None]
            if good:
                with_est += 1
                y = good[0][0][:4]
                first_years[y] = first_years.get(y, 0) + 1
        r.kv(with_actual_and_estimate=with_est, first_year_counts=json.dumps(dict(sorted(first_years.items()))))
        per_year = {}
        for sym, rows in out["earnings"].items():
            for x in rows:
                if x[1] is not None and x[2] is not None:
                    per_year[x[0][:4]] = per_year.get(x[0][:4], 0) + 1
        r.kv(surprises_per_year=json.dumps(dict(sorted(per_year.items()))))
        errs = {}
        for v in out["errors"].values():
            errs[v] = errs.get(v, 0) + 1
        r.kv(errors=json.dumps(errs))
        (ROOT / "aws" / "ops" / "reports" / "11800-earnings.json.gz").write_bytes(
            gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9))
        if not out["earnings"]:
            r.fail("no earnings rows read")
            sys.exit(1)
        r.ok("earnings history for %d symbols" % len(out["earnings"]))
    sys.exit(0)


if __name__ == "__main__":
    main()
