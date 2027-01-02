"""ops 8026 - read only. Earnings season scorecard inputs: how far back FMP's per-company earnings history goes
(eps and revenue, actual and estimate), what the S&P 500 constituent and historical-change lists hold, and whether
the earnings calendar answers for old windows. Field names, counts and a few rows; no key printed."""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_8026_earnings_season_probe") as r:
        key = (lam.get_function_configuration(FunctionName="justhodl-earnings").get("Environment") or {}).get("Variables", {}).get("FMP_KEY", "")
        r.kv(fmp_key_present=bool(key))
        if not key:
            return

        def get(path):
            url = "https://financialmodelingprep.com/stable/" + path + ("&" if "?" in path else "?") + "apikey=" + key
            try:
                return json.loads(urllib.request.urlopen(url, timeout=90).read())
            except Exception as exc:  # noqa: BLE001
                return {"error": str(exc)[:200].replace(key, "***")}

        r.section("per-company earnings history")
        for sym in ("AAPL", "JPM", "XOM", "KO", "NVDA"):
            rows = get("earnings?symbol=%s&limit=1000" % sym)
            if isinstance(rows, dict):
                r.warn("%s %s" % (sym, rows))
                continue
            dates = sorted(x.get("date") or "" for x in rows)
            withe = [x for x in rows if x.get("epsActual") is not None and x.get("epsEstimated") is not None]
            withr = [x for x in rows if x.get("revenueActual") not in (None, 0) and x.get("revenueEstimated") not in (None, 0)]
            r.log("%s: %d rows %s..%s; eps both %d (from %s); revenue both %d (from %s); keys %s" % (
                sym, len(rows), dates[0] if dates else None, dates[-1] if dates else None, len(withe),
                min((x["date"] for x in withe), default=None), len(withr), min((x["date"] for x in withr), default=None),
                list(rows[0]) if rows else None))
            for x in sorted(rows, key=lambda x: x.get("date") or "")[:2] + sorted(rows, key=lambda x: x.get("date") or "")[-3:]:
                r.log("   " + json.dumps(x)[:260])

        r.section("S&P 500 constituents")
        cur = get("sp500-constituent")
        r.log("current: %s rows; keys %s; first %s" % (len(cur) if isinstance(cur, list) else cur, list(cur[0]) if isinstance(cur, list) and cur else None,
                                                    json.dumps(cur[0])[:300] if isinstance(cur, list) and cur else None))
        hist = get("historical-sp500-constituent")
        if isinstance(hist, list):
            ds = sorted(x.get("date") or "" for x in hist)
            r.log("historical changes: %d rows %s..%s; keys %s" % (len(hist), ds[0] if ds else None, ds[-1] if ds else None, list(hist[0]) if hist else None))
            for x in sorted(hist, key=lambda x: x.get("date") or "")[:3]:
                r.log("   " + json.dumps(x)[:300])
        else:
            r.warn("historical: %s" % hist)

        r.section("earnings calendar for old windows")
        for a, b in (("2005-04-11", "2005-04-17"), ("2012-04-16", "2012-04-22"), ("2019-07-22", "2019-07-28")):
            rows = get("earnings-calendar?from=%s&to=%s" % (a, b))
            if isinstance(rows, list):
                withe = [x for x in rows if x.get("epsActual") is not None and x.get("epsEstimated") is not None]
                r.log("%s..%s: %d rows, %d with eps actual + estimate; keys %s" % (a, b, len(rows), len(withe), list(rows[0]) if rows else None))
            else:
                r.warn("%s: %s" % (a, rows))


if __name__ == "__main__":
    main()
