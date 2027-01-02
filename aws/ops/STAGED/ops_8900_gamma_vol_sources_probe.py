#!/usr/bin/env python3
"""ops 8900 - read-only probe for dealer gamma levels and the volatility surface.

Khalid, 2026-12-17 05:06 UTC: "I like these build all of them" (items 4 and 7 of the list: dealer gamma, vanna
and charm with key levels; a volatility surface with skew, term structure and implied vs realised). Before the
engine is written: which option chains answer from a runner today (Cboe delayed quotes with an honest client,
the Alpaca keys in SSM, Deribit for coins), which Cboe index histories answer and how far back, and what the
fleet's existing option documents hold now. Prints no key or link with a key.
"""
from pathlib import Path
import csv, io, json, sys, time, urllib.parse, urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_8900_gamma_vol_sources_probe"
UA = {"User-Agent": "JustHodl.ai research (personal, non-commercial)", "Accept": "application/json, text/csv, */*"}
BUCKET = "justhodl-dashboard-live"
CBOE_IDX = ["VIX", "VIX9D", "VIX3M", "VIX6M", "VIX1Y", "VIX1D", "VVIX", "SKEW", "VXN", "RVX", "VXD", "GVZ", "OVX",
            "VXEEM", "VXSLV", "VXAPL", "VXAZN", "VXGOG", "VXGS", "VXIBM", "VXTLT", "VXEWZ", "VXFXI", "VXGDX", "VXXLE", "SPX"]
CHAIN_SYMS = ["SPY", "_SPX", "QQQ", "IWM", "AAPL", "NVDA", "TSLA"]


def fetch(url, headers=None, timeout=30):
    req = urllib.request.Request(url, headers=headers or UA)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, b""


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 8900 - dealer gamma + volatility surface sources")

        r.section("Fleet option documents on S3 now")
        for key in ["data/cboe-options-chain.json", "data/cboe-options-chain-history.json", "data/option-population-research.json",
                    "data/vol-surface.json", "data/vix-curve.json", "data/crypto-gex.json", "data/crypto-options-surface.json",
                    "data/options-gamma.json", "data/dealer-gex.json", "data/gex.json", "data/options-analytics.json",
                    "options-bank/cboe/manifest.json", "data/vrp.json", "data/skew-tail-hedging.json"]:
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                top = ""
                try:
                    d = json.loads(body)
                    if isinstance(d, dict):
                        top = ", ".join("%s:%s" % (k, (type(v).__name__ + ("[%d]" % len(v) if isinstance(v, (list, dict)) else "=" + str(v)[:40]))) for k, v in list(d.items())[:14])
                except Exception:  # noqa: BLE001
                    top = "not json"
                r.log("%s modified=%s size=%d | %s" % (key, h["LastModified"].isoformat(), h["ContentLength"], top))
            except Exception as e:  # noqa: BLE001
                r.log("%s absent (%s)" % (key, type(e).__name__))
        try:
            pages = s3.list_objects_v2(Bucket=BUCKET, Prefix="options-bank/", MaxKeys=30)
            r.log("options-bank/ keys: %s" % [o["Key"] for o in pages.get("Contents", [])][:30])
        except Exception as e:  # noqa: BLE001
            r.log("options-bank list error %s" % type(e).__name__)

        r.section("Alpaca keys in SSM (names only)")
        for name in ["/justhodl/alpaca/api-key-id", "/justhodl/alpaca/api-secret-key"]:
            try:
                p = ssm.describe_parameters(ParameterFilters=[{"Key": "Name", "Values": [name]}]).get("Parameters", [])
                r.log("%s present=%s" % (name, bool(p)))
            except Exception as e:  # noqa: BLE001
                r.log("%s check error %s" % (name, type(e).__name__))

        r.section("Cboe delayed option chains (honest client)")
        for host in ["https://cdn.cboe.com", "https://cdn-api.cboe.com"]:
            for s in CHAIN_SYMS:
                t0 = time.time()
                st, body = fetch("%s/api/global/delayed_quotes/options/%s.json" % (host, s))
                n = None
                extra = ""
                if st == 200:
                    try:
                        d = json.loads(body)
                        data = d.get("data") or {}
                        opts = data.get("options") or []
                        n = len(opts)
                        with_oi = sum(1 for o in opts if (o.get("open_interest") or 0) > 0)
                        with_g = sum(1 for o in opts if o.get("gamma") not in (None, 0))
                        extra = "spot=%s iv30=%s ts=%s oi>0=%d gamma=%d sample=%s" % (data.get("current_price"), data.get("iv30"), d.get("timestamp"), with_oi, with_g,
                                                                                   {k: opts[0].get(k) for k in list(opts[0])[:22]} if opts else None)
                    except Exception as e:  # noqa: BLE001
                        extra = "parse %s" % type(e).__name__
                r.log("CBOE %s %s status=%s n=%s %.1fs %s" % (host.split("//")[1], s, st, n, time.time() - t0, extra[:900]))
                time.sleep(0.4)

        r.section("Cboe index daily histories (csv)")
        for s in CBOE_IDX:
            st, body = fetch("https://cdn.cboe.com/api/global/us_indices/daily_prices/%s_History.csv" % s)
            if st != 200:
                st2, body2 = fetch("https://cdn-api.cboe.com/api/global/us_indices/daily_prices/%s_History.csv" % s)
                r.log("IDX %s cdn=%s cdn-api=%s" % (s, st, st2))
                if st2 == 200:
                    st, body = st2, body2
                else:
                    continue
            rows = list(csv.reader(io.StringIO(body.decode("utf-8", "replace"))))
            r.ok("IDX %s rows=%d head=%s first=%s last=%s" % (s, len(rows), rows[0] if rows else None, rows[1] if len(rows) > 1 else None, rows[-1] if rows else None))
            time.sleep(0.2)

        r.section("Cboe VIX futures settlement (term structure)")
        for url in ["https://cdn.cboe.com/api/global/delayed_quotes/futures/VX.json",
                    "https://cdn.cboe.com/api/global/us_indices/daily_prices/VX_History.csv",
                    "https://www.cboe.com/us/futures/market_statistics/settlement/csv/"]:
            st, body = fetch(url)
            r.log("%s status=%s len=%d head=%s" % (url.split(".com")[1], st, len(body), body[:300]))

        r.section("Yahoo options (honest client, no cookie)")
        for s in ["SPY", "AAPL"]:
            st, body = fetch("https://query2.finance.yahoo.com/v7/finance/options/%s" % s)
            r.log("YF options %s status=%s head=%s" % (s, st, body[:200]))

        r.section("Deribit option book (coins)")
        for c in ["BTC", "ETH"]:
            st, body = fetch("https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=%s&kind=option" % c)
            n = None
            if st == 200:
                res = json.loads(body).get("result") or []
                n = len(res)
                oi = sum(x.get("open_interest") or 0 for x in res)
                r.ok("Deribit %s n=%d oi=%.0f sample=%s" % (c, n, oi, res[0] if res else None))
            else:
                r.log("Deribit %s status=%s" % (c, st))
            st, body = fetch("https://www.deribit.com/api/v2/public/ticker?instrument_name=%s-PERPETUAL" % c)
            r.log("Deribit ticker %s status=%s" % (c, st))

        r.section("S&P 500 daily history for realised vol")
        st, body = fetch("https://query1.finance.yahoo.com/v8/finance/chart/%5EGSPC?period1=631152000&period2=" + str(int(time.time())) + "&interval=1d")
        try:
            res = json.loads(body)["chart"]["result"][0]
            r.ok("YF ^GSPC daily status=%s n=%d first=%s" % (st, len(res.get("timestamp") or []), (res.get("timestamp") or [None])[0]))
        except Exception as e:  # noqa: BLE001
            r.log("YF ^GSPC status=%s %s" % (st, type(e).__name__))


if __name__ == "__main__":
    main()
