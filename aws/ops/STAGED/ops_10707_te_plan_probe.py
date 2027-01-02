"""ops 10707 (watchlist task, read only): what the Trading Economics key already in the system can read.

Khalid Dec 21 00:41 UTC: "What cheap paying api would get me most of the missing ticker in my watchlists?"  Before
pricing new vendors: the system holds a Trading Economics key (/justhodl/te_api, used by justhodl-te-feed for each
country's latest values and justhodl-te-fred-mirror).  This asks, a handful of calls in all, whether that key reads
  latest      /country/{country}
  history     /historical/country/{country}/indicator/{indicator}
  markets     /markets/symbol/{symbol}  and  /markets/historical/{symbol}
and reports data/te-feed.json's age, size and quota flag, plus how many of the 651 blank economic rows already have a
Trading Economics latest value there.  The key is read from Parameter Store and never printed; error text is scrubbed."""
import json
import pathlib
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"


def main():
    import boto3
    from ops_report import report
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/te_api", WithDecryption=True)["Parameter"]["Value"]
    s3 = boto3.client("s3")

    def te(path):
        sep = "&" if "?" in path else "?"
        url = "https://api.tradingeconomics.com" + path + sep + "c=" + urllib.parse.quote(key) + "&f=json"
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=30) as h:
                raw = h.read()
            d = json.loads(raw)
            return 200, d
        except urllib.error.HTTPError as e:
            body = e.read()[:200].decode("utf-8", "replace").replace(key, "***")
            return e.code, body
        except Exception as e:  # noqa: BLE001
            return 0, repr(e).replace(key, "***")[:120]

    with report("ops_10707_te_plan_probe") as r:
        doc = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/te-feed.json")["Body"].read())
        prices = doc.get("prices") or {}
        r.kv(te_feed_generated=str(doc.get("generated_at"))[:19], te_feed_values=len(prices), quota_403=doc.get("quota_403"),
             countries_done=len(doc.get("countries_done") or []))
        ages = sorted(str(v.get("asof")) for v in prices.values() if v.get("asof"))
        r.log("te-feed value dates: oldest %s, median %s, newest %s" % (ages[0] if ages else None, ages[len(ages) // 2] if ages else None,
                                                                      ages[-1] if ages else None))
        blank = json.loads((ROOT / "aws/ops/STAGED/ops_10700_econ_rows.json").read_text())
        have = [i for i in blank if i.split(":")[1] in prices]
        r.kv(blank_rows=len(blank), blank_with_te_latest=len(have))
        tests = [("latest", "/country/finland"),
                 ("history", "/historical/country/finland/indicator/" + urllib.parse.quote("money supply m0")),
                 ("history", "/historical/country/taiwan/indicator/" + urllib.parse.quote("unemployed persons")),
                 ("markets", "/markets/symbol/HSI:IND"),
                 ("markets_hist", "/markets/historical/HSI:IND"),
                 ("forecast", "/forecast/country/finland"),
                 ("search", "/search/" + urllib.parse.quote("money supply"))]
        for kind, path in tests:
            st, d = te(path)
            if st == 200 and isinstance(d, list):
                sample = d[0] if d else {}
                dates = sorted(str(x.get("DateTime") or x.get("Date") or x.get("LatestValueDate") or "")[:10] for x in d if isinstance(x, dict))
                r.log("%-12s %-60s HTTP 200, %d rows, dates %s..%s, keys %s" % (kind, path.split("?")[0][:60], len(d), dates[0] if dates else None,
                                                                             dates[-1] if dates else None, sorted(sample)[:8] if isinstance(sample, dict) else type(sample).__name__))
            else:
                r.log("%-12s %-60s HTTP %s: %s" % (kind, path.split("?")[0][:60], st, str(d)[:160]))
        r.ok("probe done")


if __name__ == "__main__":
    main()
