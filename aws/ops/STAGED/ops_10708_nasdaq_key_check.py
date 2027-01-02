"""ops 10708 (watchlist task, read only): does the Nasdaq Data Link key in Parameter Store open Khalid's RTAT subscription now?

Khalid Dec 21 00:43 UTC: "I can access nasdaq it showing my subscription actuve i dont understand why cant we use it".
justhodl-retail-flow 1.0.0 (live since Dec 16) reads NDAQ/RTAT with /justhodl/nasdaq-datalink/api-key; on Dec 16 Nasdaq
answered 429 "account temporarily disabled" and the engine has waited since.  This reads the key's metadata (date only),
the engine's public status and private load state, then asks Nasdaq once each for NDAQ/RTAT (one row), NDAQ/RTAT10
(the free top ten) and SHARADAR/TICKERS (one row), and reports the HTTP code with Nasdaq's own error code and message
(the request, which carries the key, is never printed).  Also tries a few free time-series databases on the same key."""
import json
import pathlib
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = "JustHodl-ops/1.0"


def main():
    import boto3
    import gzip
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    s3 = boto3.client("s3")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_10708_nasdaq_key_check") as r:
        try:
            meta = ssm.describe_parameters(ParameterFilters=[{"Key": "Name", "Values": ["/justhodl/nasdaq-datalink/api-key"]}])["Parameters"]
            r.kv(key_stored=bool(meta), key_type=meta[0].get("Type") if meta else None,
                 key_last_changed=str(meta[0].get("LastModifiedDate"))[:19] if meta else None, key_version=meta[0].get("Version") if meta else None)
            key = ssm.get_parameter(Name="/justhodl/nasdaq-datalink/api-key", WithDecryption=True)["Parameter"]["Value"] if meta else ""
        except Exception as ex:  # noqa: BLE001
            r.log("key read: %r" % ex)
            key = ""
        r.kv(key_length=len(key.strip()), key_has_spaces=key != key.strip())
        try:
            d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/retail-flow.json")["Body"].read())
            r.kv(page_status=d.get("status"), page_generated=str(d.get("generated_at"))[:19])
            r.log("page note: %s" % str(d.get("status_note"))[:300])
        except Exception as ex:  # noqa: BLE001
            r.log("retail-flow.json: %r" % ex)
        try:
            st = json.loads(gzip.decompress(s3.get_object(Bucket="justhodl-dashboard-live", Key="rtat-bank/_state.json.gz")["Body"].read()))
            r.log("load state: %s" % json.dumps({k: v for k, v in st.items() if k not in ("days",)})[:600])
        except Exception as ex:  # noqa: BLE001
            r.log("rtat state: %r" % ex)
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-retail-flow-daily")
            r.kv(schedule_state=sch.get("State"), schedule=sch.get("ScheduleExpression"))
            conc = lam.get_function_concurrency(FunctionName="justhodl-retail-flow").get("ReservedConcurrentExecutions")
            r.kv(reserved_concurrency=conc)
        except Exception as ex:  # noqa: BLE001
            r.log("schedule/concurrency: %r" % ex)

        def ask(label, url):
            sep = "&" if "?" in url else "?"
            full = url + sep + "api_key=" + urllib.parse.quote(key.strip())
            try:
                with urllib.request.urlopen(urllib.request.Request(full, headers={"User-Agent": UA}), timeout=40) as h:
                    raw = h.read()
                try:
                    d = json.loads(raw)
                    n = len(((d.get("datatable") or {}).get("data")) or ((d.get("dataset_data") or d.get("dataset") or {}).get("data")) or [])
                except Exception:  # noqa: BLE001
                    n = -1
                r.log("%-22s HTTP 200, %d rows" % (label, n))
                return 200
            except urllib.error.HTTPError as e:
                body = e.read()[:400].decode("utf-8", "replace").replace(key.strip(), "***")
                try:
                    j = json.loads(body)
                    e2 = j.get("quandl_error") or j.get("error") or {}
                    msg = "%s %s" % (e2.get("code", ""), e2.get("message", ""))
                except Exception:  # noqa: BLE001
                    msg = body[:200]
                r.log("%-22s HTTP %s %s" % (label, e.code, msg[:220]))
                return e.code
            except Exception as ex:  # noqa: BLE001
                r.log("%-22s error %s" % (label, repr(ex).replace(key.strip(), "***")[:160]))
                return 0

        base = "https://data.nasdaq.com/api/v3/"
        codes = {}
        if key.strip():
            codes["RTAT"] = ask("NDAQ/RTAT (paid)", base + "datatables/NDAQ/RTAT.json?qopts.per_page=1")
            codes["RTAT10"] = ask("NDAQ/RTAT10 (free)", base + "datatables/NDAQ/RTAT10.json?qopts.per_page=1")
            codes["SHARADAR"] = ask("SHARADAR/TICKERS", base + "datatables/SHARADAR/TICKERS.json?qopts.per_page=1")
            for db in ("BCHAIN/MKPRU", "LBMA/GOLD", "OPEC/ORB", "YALE/SPCOMP", "MULTPL/SP500_PE_RATIO_MONTH", "CHRIS/CME_ES1", "ODA/PALUM_USD", "FRED/GDP"):
                codes[db] = ask(db, base + "datasets/%s/data.json?rows=1" % db)
        r.kv(**{k.replace("/", "_"): v for k, v in codes.items()})
        r.ok("RTAT %s" % codes.get("RTAT"))


if __name__ == "__main__":
    main()
