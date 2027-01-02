#!/usr/bin/env python3
"""ops 7665 - APPLY ONCE (rerun-safe): provider series 1.2.0 builds the spreadsheet providers (NY Fed research, EIOPA).

ops 7665 adds the US Census annual surveys (census-us) to the providers built, and supersedes the undispatched 7664.
Khalid, 2026-12-12: "Continue and don't stop until you have finished every single detail" (every provider's data under its own
provider, findable and on the chart). provider-series 1.2.0 reads spreadsheets: the NY Fed's Survey of Consumer Expectations,
household debt report, tri-party repo and research chart workbooks, and EIOPA's monthly risk-free term structures.

  A. deployed code is the repository's; read-only: the symbol directory's reserved concurrency and throttles
  B. build: one async run (it continues itself), poll the index until every new provider has a status and the lease is free
  C. run the data library; read each new provider's page
  D. through the data proxy (with retries on 429): /series for pinned ids and /symsearch per provider
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import io
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7665_provider_series_census_and_diag"
BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
DEPLOYED = {"justhodl-provider-series": ("lambda_function.py", "adapters.py", "walk.py", "ps_core.py", "sheets.py", "xlrd/__init__.py"), "justhodl-symdir": ("lambda_function.py", "provider_series.py", "ps_core.py")}
STATE = "data/warm/provider-series/_state.json"
INDEX = "data/library/x/index.json"
NEW = ("census-us", "nyfed-research", "eiopa", "bea", "fed-board", "tic", "dol", "banxico", "taiwan-revenue", "dtcc", "cryptoquant", "coinbase", "korea-trade",
       "peru-copper", "taiwan-moea", "ici-flows", "rents-housing", "china-money", "nasa", "hk-data", "cl-datos", "chicagofed", "atlantafed", "clevelandfed")
PINS = ("lib:eiopa/rfr.USD.10y", "lib:eiopa/rfr.EUR.10y", "lib:eiopa/va.EUR",
        "lib:nyfed-research/sce.Inflation-expectations.Median-one-year-ahead-expected-inflation-rate",
        "lib:nyfed-research/household-debt.Page-3-Data.Total-Debt-Balance-and-Its-Composition.Total",
        "lib:nyfed-research/tri-party-repo.gcf-repo-total.Net-Cash-Borrowed.value",
        "lib:fed-board/RIFSPFF_N.B", "lib:bea/T10101.A191RL.L1.Q", "lib:tic/holders.Japan", "lib:dol/ar539.TX.ic", "lib:dtcc/cds.REPUBLIC-OF-TURKEY",
        "lib:banxico/SF43718", "lib:chicagofed/National-financial-conditions.NFCI", "lib:fhfa-hpi/US_SA", "eia:RWTC", "fred:DGS10")
SEARCHES = (("eiopa", "united states 10-year"), ("nyfed-research", "inflation expectations"), ("nyfed-research", "student loan"), ("lib", "risk-free rate"),
            ("fed-board", "federal funds"), ("bea", "gross domestic product"), ("tic", "japan"), ("dol", "texas initial claims"), ("dtcc", "turkey"),
            ("taiwan-revenue", "2330"), ("census-us", "state tax collections"), ("census-us", "public pensions"), ("eia", "crude oil"), ("lib", "consumer credit"))
EIA_STATE = "data/warm/eia-series/_state.json"
DEADLINE_S = 55 * 60


def fetch(url, timeout=60):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops/1.0", "Origin": "https://justhodl.ai"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:400]
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()[:400]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    t_start = time.time()
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=120, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

        def age(key):
            return time.time() - s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp()

        def proxy(path):
            for i in range(6):
                stt, raw = fetch(PROXY + path)
                if stt != 429:
                    break
                time.sleep(10 * (i + 1))
            try:
                return stt, json.loads(raw)
            except Exception:  # noqa: BLE001
                return stt, {"raw": raw[:200].decode("utf-8", "replace")}

        r.heading("ops 7664 - provider series 1.2.0: spreadsheet providers")
        r.section("A. what is deployed")
        for fn, files in DEPLOYED.items():
            differ = list(files)
            for _ in range(40):
                info = lam.get_function(FunctionName=fn)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                differ = [n for n in files if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / fn / "source" / n).read_bytes())]
                cfg = info["Configuration"]
                if not differ and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("%s: code of %s; %s MB, %s s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
                    break
                time.sleep(30)
            if not check(not differ, "%s deployed code is the repository's" % fn if not differ else "%s deployed code differs: %s" % (fn, differ)):
                raise SystemExit(1)
        try:
            rc = lam.get_function_concurrency(FunctionName="justhodl-symdir").get("ReservedConcurrentExecutions")
        except Exception as e:  # noqa: BLE001
            rc = "error %s" % e
        r.log("justhodl-symdir reserved concurrency: %s" % rc)
        end = datetime.now(timezone.utc)
        for metric in ("Invocations", "Throttles", "ConcurrentExecutions"):
            try:
                pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": "justhodl-symdir"}],
                                               StartTime=datetime.fromtimestamp(end.timestamp() - 6 * 3600, timezone.utc), EndTime=end, Period=900,
                                               Statistics=["Sum", "Maximum"])["Datapoints"]
                pts.sort(key=lambda p: p["Timestamp"])
                r.log("symdir %s per 15 min (last 6 h): %s" % (metric, [(p["Timestamp"].strftime("%H:%M"), int(p["Sum"] if metric != "ConcurrentExecutions" else p["Maximum"])) for p in pts]))
            except Exception as e:  # noqa: BLE001
                r.log("symdir %s: %s" % (metric, e))

        r.section("A2. read-only: the symbol directory's 429s and the EIA builder's stop")
        logs = boto3.client("logs", region_name="us-east-1")
        try:
            acct = lam.get_account_settings()
            r.log("account concurrency limit %s, unreserved %s" % (acct["AccountLimit"].get("ConcurrentExecutions"), acct["AccountLimit"].get("UnreservedConcurrentExecutions")))
        except Exception as e:  # noqa: BLE001
            r.log("account settings: %s" % e)
        for fn in ("justhodl-symdir", "justhodl-eia-series", "justhodl-provider-series"):
            try:
                rc = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
            except Exception as e:  # noqa: BLE001
                rc = "error %s" % e
            r.log("%s reserved concurrency: %s" % (fn, rc))
        try:
            uc = lam.get_function_url_config(FunctionName="justhodl-symdir")
            r.log("symdir URL: auth %s, invoke mode %s" % (uc.get("AuthType"), uc.get("InvokeMode")))
        except Exception as e:  # noqa: BLE001
            r.log("symdir URL config: %s" % e)
        end = datetime.now(timezone.utc)
        for fn in ("justhodl-symdir", "justhodl-eia-series"):
            for metric in ("Invocations", "Throttles", "Errors", "ConcurrentExecutions", "Duration"):
                try:
                    pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                   StartTime=datetime.fromtimestamp(end.timestamp() - 4 * 3600, timezone.utc), EndTime=end, Period=900,
                                                   Statistics=["Sum", "Maximum"])["Datapoints"]
                    pts.sort(key=lambda p: p["Timestamp"])
                    stat = "Sum" if metric in ("Invocations", "Throttles", "Errors") else "Maximum"
                    r.log("%s %s per 15 min (last 4 h, %s): %s" % (fn, metric, stat, [(p["Timestamp"].strftime("%H:%M"), int(p[stat])) for p in pts]))
                except Exception as e:  # noqa: BLE001
                    r.log("%s %s: %s" % (fn, metric, e))
        start_ms = int((end.timestamp() - 3 * 3600) * 1000)
        for fn, pattern, cap in (("justhodl-symdir", "?429 ?Throttl ?TooManyRequests ?Rate ?ERROR ?Error ?Traceback ?timed", 40),
                                 ("justhodl-symdir", "REPORT", 12),
                                 ("justhodl-eia-series", "?REPORT ?ERROR ?Error ?Traceback ?timed ?Memory ?chain ?park ?Runtime", 60)):
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=start_ms, filterPattern=pattern, limit=cap).get("events") or []
                r.log("%s log lines matching %r (last 3 h, first %d): %d" % (fn, pattern, cap, len(ev)))
                for e in ev[-cap:]:
                    r.log("  %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S"), e["message"].strip()[:300]))
            except Exception as e:  # noqa: BLE001
                r.log("%s logs: %s" % (fn, e))
        for path in ("/health", "/series?id=fred%3ADGS10", "/series?id=eia%3ARWTC"):
            stt, d = fetch(json.loads(fetch("https://%s.s3.us-east-1.amazonaws.com/data/symdir/endpoint.json" % BUCKET)[1])["url"].rstrip("/") + path)
            r.log("symdir direct %s: %s %s" % (path, stt, d[:160]))
        for path in ("/series?id=fred%3ADGS10", "/symdir-health"):
            stt, d = fetch(PROXY + path)
            r.log("proxy %s: %s %s" % (path, stt, d[:160]))
        try:
            es = get(EIA_STATE)
            stat = {}
            for v in (es.get("routes") or {}).values():
                stat[v.get("status")] = stat.get(v.get("status"), 0) + 1
            r.log("EIA builder state: updated %s, lease_until %s (now %.0f), statuses %s" % (es.get("updated_at"), es.get("lease_until"), time.time(), stat))
        except Exception as e:  # noqa: BLE001
            r.log("EIA state: %s" % e)

        r.section("B. build")
        while (age(STATE) < 120 or float(get(STATE).get("lease_until") or 0) > time.time()) and time.time() - t_start < 25 * 60:
            time.sleep(20)
        st = get(STATE)
        r.log("state quiet for %.0f s; lease_until %s" % (age(STATE), st.get("lease_until")))
        if float(st.get("lease_until") or 0) < time.time():
            lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": list(NEW)}).encode())
            r.log("started one run for the spreadsheet providers")
        try:
            es = get(EIA_STATE)
            if float(es.get("lease_until") or 0) < time.time():
                lam.invoke(FunctionName="justhodl-eia-series", InvocationType="Event", Payload=b"{}")
                r.log("EIA builder started again (lease free)")
            else:
                r.log("EIA builder lease held until %s: left alone" % es.get("lease_until"))
        except Exception as e:  # noqa: BLE001
            r.log("EIA builder start: %s" % e)
        ix = {}
        while time.time() - t_start < DEADLINE_S - 12 * 60:
            time.sleep(45)
            try:
                ix = get(INDEX)
                st = get(STATE)
            except Exception:  # noqa: BLE001
                continue
            pv = ix.get("providers") or {}
            stat = {k: (pv.get(k) or {}).get("status") for k in NEW}
            done = [k for k, v in stat.items() if v in ("built", "error", "empty", "failed")]
            r.log("%5.0f s: %d of %d new providers have a status; lease %s; %s" % (time.time() - t_start, len(done), len(NEW), st.get("lease_until"),
                                                                                  {k: (pv.get(k) or {}).get("series") for k in done}))
            if len(done) == len(NEW) and float(st.get("lease_until") or 0) < time.time() and age(STATE) > 60:
                break
        pv = ix.get("providers") or {}
        total = 0
        for k in NEW:
            v = pv.get(k) or {}
            total += v.get("series") or 0
            line = "%-15s %-8s series %-7s stored %-7s shards %-3s %s %s" % (k, v.get("status"), v.get("series"), v.get("stored"), v.get("shards"),
                                                                       [(c.get("name"), c.get("n")) for c in (v.get("categories") or [])][:5], v.get("reason") or "")
            check(v.get("status") == "built" and (v.get("series") or 0) > 0, line)
        r.kv(new_providers_built=sum(1 for k in NEW if (pv.get(k) or {}).get("status") == "built"), new_series=total,
             all_providers_built=sum(1 for v in pv.values() if v.get("status") == "built"), all_series=sum(v.get("series") or 0 for v in pv.values() if v.get("status") == "built"))

        r.section("C. the data library")
        t0 = time.time()
        startc = datetime.now(timezone.utc).isoformat()
        lam.invoke(FunctionName="justhodl-data-library", InvocationType="Event", Payload=b"{}")
        ok = False
        while time.time() - t0 < 900:
            time.sleep(15)
            try:
                if str(get("data/library/index.json").get("generated_at") or "") > startc:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
        check(ok, "library rebuilt in %.0f s" % (time.time() - t0))
        for k in NEW:
            if (pv.get(k) or {}).get("status") != "built":
                continue
            try:
                h = get("data/library/p/%s.json" % k)
            except Exception as e:  # noqa: BLE001
                check(False, "%s page: %s" % (k, e))
                continue
            n_cat = sum(c.get("n") or 0 for c in h.get("categories") or [])
            check(h.get("level") == "series" and n_cat > 0, "%s page: level %s, %s series in %d categories" % (k, h.get("level"), n_cat, len(h.get("categories") or [])))

        r.section("D. through the data proxy")
        for sid in PINS:
            stt, d = proxy("/series?id=%s&t=%d" % (urllib.parse.quote(sid, safe=""), time.time()))
            obs = d.get("obs") or []
            check(stt == 200 and len(obs) > 3, "%s: %s, %d points, %s .. %s, name %s, unit %s %s" % (sid, stt, len(obs), obs[0] if obs else None, obs[-1] if obs else None,
                                                                                               d.get("name"), d.get("unit"), "" if obs else str(d)[:200]))
        for prov, q in SEARCHES:
            stt, d = proxy("/symsearch?q=%s&provider=%s&limit=6" % (urllib.parse.quote(q), prov))
            rows = d.get("rows") or []
            check(stt == 200 and rows, "search %s %r: %s, %s found, first %s" % (prov, q, stt, d.get("total"), [(x.get("id"), x.get("name")) for x in rows[:3]]))
        r.kv(status="RED" if fails else "GREEN", minutes=round((time.time() - t_start) / 60, 1),
             finished=datetime.now(timezone.utc).isoformat()[:19])
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
