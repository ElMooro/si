"""ops 7018 - read-only audit before the COT extremes rebuild.

Khalid, 2026-11-28 14:58 ET: "improve this engine: https://justhodl.ai/cot-extremes.html add whatever data and
readings that would improve it exponentially and also add a lot of visuals to help read and process data much easier".

Audit before building. Nothing is written, nothing is invoked.
  1. What is live: the scanner's document and histories, the other COT documents, their age; the scanner's schedule
     and last runs.
  2. What the CFTC publishes: the three futures-only reports (traders in financial futures, disaggregated, legacy) -
     columns, first and last report, rows a year, markets in the newest report and how they are grouped, and how big a
     year is as CSV.
  3. What prices the warehouse holds for the markets the CFTC reports on (the FMP price bank).
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7018_cot_audit"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
SCANNER = "justhodl-cot-extremes-scanner"
API = "https://publicreporting.cftc.gov/resource/"
REPORTS = {"tff": "gpe5-46if", "disagg": "72hh-3qpy", "legacy": "6dca-aqww"}
UA = "JustHodl-COT-Audit/1.0 (+https://justhodl.ai)"
FMP_ROOT = "data/warm/fmp/historical-price-eod-full/"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
PRICE_GUESS = ["ESUSD", "NQUSD", "YMUSD", "RTYUSD", "ZBUSD", "ZNUSD", "ZFUSD", "ZTUSD", "GCUSD", "SIUSD", "HGUSD", "PLUSD", "PAUSD", "CLUSD", "BZUSD", "NGUSD", "RBUSD", "HOUSD",
               "ZCUSX", "ZSUSX", "KEUSX", "ZLUSX", "ZMUSD", "ZOUSX", "ZRUSD", "CTUSX", "KCUSX", "SBUSX", "CCUSD", "OJUSX", "LEUSX", "HEUSX", "GFUSX", "LBUSD", "DXUSD", "ALIUSD",
               "EURUSD", "USDJPY", "GBPUSD", "USDCAD", "USDCHF", "AUDUSD", "NZDUSD", "USDMXN", "USDBRL", "USDZAR", "BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "^VIX", "^GSPC", "^NDX", "^DJI", "^RUT",
               "ES=F", "GC=F", "CL=F", "ZN=F", "6E=F", "SILUSD", "MGCUSD", "DCUSD", "ZQUSD", "SRUSD"]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def api(dataset, params, fmt="json", timeout=90):
    url = API + dataset + "." + fmt + "?" + urllib.parse.urlencode(params)
    t0 = time.time()
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout) as resp:
        raw = resp.read()
    return (json.loads(raw) if fmt == "json" else raw), time.time() - t0, len(raw)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    events = boto3.client("events", region_name=REGION)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))

        def head(key):
            try:
                h = s3.head_object(Bucket=LIVE, Key=key)
                return "%.1f KB, written %s (%.1f days ago)" % (h["ContentLength"] / 1e3, h["LastModified"].strftime("%Y-%m-%d %H:%M"), (now - h["LastModified"]).total_seconds() / 86400)
            except Exception as e:            # noqa: BLE001
                return "absent (%s)" % type(e).__name__

        def get(key):
            raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("7018 - COT extremes: what is live, what the CFTC publishes, what prices the warehouse holds, %s" % now.isoformat(timespec="minutes"))

        r.section("1. What is live")
        for key in ("cot/extremes/current.json", "cot/universe-ext.json", "data/cot-extremes.json", "data/cftc-deep-view.json", "data/cftc-all-cache.json", "screener/cot-latest.json",
                    "data/crypto-cot.json", "data/cot-feed.json", "data/warm/cftc/latest-summary.json", "data/warm/cftc/legacy_futures.json.gz", "data/warm/cftc/disaggregated_futures.json.gz"):
            say("%-48s %s" % (key, head(key)))
        try:
            d = get("cot/extremes/current.json")
            rows = d.get("contracts") or []
            say("scanner document: schema %s, generated %s, summary %s, universe %s, notification %s" % (d.get("schema_version"), d.get("generated_at"), json.dumps(d.get("summary")), d.get("universe_status"), d.get("notification_status")))
            say("statuses: %s | report dates: %s | report types: %s | weeks of history: %s" % (dict(Counter(x.get("status") for x in rows)), dict(Counter(x.get("report_date") for x in rows)),
                                                                                            dict(Counter(x.get("report_type") for x in rows)), sorted({x.get("n_weeks_history") for x in rows})))
            say("extremes now: %s" % [(x["contract"], x.get("percentile"), x.get("extreme")) for x in rows if x.get("extreme")])
            say("most stretched: %s" % [(x["contract"], x.get("percentile")) for x in rows[:10]])
            say("categories: %s | clusters: %s" % (dict(Counter(x.get("category") for x in rows)), d.get("cluster_alerts")))
            hist = d.get("histories") or {}
            one = hist.get("ES") or {}
            say("histories embedded: %d contracts; ES: %d rows %s to %s; a row: %s" % (len(hist), len(one.get("history") or []), ((one.get("history") or [{}])[0]).get("date"), ((one.get("history") or [{}])[-1]).get("date"),
                                                                                   json.dumps((one.get("history") or [{}])[-1])[:300]))
        except Exception as e:                # noqa: BLE001
            say("scanner document could not be read: %s" % type(e).__name__)
        n = 0
        token = None
        while True:
            kw = {"Bucket": LIVE, "Prefix": "cot/", "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            n += page.get("KeyCount", 0)
            token = page.get("NextContinuationToken")
            if not token:
                break
        say("keys under cot/: %d" % n)
        try:
            cf = lam.get_function_configuration(FunctionName=SCANNER)
            say("%s: memory %s MB, timeout %s s, runtime %s, updated %s, state %s" % (SCANNER, cf.get("MemorySize"), cf.get("Timeout"), cf.get("Runtime"), (cf.get("LastModified") or "")[:19], cf.get("State")))
            rules = events.list_rule_names_by_target(TargetArn=cf["FunctionArn"]).get("RuleNames") or []
            for rn in rules:
                ru = events.describe_rule(Name=rn)
                say("rule %s: %s, %s" % (rn, ru.get("ScheduleExpression"), ru.get("State")))
            if not rules:
                say("no EventBridge rule targets it")
            streams = logs.describe_log_streams(logGroupName="/aws/lambda/" + SCANNER, orderBy="LastEventTime", descending=True, limit=6).get("logStreams") or []
            say("last log streams: %s" % [datetime.fromtimestamp(s_["lastEventTimestamp"] / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M") for s_ in streams if s_.get("lastEventTimestamp")])
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + SCANNER, filterPattern="REPORT", startTime=int((time.time() - 30 * 86400) * 1000), limit=12).get("events") or []
            for e in ev[-6:]:
                say("  %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M"), re.sub(r"\s+", " ", e["message"])[:170]))
        except Exception as e:                # noqa: BLE001
            say("the scanner's function could not be read: %s: %s" % (type(e).__name__, str(e)[:160]))

        r.section("2. What the CFTC publishes (futures-only reports)")
        for name, ds in REPORTS.items():
            try:
                one, dt, nb = api(ds, {"$order": "report_date_as_yyyy_mm_dd DESC", "$limit": 1})
                cols = sorted(one[0])
                latest = one[0]["report_date_as_yyyy_mm_dd"][:10]
                first, _, _ = api(ds, {"$select": "min(report_date_as_yyyy_mm_dd) as a, count(*) as n"})
                years, _, _ = api(ds, {"$select": "date_extract_y(report_date_as_yyyy_mm_dd) as y, count(*) as n", "$group": "y", "$order": "y"})
                say("%s (%s): %d columns; first report %s, newest %s; %s rows in all; rows a year: %s" % (name, ds, len(cols), first[0]["a"][:10], latest, first[0]["n"],
                                                                                                 " ".join("%s:%s" % (y["y"], y["n"]) for y in years if int(y["y"]) % 4 == 2 or int(y["y"]) >= 2024)))
                say("  columns: %s" % " ".join(cols))
                cur, dt, nb = api(ds, {"$where": "report_date_as_yyyy_mm_dd = '%sT00:00:00.000'" % latest, "$limit": 5000})
                say("  newest report: %d markets, %.1f MB of JSON in %.1f s" % (len(cur), nb / 1e6, dt))
                grp = Counter((x.get("commodity_group_name"), x.get("commodity_subgroup_name")) for x in cur)
                say("  his groups: %s" % "; ".join("%s / %s %d" % (a, b, c) for (a, b), c in grp.most_common(40)))
                top = sorted(cur, key=lambda x: -int(float(x.get("open_interest_all") or 0)))[:45]
                say("  largest by open interest: %s" % "; ".join("%s [%s] %s" % ((x.get("contract_market_name") or x.get("market_and_exchange_names") or "")[:34], x.get("cftc_contract_market_code"), x.get("open_interest_all")) for x in top))
                big = sum(1 for x in cur if int(float(x.get("open_interest_all") or 0)) >= 20000)
                say("  markets with open interest of 20,000 or more: %d; of 5,000 or more: %d" % (big, sum(1 for x in cur if int(float(x.get("open_interest_all") or 0)) >= 5000)))
                raw, dt, nb = api(ds, {"$where": "report_date_as_yyyy_mm_dd between '2024-01-01T00:00:00.000' and '2024-12-31T23:59:59.000'", "$limit": 100000}, fmt="csv", timeout=240)
                say("  the whole of 2024 as CSV: %.1f MB (%.1f MB gzipped), %d lines, in %.1f s" % (nb / 1e6, len(gzip.compress(raw)) / 1e6, raw.count(b"\n"), dt))
                es = [x for x in cur if x.get("cftc_contract_market_code") in ("13874A", "067651", "088691")]
                for x in es[:2]:
                    say("  one row (%s): %s" % (x.get("cftc_contract_market_code"), json.dumps({k: x[k] for k in sorted(x) if not k.startswith(("pct_", "change_", "conc_", "traders_"))})[:1500]))
                    say("  its other fields: %s" % json.dumps({k: x[k] for k in sorted(x) if k.startswith(("conc_", "traders_"))})[:1200])
            except Exception as e:            # noqa: BLE001
                say("%s: the API did not answer as expected: %s: %s" % (name, type(e).__name__, str(e)[:200]))

        r.section("3. Prices in the warehouse for these markets (the FMP price bank)")
        keys, token = [], None
        while True:
            kw = {"Bucket": LIVE, "Prefix": FMP_ROOT, "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            keys += [(o["Key"][len(FMP_ROOT):-len(".json.gz")], o["Size"], o["LastModified"]) for o in page.get("Contents") or [] if o["Key"].endswith(".json.gz")]
            token = page.get("NextContinuationToken")
            if not token:
                break
        names = {k for k, _, _ in keys}
        say("price files: %d" % len(keys))
        odd = sorted(k for k in names if re.fullmatch(r"[A-Z0-9]{1,4}US[DX]", k) and not re.fullmatch(r"[A-Z]{3}USD", k) or k.startswith("^") or "=" in k)
        say("futures-like, index and commodity names (%d): %s" % (len(odd), " ".join(odd)))
        say("three-letter ...USD names (currencies, coins, metals) (%d): %s" % (sum(1 for k in names if re.fullmatch(r"[A-Z]{3}USD", k)), " ".join(sorted(k for k in names if re.fullmatch(r"[A-Z]{3}USD", k)))[:1500]))
        say("USD... pairs: %s" % " ".join(sorted(k for k in names if re.fullmatch(r"USD[A-Z]{3}", k)))[:900])
        for sym in PRICE_GUESS:
            if sym not in names:
                continue
            try:
                doc = get(FMP_ROOT + sym + ".json.gz")
                rows = doc if isinstance(doc, list) else doc.get("rows") or doc.get("historical") or doc.get("data") or []
                dates = sorted(x.get("date") for x in rows if isinstance(x, dict) and x.get("date"))
                say("  %-8s %5d bars, %s to %s, fields %s" % (sym, len(dates), dates[0] if dates else None, dates[-1] if dates else None, sorted((rows[0] if rows else {}).keys())[:9]))
            except Exception as e:            # noqa: BLE001
                say("  %-8s unreadable (%s)" % (sym, type(e).__name__))
        say("asked for and not banked: %s" % " ".join(s_ for s_ in PRICE_GUESS if s_ not in names))
        r.ok("read-only: nothing written, nothing invoked")


if __name__ == "__main__":
    main()
