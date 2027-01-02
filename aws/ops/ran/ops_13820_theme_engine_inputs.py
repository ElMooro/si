"""ops 13820 - read-only: what JustHodl already has for a hottest-themes engine, and the inputs to build it.

Khalid, 2026-12-21 17:33 UTC: "I dont know if i have an engine for theme: which basically pick the hottest theme and etf
thats gaining momentum and atrraction and huge etf inflows ... It would also have a hearmap that would rank the etfs and
stocks based on that".

Reads, changes nothing:
  * every theme / momentum / flow / attention document already published (age, size, top fields, a head of the content)
  * the schedules of the theme engines (enabled or not)
  * data/etf-universe/funds.json (every fund: category, focus, assets) and the flow file of each thematic fund
  * the ETF bank's issuer ledgers (shares and NAV history) for thematic funds: how far back flows can be rebuilt
  * ETF Global's by-date flow files in the Polygon bank: first and last day kept
  * each thematic fund's newest holdings (top lines)
  * FMP full daily history for a few funds and stocks (depth, volume), Wikipedia pageviews for a few theme articles

Writes aws/ops/reports/13820-theme-inputs.json.gz. Exits 1 only when the fund table cannot be read.
"""
import gzip
import json
import re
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

NAME = "ops_13820_theme_engine_inputs"
BUCKET = "justhodl-dashboard-live"
UA = {"User-Agent": "JustHodl-Themes/1.0 (research)"}
DOCS = ["data/theme-momentum.json", "data/theme-rotation.json", "data/theme-rotation-state.json", "data/theme-cascade.json",
        "data/themes-detected.json", "data/theme-tiers.json", "data/momentum-themes.json", "data/themes.json",
        "data/theme-second-wave.json", "data/theme-cascade-backtest.json", "data/retail-attention.json",
        "data/ticker-trends.json", "data/momentum-scanner.json", "data/momentum-map.json", "data/money-flow-map.json",
        "data/etf-flows.json", "data/etf-true-flows.json", "data/google-trends.json", "data/retail-flow.json",
        "data/momentum-leaders.json", "data/etf-universe.json", "data/global-flow-desk.json", "data/etf-holdings.json",
        "data/smart-money-footprints.json", "data/systematic-flows.json", "data/sector-flow-state.json",
        "data/industry-rotation.json", "data/leaders.json", "data/strength.json", "data/finviz-universe.json"]
ENGINES = ["justhodl-theme-rotation-engine", "justhodl-theme-rotation", "justhodl-theme-cascade", "justhodl-theme-cascade-backtest",
           "justhodl-theme-classifier", "justhodl-theme-detector", "justhodl-theme-second-wave", "justhodl-theme-tier-classifier",
           "justhodl-retail-attention", "justhodl-ticker-trends", "justhodl-momentum-scanner", "justhodl-google-trends",
           "justhodl-etf-universe", "justhodl-etf-bank", "justhodl-etf-holdings", "justhodl-retail-flow"]
THEME_WORDS = re.compile(r"theme|thematic|semicond|robot|artificial|\bai\b|cyber|cloud|clean|solar|wind|uranium|nuclear|lithium|batter|"
                         r"genom|biotech|blockchain|bitcoin|crypto|internet|fintech|space|defen|aerosp|cannabis|gaming|esport|electric|"
                         r"infrastructure|water|gold min|silver min|metal|mining|copper|homebuild|regional bank|oil|gas|energy|"
                         r"software|5g|data center|quantum|drone|travel|airline|retail|social|innovation|disrupt|hydrogen|ev\b",
                         re.I)


def http_json(url, timeout=40, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 + 3 * k)
    raise last


def get(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw), len(raw)


def head_of(doc, n=2500):
    return json.dumps(doc, default=str)[:n]


def stamp(doc):
    if isinstance(doc, dict):
        for f in ("generated_at", "as_of", "updated_at", "timestamp", "generated", "run_at", "at", "asof"):
            if doc.get(f):
                return str(doc.get(f))
    return None


def main():
    import boto3
    from managed_secret import managed_secret
    s3 = boto3.client("s3")
    fmp = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",)) or ""
    out = {"docs": {}, "engines": {}, "funds": [], "flows": {}, "ledgers": {}, "etfg": {}, "holdings": {}, "fmp": {}, "wiki": {}}
    with report(NAME) as r:
        r.heading("Hottest themes engine: what exists today and the inputs")
        for k in DOCS:
            try:
                doc, n = get(s3, k)
                lm = s3.head_object(Bucket=BUCKET, Key=k)["LastModified"].isoformat()
                out["docs"][k] = {"bytes": n, "last_modified": lm, "stamp": stamp(doc),
                                  "keys": sorted(doc.keys())[:50] if isinstance(doc, dict) else type(doc).__name__,
                                  "head": head_of(doc, 4000 if "theme" in k else 1500)}
            except Exception as e:  # noqa: BLE001
                out["docs"][k] = {"error": type(e).__name__}
        for k, v in out["docs"].items():
            r.log("%s %s %s" % (k.split("/", 1)[1], v.get("bytes", v.get("error")), (v.get("last_modified") or "")[:16]))
        sch = boto3.client("scheduler")
        lam = boto3.client("lambda")
        for e in ENGINES:
            info = {}
            try:
                fn = lam.get_function_configuration(FunctionName=e)
                info["last_modified"] = fn.get("LastModified")
                info["version"] = (fn.get("Environment") or {}).get("Variables", {}).get("ENGINE_VERSION")
            except Exception as ex:  # noqa: BLE001
                info["fn"] = type(ex).__name__
            try:
                page = sch.list_schedules(NamePrefix=e, MaxResults=20)
                info["schedules"] = [[s["Name"], s.get("State")] for s in page.get("Schedules", [])]
            except Exception as ex:  # noqa: BLE001
                info["schedules"] = type(ex).__name__
            try:
                c = lam.get_function_concurrency(FunctionName=e)
                info["reserved"] = c.get("ReservedConcurrentExecutions")
            except Exception:  # noqa: BLE001
                pass
            out["engines"][e] = info
        for e, v in out["engines"].items():
            r.log("%s %s reserved=%s" % (e, json.dumps(v.get("schedules"))[:110], v.get("reserved")))
        try:
            funds, _ = get(s3, "data/etf-universe/funds.json")
        except Exception as e:  # noqa: BLE001
            r.fail("fund table not read: %s" % type(e).__name__)
            sys.exit(1)
        rows = funds.get("funds") if isinstance(funds, dict) else funds
        if isinstance(funds, dict) and not rows:
            for v in funds.values():
                if isinstance(v, list) and v and isinstance(v[0], (dict, list)):
                    rows = v
                    break
        out["funds_meta"] = {k: (v if not isinstance(v, list) else len(v)) for k, v in funds.items()} if isinstance(funds, dict) else None
        out["funds"] = rows or []
        r.kv(funds=len(out["funds"]), sample=head_of(out["funds"][:3], 1200))
        theme_funds = []
        for f in out["funds"]:
            if not isinstance(f, dict):
                continue
            txt = " ".join(str(f.get(k) or "") for k in ("name", "category", "focus", "n", "cat", "foc", "class"))
            t = f.get("t") or f.get("ticker") or f.get("symbol")
            if t and THEME_WORDS.search(txt):
                theme_funds.append(t)
        theme_funds = sorted(set(theme_funds))
        r.kv(thematic_funds=len(theme_funds))

        def flow(t):
            try:
                doc, _ = get(s3, "data/etf-universe/f/%s.json" % t)
                return t, doc
            except Exception:  # noqa: BLE001
                return t, None
        with ThreadPoolExecutor(max_workers=16) as ex:
            for t, doc in ex.map(flow, theme_funds[:900]):
                if doc:
                    out["flows"][t] = doc
        r.kv(flow_files=len(out["flows"]))
        for src in ("ishares", "ssga", "invesco", "proshares", "direxion", "fmp"):
            try:
                led, n = get(s3, "data/warm/etf-bank/ledger/%s.json.gz" % src)
                body = led.get("funds") if isinstance(led, dict) and isinstance(led.get("funds"), dict) else led
                keep = {}
                total = 0
                if isinstance(body, dict):
                    for t, v in body.items():
                        total += 1
                        if t in theme_funds or t in ("SPY", "QQQ", "IWM", "XLK", "SOXX", "SMH", "IGV", "XBI", "ICLN", "TAN", "URA", "ARKK"):
                            keep[t] = v
                out["ledgers"][src] = {"bytes": n, "funds": total, "top_keys": sorted(led.keys())[:12] if isinstance(led, dict) else None,
                                       "theme": keep}
            except Exception as e:  # noqa: BLE001
                out["ledgers"][src] = {"error": type(e).__name__}
        r.kv(ledgers=json.dumps({k: [v.get("funds"), len(v.get("theme") or {})] for k, v in out["ledgers"].items()}))
        keys = []
        tok = None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": "data/warm/polygon-bank/etf-global-fund-flows-by-date/", "MaxKeys": 1000}
            if tok:
                kw["ContinuationToken"] = tok
            page = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in page.get("Contents", [])]
            if not page.get("IsTruncated"):
                break
            tok = page.get("NextContinuationToken")
        out["etfg"] = {"files": len(keys), "first": keys[:3], "last": keys[-3:]}
        if keys:
            try:
                d, n = get(s3, keys[-1])
                out["etfg"]["last_head"] = head_of(d, 1500)
            except Exception:  # noqa: BLE001
                pass
        r.kv(etf_global_by_date=json.dumps(out["etfg"])[:300])

        def hold(t):
            for k in ("data/etf-holdings/f/%s.json" % t,):
                try:
                    doc, _ = get(s3, k)
                    lines = doc.get("lines") or doc.get("holdings") or []
                    return t, {"keys": sorted(doc.keys())[:30], "n": len(lines), "top": lines[:30]}
                except Exception:  # noqa: BLE001
                    pass
            return t, None
        with ThreadPoolExecutor(max_workers=16) as ex:
            for t, doc in ex.map(hold, theme_funds[:900]):
                if doc:
                    out["holdings"][t] = doc
        r.kv(holdings_files=len(out["holdings"]))
        if fmp:
            for sym in ("SMH", "XLK", "SOXX", "IGV", "XBI", "TAN", "URA", "INTC", "NVDA", "^GSPC", "SPY"):
                try:
                    d = http_json("https://financialmodelingprep.com/stable/historical-price-eod/full?" +
                                  urllib.parse.urlencode({"symbol": sym, "from": "1990-01-01", "apikey": fmp}), timeout=60)
                    rows = d if isinstance(d, list) else (d.get("historical") or [])
                    rows = sorted(rows, key=lambda x: x.get("date"))
                    out["fmp"][sym] = {"n": len(rows), "first": rows[0] if rows else None, "last": rows[-1] if rows else None}
                except Exception as e:  # noqa: BLE001
                    out["fmp"][sym] = {"error": type(e).__name__ + ":" + str(e)[:80]}
            try:
                d = http_json("https://financialmodelingprep.com/stable/historical-price-eod/dividend-adjusted?" +
                              urllib.parse.urlencode({"symbol": "SMH", "from": "1990-01-01", "apikey": fmp}), timeout=60)
                rows = sorted(d if isinstance(d, list) else [], key=lambda x: x.get("date"))
                out["fmp"]["SMH_adj"] = {"n": len(rows), "first": rows[0] if rows else None, "last": rows[-1] if rows else None}
            except Exception as e:  # noqa: BLE001
                out["fmp"]["SMH_adj"] = {"error": type(e).__name__}
        for k, v in out["fmp"].items():
            r.log("fmp %s %s %s" % (k, v.get("n", v.get("error")), (v.get("first") or {}).get("date") if isinstance(v.get("first"), dict) else ""))
        for art in ("Artificial_intelligence", "Uranium", "Bitcoin", "Semiconductor", "Nuclear_power", "Solar_power", "Cybersecurity",
                    "Quantum_computing", "Gold", "Defense_industry"):
            try:
                d = http_json("https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/%s/monthly/2015070100/2026120100" % art)
                items = d.get("items") or []
                out["wiki"][art] = [[i["timestamp"][:6], i["views"]] for i in items]
            except Exception as e:  # noqa: BLE001
                out["wiki"][art] = type(e).__name__
        r.kv(wiki=json.dumps({k: (len(v) if isinstance(v, list) else v) for k, v in out["wiki"].items()}))
        (ROOT / "aws" / "ops" / "reports" / "13820-theme-inputs.json.gz").write_bytes(
            gzip.compress(json.dumps(out, separators=(",", ":"), default=str).encode(), 9))
        r.ok("%d docs, %d funds (%d thematic), %d flow files, %d holdings" % (len(out["docs"]), len(out["funds"]), len(theme_funds),
                                                                            len(out["flows"]), len(out["holdings"])))
    sys.exit(0)


if __name__ == "__main__":
    main()
