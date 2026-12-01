#!/usr/bin/env python3
"""ops 7132 - audit: every outside data source the system calls, and the paid ones. READ-ONLY.
Khalid, 2026-12-01: "audit my system and see what data sources its pulling from and the paid ones".

It starts no engine and writes nothing. It makes ONE light request to each of a few providers whose key the system
holds, to learn whether the key still works and, where the provider says so, which plan it is on. No key, no address
carrying a key and no provider error text is ever printed: only a status code and a few named, harmless fields.
Keys never read here: OpenFIGI, FINRA, FRED, Telegram, Stripe, Supabase, the language-model keys.

  1. the code: every outside host named by an engine's source, counted by engine (lines carrying an address sign skipped)
  2. the keys the account holds: Parameter Store NAMES and the day each was last changed; key-like NAMES of functions'
     environment variables (names and counts only)
  3. the paid candidates: does the key work, what plan does the provider report, do the engines that use it still run
"""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import glob
import json
import os
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7132_data_sources_and_paid_keys_audit"
REGION = "us-east-1"
UTC = timezone.utc
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
URL = re.compile(r"https?://([A-Za-z0-9][A-Za-z0-9.-]*\.[A-Za-z]{2,})")
NEVER_READ = ("openfigi", "finra", "fred", "telegram", "stripe", "supabase", "anthropic", "openai", "zai", "push", "admin", "tvnotes", "ingest")
KEYLIKE = re.compile(r"KEY|TOKEN|SECRET|PASSWORD|AUTH", re.I)

# provider -> (domains in the code, words that name its key, how to ask once)
PROVIDERS = {
    "CoinMarketCap": (["coinmarketcap.com"], ["cmc", "coinmarketcap"]),
    "EODHD": (["eodhd.com", "eodhistoricaldata.com"], ["eodhd"]),
    "CryptoQuant": (["cryptoquant.com"], ["cryptoquant"]),
    "NewsAPI": (["newsapi.org"], ["newsapi"]),
    "Finnhub": (["finnhub.io"], ["finnhub"]),
    "Tiingo": (["tiingo.com"], ["tiingo"]),
    "Quiver": (["quiverquant.com"], ["quiver"]),
    "Finviz": (["finviz.com"], ["finviz"]),
    "Benzinga": (["benzinga.com"], ["benzinga"]),
    "Nasdaq Data Link": (["nasdaq.com", "quandl.com"], ["nasdaq-datalink", "nasdaq_datalink", "quandl", "datalink"]),
    "Alpha Vantage": (["alphavantage.co"], ["alphavantage", "alpha_vantage", "alpha-vantage"]),
    "Trading Economics": (["tradingeconomics.com"], ["tradingeconomics", "trading-economics"]),
    "Coinglass": (["coinglass.com"], ["coinglass"]),
    "Twelve Data": (["twelvedata.com"], ["twelvedata", "twelve"]),
    "Etherscan": (["etherscan.io"], ["etherscan"]),
    "EIA": (["eia.gov"], ["eia"]),
    "FMP": (["financialmodelingprep.com"], ["fmp"]),
    "Massive / Polygon": (["polygon.io", "massive.com"], ["polygon", "massive"]),
    "TradingView": (["tradingview.com"], ["tradingview"]),
    "Anthropic (language model)": (["anthropic.com"], ["anthropic"]),
    "Z.ai (language model)": (["z.ai"], ["zai"]),
    "OpenAI (language model)": (["openai.com"], ["openai"]),
}


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def base(host):
    p = host.split(".")
    if len(p) >= 3 and p[-2] in ("co", "com", "gov", "org", "go", "gob", "ac") and len(p[-1]) == 2:
        return ".".join(p[-3:])
    return ".".join(p[-2:])


def code_map():
    dom = defaultdict(set)
    for path in glob.glob(str(ROOT / "aws/lambdas/*/source/*.py")):
        eng = path.split("/aws/lambdas/")[1].split("/")[0]
        try:
            for line in open(path, encoding="utf-8", errors="replace"):
                if "\x40" in line:
                    continue
                for h in URL.findall(line):
                    dom[base(h.lower().rstrip("."))].add(eng)
        except Exception:                                # noqa: BLE001
            pass
    return dom


def ask(url, headers=None):
    """One GET. -> (status code or the error's name, parsed JSON or None). Nothing of the address or the body is kept on failure."""
    try:
        req = urllib.request.Request(url, headers=dict({"User-Agent": "justhodl-audit/7132", "Accept": "application/json"}, **(headers or {})))
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read(400000)
            try:
                return resp.status, json.loads(raw)
            except Exception:                            # noqa: BLE001
                return resp.status, {"_bytes": len(raw), "_first_line_cells": len(raw.split(b"\n", 1)[0].split(b","))}
    except urllib.error.HTTPError as e:
        return e.code, None
    except Exception as e:                               # noqa: BLE001
        return type(e).__name__, None


def probes(key):
    """provider -> function(key) -> (status, {harmless named fields})."""
    def cmc(k):
        s, d = ask("https://pro-api.coinmarketcap.com/v1/key/info", {"X-CMC_PRO_API_KEY": k})
        plan, use = ((d or {}).get("data") or {}).get("plan") or {}, (((d or {}).get("data") or {}).get("usage") or {}).get("current_month") or {}
        return s, {"credits_a_month": plan.get("credit_limit_monthly"), "calls_a_minute": plan.get("rate_limit_minute"), "credits_used_this_month": use.get("credits_used")}

    def eodhd(k):
        s, d = ask("https://eodhd.com/api/user?fmt=json&api_token=" + k)
        d = d if isinstance(d, dict) else {}
        return s, {"subscription": d.get("subscriptionType"), "requests_today": d.get("apiRequests"), "daily_limit": d.get("dailyRateLimit")}

    def cryptoquant(k):
        s, d = ask("https://api.cryptoquant.com/v1/btc/status/entity-list?type=exchange", {"Authorization": "Bearer " + k})
        return s, {"rows": len((((d or {}).get("result") or {}).get("data")) or []) if isinstance(d, dict) else None}

    def newsapi(k):
        s, d = ask("https://newsapi.org/v2/top-headlines?country=us&pageSize=1", {"X-Api-Key": k})
        return s, {"status": (d or {}).get("status"), "results": (d or {}).get("totalResults")}

    def finnhub(k):
        s, d = ask("https://finnhub.io/api/v1/quote?symbol=AAPL", {"X-Finnhub-Token": k})
        return s, {"has_price": bool((d or {}).get("c"))}

    def tiingo(k):
        s, d = ask("https://api.tiingo.com/api/test", {"Authorization": "Token " + k})
        return s, {"answered": bool(d)}

    def quiver(k):
        s, d = ask("https://api.quiverquant.com/beta/live/congresstrading", {"Authorization": "Bearer " + k})
        return s, {"rows": len(d) if isinstance(d, list) else None}

    def finviz(k):
        s, d = ask("https://elite.finviz.com/export.ashx?v=111&f=cap_mega&auth=" + k, {"Accept": "text/csv"})
        return s, {"columns": (d or {}).get("_first_line_cells"), "bytes": (d or {}).get("_bytes")}

    def benzinga(k):
        s, d = ask("https://api.benzinga.com/api/v2/news?pageSize=1&token=" + k)
        return s, {"rows": len(d) if isinstance(d, list) else None}

    def ndl(k):
        s, d = ask("https://data.nasdaq.com/api/v3/databases.json?per_page=1&api_key=" + k)
        return s, {"databases_listed": len((d or {}).get("databases") or []) if isinstance(d, dict) else None}

    def te(k):
        s, d = ask("https://api.tradingeconomics.com/country/united%20states?f=json&c=" + k)
        return s, {"rows": len(d) if isinstance(d, list) else None}

    def twelve(k):
        s, d = ask("https://api.twelvedata.com/api_usage?apikey=" + k)
        d = d if isinstance(d, dict) else {}
        return s, {"plan_daily_limit": d.get("plan_daily_limit") or d.get("plan_limit"), "used_today": d.get("daily_usage") or d.get("current_usage"), "plan": d.get("plan_category")}

    def coinglass(k):
        s, d = ask("https://open-api-v4.coinglass.com/api/futures/supported-coins", {"CG-API-KEY": k})
        return s, {"code": (d or {}).get("code"), "rows": len((d or {}).get("data") or []) if isinstance(d, dict) else None}
    return {"CoinMarketCap": cmc, "EODHD": eodhd, "CryptoQuant": cryptoquant, "NewsAPI": newsapi, "Finnhub": finnhub, "Tiingo": tiingo, "Quiver": quiver, "Finviz": finviz,
            "Benzinga": benzinga, "Nasdaq Data Link": ndl, "Trading Economics": te, "Twelve Data": twelve, "Coinglass": coinglass}.get(key)


def main():
    import boto3
    from ops_report import report
    ssm, lam, cw = (boto3.client(x, region_name=REGION) for x in ("ssm", "lambda", "cloudwatch"))
    now = datetime.now(UTC)
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        r.heading("7132 - every outside data source, and the paid ones (read-only), %s" % now.isoformat(timespec="minutes"))

        r.section("1. The code: outside hosts by number of engines")
        dom = code_map()
        rows = sorted(dom.items(), key=lambda kv: -len(kv[1]))
        say("engines %d; outside domains named in their code %d" % (len(glob.glob(str(ROOT / "aws/lambdas/*/source"))), len(dom)))
        for i in range(0, min(len(rows), 120), 12):
            say("   " + "  ".join("%s %d" % (d, len(e)) for d, e in rows[i:i + 12]))

        r.section("2. The keys the account holds (names only)")
        params = []
        for page in ssm.get_paginator("describe_parameters").paginate(PaginationConfig={"PageSize": 50}):
            params += [(p["Name"], p.get("Type"), p.get("LastModifiedDate")) for p in page.get("Parameters") or []]
        say("Parameter Store: %d names; SecureString %d" % (len(params), sum(1 for p in params if p[1] == "SecureString")))
        by_top = defaultdict(list)
        for name, typ, when in sorted(params):
            parts = name.strip("/").split("/")
            by_top[parts[1] if len(parts) > 2 else parts[-1]].append("%s (%s)" % ("/".join(parts[1:]), when.strftime("%Y-%m-%d") if when else "?"))
        for i, (top, names) in enumerate(sorted(by_top.items())):
            say("   %s" % "; ".join(names[:6]) + (" ... +%d" % (len(names) - 6) if len(names) > 6 else ""), 420)
        env_names, fn_env, n_fn = defaultdict(int), {}, 0
        for page in lam.get_paginator("list_functions").paginate():
            for f in page.get("Functions") or []:
                n_fn += 1
                env = ((f.get("Environment") or {}).get("Variables")) or {}
                for k in env:
                    if KEYLIKE.search(k):
                        env_names[k] += 1
                        fn_env.setdefault(k, f["FunctionName"])
        say("functions %d; key-like environment variable NAMES and how many functions carry each: %s" % (n_fn, dict(sorted(env_names.items(), key=lambda kv: -kv[1])[:40])))

        r.section("3. The paid candidates: the key, the plan the provider reports, the engines")
        def key_for(words):
            """(value, where it is kept) - Parameter Store first, then one function's environment. Never printed."""
            named = [n for n, _t, _w in params if any(w in n.lower() for w in words) and not any(x in n.lower() for x in NEVER_READ)]
            for name in sorted(named, key=lambda n: (not re.search(r"key|token|secret|auth", n.lower()), n))[:1]:
                if True:
                    try:
                        return ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"].strip(), "Parameter Store " + name
                    except Exception as e:           # noqa: BLE001
                        return None, "Parameter Store %s not read: %s" % (name, type(e).__name__)
            for k, fn in fn_env.items():
                low = k.lower()
                if any(w.replace("-", "_") in low or w.replace("-", "") in low for w in words) and not any(x in low for x in NEVER_READ):
                    try:
                        v = (lam.get_function_configuration(FunctionName=fn).get("Environment") or {}).get("Variables", {}).get(k)
                        return (v or "").strip() or None, "environment variable %s of %s (and %d more functions)" % (k, fn, env_names[k] - 1)
                    except Exception as e:           # noqa: BLE001
                        return None, "environment variable %s not read: %s" % (k, type(e).__name__)
            return None, "no key found by name"

        def ran(engines):
            """How many of these engines were invoked in the last seven days, and invocations in all."""
            alive, total = 0, 0
            for fn in sorted(engines)[:40]:
                try:
                    pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Invocations", Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                   StartTime=now - timedelta(days=7), EndTime=now, Period=7 * 86400, Statistics=["Sum"]).get("Datapoints") or []
                except Exception:                    # noqa: BLE001
                    pts = []
                n = int(sum(p.get("Sum") or 0 for p in pts))
                alive += n > 0
                total += n
            return alive, total

        for prov, (domains, words) in PROVIDERS.items():
            engines = set()
            for d in domains:
                engines |= dom.get(d, set())
            held = [n for n, _t, _w in params if any(w in n.lower() for w in words)]
            envs = [k for k in env_names if any(w.replace("-", "_") in k.lower() or w.replace("-", "") in k.lower() for w in words)]
            alive, total = ran(engines) if engines and len(engines) <= 40 else (None, None)
            line = "%-28s engines naming it %3d%s; key names %s%s" % (
                prov, len(engines), "" if alive is None else " (%d ran in the last 7 days, %d runs)" % (alive, total), [h.split("/justhodl/")[-1] for h in held][:4],
                (" env " + str(envs[:3])) if envs else "")
            fn = probes(prov)
            if fn:
                k, where = key_for(words)
                if not k:
                    line += " | key: %s" % where
                else:
                    try:
                        status, fields = fn(k)
                    except Exception as e:           # noqa: BLE001
                        status, fields = type(e).__name__, {}
                    line += " | asked once with the key from %s: HTTP %s %s" % (where.split(" not read")[0], status, {a: b for a, b in (fields or {}).items() if b is not None})
            say(line)
            if 0 < len(engines) <= 12:
                say("      %s" % sorted(engines), 600)
        r.kv(read_only=True, domains=len(dom), parameters=len(params), functions=n_fn)


if __name__ == "__main__":
    main()
