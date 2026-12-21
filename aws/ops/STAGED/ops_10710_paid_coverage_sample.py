"""ops 10710 (watchlist task, read only): would an FMP upgrade or EODHD fill the blank non-economic rows?

Khalid Dec 21 00:41 UTC: "What cheap paying api would get me most of the missing ticker in my watchlists?"
  1. FMP (already paid): which plan level the key answers at (quotes for ^FTSE / ^HSI / ^N225, outside the cheaper plans'
     short index list), FMP's full index list and commodity list, and how many blank rows' real names (TradingView's own
     description) match an FMP index or commodity name.  The FMP key is read from justhodl-confluence-meta's environment
     (as ops 7731 did) and never printed.
  2. EODHD (key in the system, free 20-calls-a-day plan): its whole index exchange list (INDX, one call), matched the same
     way, as a sample of what its $19.99-$99.99 plans would carry.
Blank rows: aws/ops/STAGED/ops_10710_rows.json (1,952 rows marked paid, no source or TradingView only).  Embeds "c710"."""
import json
import os
import pathlib
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-symdir" / "source"))
STOP = set("index the of and total return net tr usd eur gbp cny cnh hkd sgd price futures fut".split())


def norm(s):
    return " ".join(x for x in re.split(r"[^a-z0-9]+", (s or "").lower()) if x)


def toks(s):
    return {x for x in norm(s).split() if x not in STOP and len(x) > 1}


def main():
    import boto3
    from ops_report import report
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10710_rows.json").read_text())
    non_econ = {k: v for k, v in rows.items() if not k.startswith("ECONOMICS:") and v.get("name")}
    with report("ops_10710_paid_coverage_sample") as r:
        env = boto3.client("lambda", region_name="us-east-1").get_function_configuration(FunctionName="justhodl-confluence-meta")["Environment"]["Variables"]
        fk = env.get("FMP_KEY") or env.get("FMP_API_KEY") or ""
        os.environ["FMP_KEY"] = fk
        r.kv(blank_rows=len(rows), non_economic_named=len(non_econ), fmp_key_present=bool(fk))

        def fmp(path, q=None):
            q = dict(q or {})
            q["apikey"] = fk
            url = "https://financialmodelingprep.com/stable/%s?%s" % (path, urllib.parse.urlencode(q))
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops"}), timeout=60) as h:
                    return 200, json.loads(h.read())
            except urllib.error.HTTPError as e:
                return e.code, e.read()[:200].decode("utf-8", "replace").replace(fk, "***")
            except Exception as e:  # noqa: BLE001
                return 0, repr(e).replace(fk, "***")[:120]

        for sym in ("^FTSE", "^HSI", "^N225", "^STOXX50E", "^GSPC"):
            st, d = fmp("quote", {"symbol": sym})
            ok = st == 200 and isinstance(d, list) and d and d[0].get("price") is not None
            r.log("FMP quote %-10s HTTP %s %s" % (sym, st, ("price %s" % d[0].get("price")) if ok else str(d)[:140]))
        fmp_names = {}
        for path in ("index-list", "commodities-list"):
            st, d = fmp(path)
            n = len(d) if isinstance(d, list) else 0
            r.log("FMP %s: HTTP %s, %d entries" % (path, st, n))
            for x in d if isinstance(d, list) else []:
                fmp_names[x.get("symbol")] = x.get("name") or ""
        ek = ""
        try:
            ek = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/eodhd_api", WithDecryption=True)["Parameter"]["Value"]
        except Exception as ex:  # noqa: BLE001
            r.log("eodhd key: %r" % ex)
        eod_names = {}
        if ek:
            try:
                url = "https://eodhd.com/api/exchange-symbol-list/INDX?fmt=json&api_token=" + urllib.parse.quote(ek)
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops"}), timeout=90) as h:
                    d = json.loads(h.read())
                for x in d:
                    eod_names[x.get("Code")] = x.get("Name") or ""
                r.log("EODHD INDX list: %d indices" % len(eod_names))
            except Exception as ex:  # noqa: BLE001
                r.log("EODHD INDX list: %s" % repr(ex).replace(ek, "***")[:160])

        def match(names):
            idx = {}
            for s, n in names.items():
                idx.setdefault(norm(n), []).append(s)
            tk = [(s, toks(n), norm(n)) for s, n in names.items()]
            hits = {}
            for k, v in non_econ.items():
                nn = norm(v["name"])
                if nn in idx:
                    hits[k] = ("exact", idx[nn][0])
                    continue
                t = toks(v["name"])
                if len(t) < 2:
                    continue
                best = max(((len(t & t2) / len(t | t2), s) for s, t2, _ in tk if t2), default=(0, None))
                if best[0] >= 0.85:
                    hits[k] = ("close", best[1])
            return hits

        res = {}
        for label, names in (("fmp", fmp_names), ("eodhd", eod_names)):
            h = match(names)
            by = {}
            for k in h:
                g = non_econ[k].get("group") or "?"
                by[g] = by.get(g, 0) + 1
            r.kv(**{label + "_names": len(names), label + "_matches": len(h), label + "_exact": sum(1 for v in h.values() if v[0] == "exact")})
            r.log("%s matches by group: %s" % (label, json.dumps(by)))
            for k, (how, s) in sorted(h.items())[:40]:
                r.log("  %s %-5s %-28s %-60s -> %s %s" % (label, how, k, non_econ[k]["name"][:60], s, names.get(s, "")[:60]))
            res[label] = {k: [how, s, names.get(s, "")] for k, (how, s) in h.items()}
        A = __import__("importlib.util").util
        spec = A.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
        E = A.module_from_spec(spec)
        spec.loader.exec_module(E)
        E.embed(r, "c710", res)
        r.ok("fmp %d, eodhd %d name matches of %d named non-economic blank rows" % (len(res.get("fmp", {})), len(res.get("eodhd", {})), len(non_econ)))


if __name__ == "__main__":
    main()
