"""ops 10711 (watchlist task, read only): Trading Economics' own symbol lists through its public guest key, to count how
many blank watchlist rows Trading Economics carries (Khalid Dec 21 00:50 UTC: "What percentage of the missing tickers
would trading economics cover?").  Reads /markets/index, /markets/bond, /markets/commodities, /markets/currency and
/markets/crypto with c=guest:guest (TE's documented sample key; it may cut the lists), and the indicator list for the
guest key's sample countries, then matches blank rows' real names.  Embeds "t711"."""
import json
import pathlib
import re
import sys
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
STOP = set("index the of and total return net tr usd eur price futures fut government bonds bond year yr".split())


def norm(s):
    return " ".join(x for x in re.split(r"[^a-z0-9]+", (s or "").lower()) if x)


def main():
    from ops_report import report
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10710_rows.json").read_text())
    with report("ops_10711_te_guest_lists") as r:
        lists = {}
        for kind in ("index", "bond", "commodities", "currency", "crypto"):
            url = "https://api.tradingeconomics.com/markets/%s?c=guest:guest&f=json" % kind
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=60) as h:
                    d = json.loads(h.read())
                lists[kind] = [{"s": x.get("Symbol"), "n": x.get("Name"), "c": x.get("Country"), "t": x.get("Ticker")} for x in d if isinstance(x, dict)]
                r.log("markets/%s: %d symbols, e.g. %s" % (kind, len(lists[kind]), [x["n"] for x in lists[kind][:6]]))
            except urllib.error.HTTPError as e:
                r.log("markets/%s: HTTP %s %s" % (kind, e.code, e.read()[:150]))
            except Exception as e:  # noqa: BLE001
                r.log("markets/%s: %r" % (kind, e))
        names = {}
        for kind, xs in lists.items():
            for x in xs:
                names[norm(x["n"])] = (kind, x["s"], x["n"])
        hits = {}
        for k, v in rows.items():
            if k.startswith("ECONOMICS:"):
                continue
            nm = norm(v.get("name"))
            if nm and nm in names:
                hits[k] = names[nm]
        by = {}
        for k in hits:
            g = rows[k].get("group")
            by[g] = by.get(g, 0) + 1
        r.kv(**{"te_" + k: len(v) for k, v in lists.items()}, non_economic_name_matches=len(hits))
        r.log("matches by group: %s" % json.dumps(by))
        for k, v in sorted(hits.items())[:60]:
            r.log("  %-28s %-55s -> %s %s" % (k, rows[k].get("name", "")[:55], v[0], v[2]))
        spec = __import__("importlib.util").util.spec_from_file_location("e", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
        E = __import__("importlib.util").util.module_from_spec(spec)
        spec.loader.exec_module(E)
        E.embed(r, "t711", {"lists": lists, "hits": hits})
        r.ok("%d non-economic name matches" % len(hits))


if __name__ == "__main__":
    main()
