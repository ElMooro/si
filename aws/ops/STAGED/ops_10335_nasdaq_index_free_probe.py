"""ops 10335 - read-only: where can the watchlist's blank NASDAQ:* rows (Nasdaq-calculated indexes such as KRX, BKX
total return, CRSP, Dorsey Wright, BulletShares, NQ* global indexes, plus three mutual funds) be read for free?

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones."  ops 10323 found api.nasdaq.com answers "Symbol not
exists" for these under assetclass=index.  This probe tries, for each symbol: api.nasdaq.com info under index / mutualfunds,
Nasdaq Global Indexes' own pages (indexes.nasdaqomx.com), and Yahoo (^SYM, SYM) through JustHodl's data proxy.
Writes nothing; records what answers in pack "nq".
"""
import importlib.util
import json
import pathlib
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
UA = {"User-Agent": "Mozilla/5.0 (JustHodl ops)", "Accept": "application/json, text/plain, */*"}


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def get(url, timeout=30):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as h:
            return h.status, h.read()
    except urllib.error.HTTPError as e:
        return e.code, (e.read() or b"")[:400]
    except Exception as e:  # noqa: BLE001
        return 0, type(e).__name__.encode()


def main():
    from ops_report import report
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    ids = json.loads((ROOT / "aws/ops/STAGED/ops_10317_blank_watchlist_ids.json").read_text())
    ids = ids if isinstance(ids, list) else ids.get("ids", [])
    syms = sorted({i.split(":", 1)[1] for i in ids if i.startswith("NASDAQ:") and "/" not in i})
    with report("ops_10335_nasdaq_index_free_probe") as r:
        r.kv(symbols=len(syms))
        out = {}
        for n, s in enumerate(syms):
            row = {}
            for ac in ("index", "mutualfunds"):
                st, raw = get("https://api.nasdaq.com/api/quote/%s/info?assetclass=%s" % (s, ac))
                ok = st == 200 and b'"data":{' in raw
                row["nq_" + ac] = ok
                if ok and "nq_hist" not in row:
                    st2, raw2 = get("https://api.nasdaq.com/api/quote/%s/historical?assetclass=%s&fromdate=2016-01-01&limit=9999" % (s, ac), 45)
                    try:
                        rows = ((json.loads(raw2).get("data") or {}).get("tradesTable") or {}).get("rows") or []
                    except Exception:  # noqa: BLE001
                        rows = []
                    row["nq_hist"] = {"ac": ac, "rows": len(rows), "first": rows[-1] if rows else None, "last": rows[0] if rows else None}
            if n < 12 or not any(row.get(k) for k in ("nq_index", "nq_mutualfunds")):
                st, raw = get("https://indexes.nasdaqomx.com/Index/Overview/%s" % s)
                row["gi_overview"] = st
                if st == 200:
                    row["gi_hints"] = sorted(set(re.findall(r'/Index/[A-Za-z]+(?:History|Export)[A-Za-z]*', raw.decode("utf-8", "replace"))))[:6]
            for y in ("^" + s, s):
                try:
                    d = json.loads(P.http(P.PROXY + "/yf-ohlc?" + urllib.parse.urlencode(
                        {"symbol": y, "range": "1mo", "interval": "1d", "nowarehouse": "1"}), timeout=30))
                    bars = [b for b in d.get("bars") or [] if b.get("close") is not None]
                    if bars:
                        row["yahoo"] = {"sym": y, "bars_1mo": len(bars), "last": bars[-1].get("close"), "date": bars[-1].get("date") or bars[-1].get("t")}
                        break
                except Exception:  # noqa: BLE001
                    continue
            out[s] = row
            r.log("%-22s nq_idx=%s nq_mf=%s hist=%s gi=%s yahoo=%s" % (s, row.get("nq_index"), row.get("nq_mutualfunds"),
                  (row.get("nq_hist") or {}).get("rows"), row.get("gi_overview"), json.dumps(row.get("yahoo"))[:90]))
            time.sleep(0.7)
        r.kv(nasdaq_api=sum(1 for v in out.values() if v.get("nq_hist", {}).get("rows")),
             global_indexes_pages=sum(1 for v in out.values() if v.get("gi_overview") == 200),
             yahoo=sum(1 for v in out.values() if v.get("yahoo")))
        A.embed(r, "nq", out)
        r.ok("probe ran")


if __name__ == "__main__":
    main()
