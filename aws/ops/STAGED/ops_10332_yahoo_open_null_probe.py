"""ops 10332 - read-only: why Yahoo answers one bar for 38 exotic symbols through the data proxy (ops 10330).

Hypothesis: Yahoo's chart has full daily closes for them but no opens on past days, and the proxy's
yahooResultToBars keeps only rows with both open and close.  Counts timestamps, closes and opens straight from
Yahoo's chart (as the proxy asks it) for each symbol, and the proxy's own bar count beside it.
"""
import importlib.util
import json
import pathlib
import sys
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
      "Accept": "application/json"}


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def get(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=40) as h:
            return h.status, json.loads(h.read())
    except Exception as e:  # noqa: BLE001
        return -1, {"err": "%s %s" % (type(e).__name__, str(e)[:80])}


def main():
    from ops_report import report
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    with report("ops_10332_yahoo_open_null_probe") as r:
        rr = P.unpack(ROOT / "aws/ops/reports/latest/ops_10330_yahoo_imf_reroute_probe.md", "reroute")
        syms = {k: v.get("symbol") for k, v in (rr.get("yahoo") or {}).items() if v.get("symbol")}
        r.kv(symbols=len(syms))
        out, closes_ok = {}, 0
        for tid, s in sorted(syms.items()):
            row = {"symbol": s}
            for host in ("query1", "query2"):
                st, d = get("https://%s.finance.yahoo.com/v8/finance/chart/%s?interval=1d&range=10y"
                            % (host, urllib.parse.quote(s, safe="")))
                res = ((d.get("chart") or {}).get("result") or [None])[0] or {}
                q = ((res.get("indicators") or {}).get("quote") or [{}])[0]
                ts = res.get("timestamp") or []
                row[host] = {"status": st, "ts": len(ts),
                             "close": sum(1 for x in (q.get("close") or []) if x is not None),
                             "open": sum(1 for x in (q.get("open") or []) if x is not None),
                             "adj": sum(1 for x in ((((res.get("indicators") or {}).get("adjclose") or [{}])[0]).get("adjclose") or []) if x is not None),
                             "first": ts[0] if ts else None, "err": d.get("err") or ((d.get("chart") or {}).get("error"))}
            try:
                pb = json.loads(P.http(P.PROXY + "/yf-ohlc?" + urllib.parse.urlencode(
                    {"symbol": s, "range": "10y", "interval": "1d", "nowarehouse": "1"}), timeout=40)).get("bars") or []
                row["proxy_bars"] = len(pb)
            except Exception as e:  # noqa: BLE001
                row["proxy_bars"] = type(e).__name__
            q1 = row["query1"]
            if q1["close"] > 20 and q1["open"] <= 2:
                closes_ok += 1
            r.log("%-18s %-14s q1 st=%s ts=%s close=%s open=%s | q2 ts=%s close=%s open=%s | proxy=%s %s" % (
                tid, s, q1["status"], q1["ts"], q1["close"], q1["open"], row["query2"]["ts"], row["query2"]["close"],
                row["query2"]["open"], row["proxy_bars"], q1["err"] or ""))
            out[tid] = row
        r.kv(closes_without_opens=closes_ok)
        A.embed(r, "yopen", out)
        r.ok("%d of %d symbols have Yahoo closes without opens" % (closes_ok, len(syms)))


if __name__ == "__main__":
    main()
