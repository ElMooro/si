"""ops 10337 - read-only: why Yahoo's chart answers one bar for 38 aliased symbols (ops 10332: Yahoo itself, not the
proxy, returns a single timestamp at range=10y).  Tries other request shapes per symbol: period1/period2, interval
1wk / 1mo, range 1mo / 5d, and includePrePost off; records timestamp counts and the meta's dataGranularity /
validRanges.  Writes nothing; pack "y1".
"""
import importlib.util
import json
import pathlib
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36"}


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def chart(sym, params):
    url = "https://query2.finance.yahoo.com/v8/finance/chart/%s?%s" % (urllib.parse.quote(sym), urllib.parse.urlencode(params))
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=40) as h:
            d = json.loads(h.read())
    except urllib.error.HTTPError as e:
        return {"status": e.code}
    except Exception as e:  # noqa: BLE001
        return {"status": type(e).__name__}
    res = ((d.get("chart") or {}).get("result") or [{}])[0] or {}
    meta = res.get("meta") or {}
    ts = res.get("timestamp") or []
    return {"ts": len(ts), "first": ts[0] if ts else None, "gran": meta.get("dataGranularity"),
            "ranges": meta.get("validRanges"), "first_trade": meta.get("firstTradeDate"), "type": meta.get("instrumentType")}


def main():
    from ops_report import report
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    pk = P.unpack(pathlib.Path(ROOT / "aws/ops/reports/latest/ops_10332_yahoo_open_null_probe.md"), "yopen") or {}
    rows = pk.get("rows") if isinstance(pk, dict) and "rows" in pk else pk
    syms = sorted({(v.get("symbol") or v.get("yahoo") or k) for k, v in (rows or {}).items()} if isinstance(rows, dict) else set())
    if not syms:
        syms = ["^VNINDEX.VN", "^TASI.SR", "PSEI.PS", "DFMGI.AE", "AW=F", "SR3=F", "GIPUSD=X", "2048.T", "AIM1.L", "FADGI.FGI"]
    now = int(time.time())
    shapes = {"p1p2_1d": {"period1": 0, "period2": now, "interval": "1d"},
              "max_1wk": {"range": "max", "interval": "1wk"},
              "max_1mo": {"range": "max", "interval": "1mo"},
              "1mo_1d": {"range": "1mo", "interval": "1d"},
              "5y_1d_noprepost": {"range": "5y", "interval": "1d", "includePrePost": "false", "events": "div,splits"}}
    with report("ops_10337_yahoo_one_bar_probe") as r:
        r.kv(symbols=len(syms))
        out = {}
        for s in syms:
            out[s] = {k: chart(s, p) for k, p in shapes.items()}
            r.log("%-14s %s" % (s, " | ".join("%s=%s" % (k, v.get("ts", v.get("status"))) for k, v in out[s].items())))
            r.log("               meta gran=%s first_trade=%s ranges=%s" % (out[s]["1mo_1d"].get("gran"),
                  out[s]["1mo_1d"].get("first_trade"), out[s]["1mo_1d"].get("ranges")))
            time.sleep(0.5)
        r.kv(any_history=sum(1 for v in out.values() if max(int(x.get("ts") or 0) for x in v.values()) > 8))
        A.embed(r, "y1", out)
        r.ok("probe ran")


if __name__ == "__main__":
    main()
