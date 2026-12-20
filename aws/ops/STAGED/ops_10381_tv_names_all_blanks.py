"""ops 10381 - READ-ONLY.  The real name and original data source of every still-blank watchlist row from TradingView's
own public symbol search (the one its site uses; ops 10379 showed it answers), so each row can be mapped by what it
really is (Khalid Dec 20 16:32 UTC).  Three calls at a time, a short pause between; descriptions and source names only."""
import json
import pathlib
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
      "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/"}


def clean(v):
    return v.replace("<em>", "").replace("</em>", "") if isinstance(v, str) else v


def one(tid):
    exch, sym = tid.split(":", 1)
    base = sym[:-2] if sym.endswith(("1!", "2!")) else sym
    url = "https://symbol-search.tradingview.com/symbol_search/v3/?" + urllib.parse.urlencode(
        {"text": base, "exchange": exch, "hl": 0, "lang": "en", "search_type": "undefined", "domain": "production"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30) as h:
                d = json.loads(h.read())
            syms = d.get("symbols") if isinstance(d, dict) else d
            hit = [s for s in syms or [] if clean(s.get("symbol", "")).upper() == base.upper() and str(s.get("exchange", "")).upper() in (exch.upper(), (s.get("source_id") or "").upper())]
            s = (hit or [None])[0]
            time.sleep(0.4)
            if not s:
                return tid, None
            src = s.get("source2") or {}
            return tid, {"d": clean(s.get("description")), "t": s.get("type"), "src": src.get("id"), "srcname": src.get("description") or src.get("name"),
                         "prov": s.get("provider_id"), "cc": s.get("country"), "cur": s.get("currency_code")}
        except Exception as ex:  # noqa: BLE001
            if "429" in repr(ex) or "403" in repr(ex):
                time.sleep(5 * (attempt + 1))
                continue
            return tid, {"err": repr(ex)[:80]}
    return tid, {"err": "throttled"}


def main():
    import importlib.util as iu
    from ops_report import report
    spec = iu.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(spec)
    spec.loader.exec_module(A)
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10378_blank_rows.json").read_text())
    ids = [r[0] for r in rows]
    out, t0 = {}, time.time()
    with report("ops_10381_tv_names_all_blanks") as r:
        with ThreadPoolExecutor(max_workers=3) as ex:
            for tid, v in ex.map(one, ids):
                out[tid] = v
                if time.time() - t0 > 50 * 60:
                    break
        named = {k: v for k, v in out.items() if v and v.get("d")}
        r.kv(rows=len(ids), asked=len(out), named=len(named), errors=sum(1 for v in out.values() if v and v.get("err")), elapsed_s=int(time.time() - t0))
        from collections import Counter
        r.log("sources: %s" % Counter(v.get("srcname") for v in named.values()).most_common(60))
        A.embed(r, "n81", out)
        r.ok("%d of %d blank rows named" % (len(named), len(ids)))


if __name__ == "__main__":
    main()
