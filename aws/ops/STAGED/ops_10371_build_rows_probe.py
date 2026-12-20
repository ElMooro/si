"""ops 10371 - READ-ONLY.  The 240 watchlist rows that could be built from JustHodl's own data (breadth figures
TradingView / Barchart compute, put/call ratios, crypto market slices): TradingView's title and current value for
each, and the ids justhodl-index-breadth / justhodl-exchange-breadth already write, so the build can be planned."""
import json
import pathlib
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = "Mozilla/5.0 (JustHodl research; +https://justhodl.ai)"


def main():
    import boto3
    import importlib.util as iu
    from ops_report import report
    spec = iu.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(spec)
    spec.loader.exec_module(A)
    ids = json.loads((ROOT / "aws/ops/STAGED/ops_10371_build_rows.json").read_text())
    s3 = boto3.client("s3")
    out = {"tv": {}, "ib": [], "eb": None}
    with report("ops_10371_build_rows_probe") as r:
        body = json.dumps({"symbols": {"tickers": ids, "query": {"types": []}}, "columns": ["close", "description", "type", "update_mode"]}).encode()
        for mk in ("global", "america", "crypto", "cfd"):
            try:
                req = urllib.request.Request("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                    "User-Agent": UA, "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=60) as h:
                    for row in json.loads(h.read()).get("data") or []:
                        out["tv"].setdefault(row["s"], row["d"])
            except Exception as ex:  # noqa: BLE001
                r.log("scan %s: %r" % (mk, ex))
        pg = s3.get_paginator("list_objects_v2")
        for p in pg.paginate(Bucket="justhodl-dashboard-live", Prefix="data/warm/free-lanes/index-breadth/"):
            out["ib"].extend(o["Key"].rsplit("/", 1)[-1] for o in p.get("Contents") or [])
        try:
            eb = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/warm/free-lanes/exchange-breadth.json")["Body"].read())
            out["eb"] = {k: (v if not isinstance(v, (dict, list)) else (sorted(v)[:400] if isinstance(v, dict) else v[:400])) for k, v in eb.items()}
        except Exception as ex:  # noqa: BLE001
            r.log("exchange-breadth: %r" % ex)
        r.kv(rows=len(ids), tv=len(out["tv"]), index_breadth_files=len(out["ib"]))
        A.embed(r, "b71", out)
        r.ok("read")


if __name__ == "__main__":
    main()
