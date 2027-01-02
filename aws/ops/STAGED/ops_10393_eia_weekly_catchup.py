"""ops 10393 (watchlist task): after justhodl-eia-bank 1.1.0, bank the EIA rows missed since Oct 30 for every weekly route,
rebuild those routes' series (justhodl-eia-series), check the weekly petroleum series reach the newest week, then match and
wire the six weekly oil watchlist rows (named by TradingView's own search as EIA figures) when their latest value equals
TradingView's.  Writer: ops 10370 (backs up the alias map, reads each row back)."""
import importlib.util as iu
import io
import json
import pathlib
import re
import sys
import tempfile
import time
import urllib.parse
import urllib.request
import zipfile

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
B = "justhodl-dashboard-live"


def load(path, name):
    spec = iu.spec_from_file_location(name, ROOT / path)
    m = iu.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


M = load("aws/ops/STAGED/ops_10373_econ_free_match2.py", "m73")
ROWS = {  # row -> (EIA series code, transforms to try, TradingView's own name)
    "ECONOMICS:USCOP": ("WCRFPUS2", [None], "United States Crude Oil Production"),
    "ECONOMICS:USCOSC": ("WCESTUS1", ["chg"], "United States Crude Oil Stocks Change"),
    "ECONOMICS:USGSCH": ("WGTSTUS1", ["chg"], "United States Gasoline Stocks Change"),
    "ECONOMICS:USCCOS": ("W_EPC0_SAX_YCUOK_MBBL", ["chg", None], "United States Cushing Crude Oil Stocks"),
    "ECONOMICS:USCOI": ("WCRIMUS2", ["chg", None], "United States Crude Oil Imports"),
    "ECONOMICS:USRCR": ("WCRRIUS2", ["chg", None], "United States Refinery Crude Runs"),
}


def series(sid):
    d = json.loads(M.get(PROXY + "/series?nocache=1&id=" + urllib.parse.quote(sid, safe=""), timeout=70))
    pts = []
    for row in d.get("ohlc") or []:
        pts.append((str(row[0])[:10], float(row[4])))
    if not pts:
        pts = [(str(o[0])[:10], float(o[1])) for o in d.get("obs") or [] if o[1] is not None]
    return sorted(pts)


def chg(pts):
    return [(pts[i][0], round(pts[i][1] - pts[i - 1][1], 6)) for i in range(1, len(pts))]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3")
    for _ in range(45):
        try:
            url = lam.get_function(FunctionName="justhodl-eia-bank")["Code"]["Location"]
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(url, timeout=120).read()))
            src = next((z.read(n) for n in z.namelist() if n.endswith("lambda_function.py")), b"")
            if b'VERSION = "1.1.0"' in src:
                print("eia-bank 1.1.0 deployed")
                break
        except Exception as ex:  # noqa: BLE001
            print("check failed: %r" % ex)
        time.sleep(60)
    with report("ops_10393_eia_weekly_catchup") as r:
        import gzip
        leaves = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key="data/warm/eia-bank/_catalog/leaves.json.gz")["Body"].read()))
        weekly = sorted(p for p, m in leaves.items() if m.get("default_frequency") in ("weekly", "four-week-average"))
        r.kv(weekly_routes=len(weekly))
        r.log("weekly routes: %s" % weekly)
        t0 = time.time()
        for attempt in range(2):
            res = lam.invoke(FunctionName="justhodl-eia-bank", Payload=json.dumps({"only": weekly, "force": True}).encode())
            out = json.loads(res["Payload"].read() or b"{}")
            r.log("bank run %d: %s" % (attempt + 1, json.dumps(out)[:400]))
            st = json.loads(s3.get_object(Bucket=B, Key="data/warm/eia-bank/_state/state.json")["Body"].read())
            lag = {p: (v.get("offset"), v.get("total")) for p, v in (st.get("leaf_state") or {}).items() if p in weekly and str(v.get("total") or "") and int(v.get("offset") or 0) < int(v.get("total") or 0)}
            r.log("   weekly routes still short: %s" % lag)
            if not lag:
                break
        for attempt in range(3):
            if time.time() - t0 > 2400:
                r.log("stopping series runs for time; the daily 23:15 UTC run finishes the rest")
                break
            res = lam.invoke(FunctionName="justhodl-eia-series", Payload=json.dumps({"routes": weekly, "ignore_lease": True}).encode())
            out = json.loads(res["Payload"].read() or b"{}")
            r.log("series run %d: %s" % (attempt + 1, json.dumps(out)[:500]))
            sst = json.loads(s3.get_object(Bucket=B, Key="data/warm/eia-series/_state.json")["Body"].read())
            todo = [p for p in weekly if ((sst.get("routes") or {}).get(p) or {}).get("status") not in ("built", "files only", "no pages")]
            r.log("   weekly routes not built yet: %s" % todo)
            if not todo and attempt >= 0:
                break
        time.sleep(20)
        picks = {}
        body = json.dumps({"symbols": {"tickers": list(ROWS), "query": {"types": []}}, "columns": ["close", "description"]}).encode()
        tv = {}
        try:
            d = json.loads(M.get("https://scanner.tradingview.com/economics2/scan", data=body, headers={
                "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
            tv = {row["s"]: row["d"] for row in d.get("data") or []}
        except Exception as ex:  # noqa: BLE001
            r.log("scanner %r" % ex)
        for tid, (code, hows, name) in ROWS.items():
            sid = "eia:" + code
            try:
                pts = series(sid)
            except Exception as ex:  # noqa: BLE001
                r.log("%s %s: %r" % (tid, sid, ex))
                continue
            tvv = (tv.get(tid) or [None])[0]
            r.log("%s %s: %d obs, last %s | tv %s" % (tid, sid, len(pts), pts[-3:], tvv))
            if tvv is None:
                continue
            for how in hows:
                tp = chg(pts) if how == "chg" else pts
                for sc in (1, 1000):
                    if tp and M.close(tp[-1][1] * sc, tvv):
                        e = {"kind": "route", "target": sid, "name": name,
                             "why": "EIA's own weekly series %s%s; latest week %s equals TradingView's %s (ops 10393)" % (
                                 code, " (week-on-week change)" if how == "chg" else "", tp[-1][0], tvv)}
                        if how:
                            e["transform"] = how
                        if sc != 1:
                            e["scale"] = sc
                        picks.setdefault(tid, e)
            r.log("   -> %s" % ("PICK %s" % json.dumps(picks[tid]) if tid in picks else "no match"))
        r.kv(picks=len(picks))
        tf = pathlib.Path(tempfile.gettempdir()) / "ops_10393_picks.json"
        tf.write_text(json.dumps(picks))
    if picks:
        W = load("aws/ops/STAGED/ops_10370_wire_econ_matches.py", "w70")
        sys.argv = [sys.argv[0], "--picks", str(tf)]
        W.main()


if __name__ == "__main__":
    main()
