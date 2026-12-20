"""ops 10398 (watchlist task): after justhodl-surprise-index 1.1.0 and symdir free_lanes 2.12 deploy, run the surprise index once (it
writes the 171 reviewed watchlist ECONOMICS rows from its banked FMP economic calendar to data/warm/free-lanes/econ-calendar/), wait for
symdir's 10-minute summary cache, then read every row back through /series beside TradingView's own latest value.
Embeds pack "b98" {id: {rows, first, last, value, tv, name}}."""
import io
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request
import zipfile

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research; +https://justhodl.ai)"}
WAIT = {"justhodl-surprise-index": (b'VERSION = "1.1.0"', "lambda_function.py"),
        "justhodl-symdir": (b'free-lanes.v2.12', "free_lanes.py")}


def get(u, data=None, headers=None, timeout=70):
    with urllib.request.urlopen(urllib.request.Request(u, data=data, headers=dict(UA, **(headers or {}))), timeout=timeout) as h:
        return h.read()


def main():
    import boto3
    import importlib.util as iu
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, connect_timeout=20, retries={"max_attempts": 0}))
    pending = dict(WAIT)
    for _ in range(50):
        for fn, (needle, fname) in list(pending.items()):
            try:
                url = lam.get_function(FunctionName=fn)["Code"]["Location"]
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(url, timeout=120).read()))
                src = next((z.read(n) for n in z.namelist() if n.endswith(fname)), b"")
                if needle in src:
                    pending.pop(fn)
            except Exception as ex:  # noqa: BLE001
                print("%s: %r" % (fn, ex))
        if not pending:
            break
        time.sleep(60)
    spec = iu.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(spec)
    spec.loader.exec_module(A)
    ids = json.loads((ROOT / "aws/ops/STAGED/ops_10398_rows.json").read_text())
    with report("ops_10398_econ_calendar_readback") as r:
        r.kv(not_deployed=",".join(pending) or "none")
        t0 = time.time()
        for fn, ev, times in (("justhodl-surprise-index", {"budget_s": 120}, 1),):
            for k in range(times):
                if time.time() - t0 > 2700:
                    break
                try:
                    res = lam.invoke(FunctionName=fn, Payload=json.dumps(ev).encode())
                    out = res["Payload"].read()[:700]
                    r.log("%s run %d: %s%s" % (fn, k + 1, out.decode("utf-8", "replace"), " (error)" if res.get("FunctionError") else ""))
                except Exception as ex:  # noqa: BLE001
                    r.log("%s run %d: %r" % (fn, k + 1, ex))
        time.sleep(630)          # symdir keeps the breadth summaries' id lists for 10 minutes
        tv = {}
        body = json.dumps({"symbols": {"tickers": ids, "query": {"types": []}}, "columns": ["close", "description"]}).encode()
        for mk in ("economics2", "global"):
            try:
                d = json.loads(get("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                    "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
                for row in d.get("data") or []:
                    tv.setdefault(row["s"], row["d"][0])
            except Exception:  # noqa: BLE001
                pass
        res = {}
        ok = 0
        for i in ids:
            try:
                j = json.loads(get(PROXY + "/series?nocache=1&id=" + urllib.parse.quote(i, safe="")))
                rows = j.get("ohlc") or []
                rec = {"rows": len(rows), "first": rows[0][0] if rows else None, "last": rows[-1][0] if rows else None,
                       "value": rows[-1][4] if rows else None, "tv": tv.get(i), "name": (j.get("name") or "")[:90],
                       "source": (j.get("source") or "")[:90]}
            except Exception as ex:  # noqa: BLE001
                rec = {"rows": 0, "err": repr(ex)[:80], "tv": tv.get(i)}
            res[i] = rec
            if rec["rows"] >= 4:
                ok += 1
                r.log("OK   %-22s %5d rows %s..%s last %s | tv %s | %s" % (i, rec["rows"], rec["first"], rec["last"], rec["value"], rec["tv"], rec["name"][:60]))
        r.kv(rows=len(ids), answering=ok)
        for i in ids:
            if res[i]["rows"] < 4:
                r.log("none %-22s %s" % (i, res[i].get("err") or res[i].get("rows")))
        A.embed(r, "b98", res)
        r.ok("%d of %d rows answer" % (ok, len(ids)))


if __name__ == "__main__":
    main()
