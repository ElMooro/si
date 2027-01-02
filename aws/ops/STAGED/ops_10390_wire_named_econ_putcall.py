"""ops 10390 (watchlist mapping task): wire rows identified by TradingView's own symbol search (ops 10381).

1. Seven Eurostat rows whose agency series equals TradingView's latest value (ops 10388; picks ops_10390_econ_picks.json).
2. Put/call rows: OCC's daily cleared volume on Cboe Options, puts over calls (JustHodl's provider series lib:occ/...,
   history from 2017).  Before wiring, each is checked day by day against Cboe's own published ratios for the last trading
   sessions (cdn.cboe.com daily market statistics, free): total and index must agree within 0.015 on every session read.
   Cboe's equity ratio leaves out exchange-traded funds and OCC's equity figure includes them, so equity rows are not wired.
3. Read only: whether FRED carries EIA's weekly petroleum series (JustHodl's eia: copies stop at the end of October).

Waits until justhodl-symdir runs free_lanes 2.10.1 (route kind reads lib: ids).  Writer: ops 10370 (backs up the alias
map, reads every row back and takes out any row that does not answer)."""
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
from datetime import date, timedelta

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research; +https://justhodl.ai)", "Accept": "application/json"}
CBOE = "https://cdn.cboe.com/data/us/options/market_statistics/daily/%s_daily_options"
PC = {  # row -> (OCC series, Cboe ratio name, TradingView's own name)
    "INDEX:CPC": ("lib:occ/options.cboe.pcr", "TOTAL PUT/CALL RATIO", "Total Put/Call Ratio"),
    "USI:PC": ("lib:occ/options.cboe.pcr", "TOTAL PUT/CALL RATIO", "Put/Call Ratio"),
    "USI:PCC": ("lib:occ/options.cboe.pcr", "TOTAL PUT/CALL RATIO", "Put/Call Ratio (equities+indices) - Cboe"),
    "INDEX:CPCI": ("lib:occ/index.cboe.pcr", "INDEX PUT/CALL RATIO", "Index Put/Call Ratio"),
    "USI:PCCI": ("lib:occ/index.cboe.pcr", "INDEX PUT/CALL RATIO", "Put/Call Ratio (indices) - Cboe"),
}
FRED_EIA = ["fred:WCESTUS1", "fred:WGTSTUS1", "fred:WCRFPUS2", "fred:WCRIMUS2", "fred:WCRRIUS2", "fred:WCSSTUS1"]


def get(u, timeout=60):
    with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout) as h:
        return h.read()


def series(sid):
    j = json.loads(get(PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""), timeout=70))
    obs = j.get("obs") or [[x[0], x[4]] for x in (j.get("ohlc") or [])]
    return {str(d)[:10]: v for d, v in obs}


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    for _ in range(45):
        try:
            url = lam.get_function(FunctionName="justhodl-symdir")["Code"]["Location"]
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(url, timeout=120).read()))
            src = next((z.read(n) for n in z.namelist() if n.endswith("free_lanes.py")), b"")
            if re.search(rb'free-lanes\.v2\.(10\.[1-9]|1[1-9])', src):
                print("symdir runs free_lanes 2.10.1+")
                break
        except Exception as ex:  # noqa: BLE001
            print("check failed: %r" % ex)
        time.sleep(60)
    W = __import__("importlib.util").util
    spec = W.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    w = W.module_from_spec(spec)
    spec.loader.exec_module(w)
    picks = json.loads((ROOT / "aws/ops/STAGED/ops_10390_econ_picks.json").read_text())
    with report("ops_10390_wire_named_econ_putcall") as r:
        cboe = {}
        d = date.today()
        tries = 0
        while len(cboe) < 6 and tries < 14:
            d -= timedelta(days=1)
            tries += 1
            if d.weekday() >= 5:
                continue
            try:
                j = json.loads(get(CBOE % d.isoformat()))
                cboe[d.isoformat()] = {x["name"]: float(x["value"]) for x in j.get("ratios") or [] if x.get("value") not in (None, "")}
            except Exception as ex:  # noqa: BLE001
                r.log("Cboe %s: %r" % (d, ex))
        r.kv(cboe_sessions=len(cboe))
        occ = {}
        for sid in sorted({v[0] for v in PC.values()}):
            try:
                occ[sid] = series(sid)
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %r" % (sid, ex))
        good = {}
        for sid in occ:
            name = next(v[1] for v in PC.values() if v[0] == sid)
            cmp = [(dd, occ[sid].get(dd), c.get(name)) for dd, c in sorted(cboe.items())]
            ok = len([x for x in cmp if x[1] is not None and x[2] is not None]) >= 4 and \
                all(abs(a - b) <= 0.015 for _, a, b in cmp if a is not None and b is not None)
            good[sid] = ok
            r.log("%s vs Cboe %s: %s -> %s" % (sid, name, cmp, "AGREE" if ok else "differ"))
        for tid, (sid, name, tvname) in PC.items():
            if good.get(sid):
                picks[tid] = {"kind": "route", "target": sid, "name": tvname,
                              "why": "OCC's daily cleared volume on Cboe Options, puts over calls; agrees with Cboe's own published %s "
                                     "within 0.015 on each of the last %d sessions (ops 10390)" % (name.lower(), len(cboe))}
        for sid in FRED_EIA:
            try:
                s = series(sid)
                ks = sorted(s)
                r.log("%s: %d obs, last %s" % (sid, len(s), [(k, s[k]) for k in ks[-3:]]))
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %r" % (sid, ex))
        r.kv(picks=len(picks))
        tf = pathlib.Path(tempfile.gettempdir()) / "ops_10390_picks.json"
        tf.write_text(json.dumps(picks))
    sys.argv = [sys.argv[0], "--picks", str(tf)]
    w.main()


if __name__ == "__main__":
    main()
