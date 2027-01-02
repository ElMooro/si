"""ops 10375 - third pass for blank ECONOMICS watchlist rows, then wire what passes.
  gold reserves   IMF International Liquidity "gold at SDR 35 an ounce" (GOLD35P_REVS) is the gold volume: in tonnes
                  it is value / 35 x 31.1034768 / 1e6 (symdir free_lanes 2.8.3 factor 8.886707657142857e-07).
  central banks   euro area national central banks' total assets from the ECB series the system's directory finds
                  for "<country> central bank total assets", in euro millions.
A row is wired only when the series equals TradingView's current value (one of its last three figures) AND the last
Trading Economics value for that period.  Also wires three rows reviewed by hand from ops 10373 (Canada gold 0 t,
Romania business confidence, euro area industrial production m/m).  Same write and read-back as ops 10370."""
import json
import pathlib
import re
import sys
import tempfile
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
F_GOLD = 8.886707657142857e-07
HAND = {
    "ECONOMICS:CAGRES": {"kind": "imfsdmx", "flow": "IL", "ver": "13.0.1", "key": "CAN.GOLD35P_REVS.XDR.M", "scale": F_GOLD,
                         "name": "Canada Gold Reserves", "why": "IMF International Liquidity gold volume; Canada holds none, as TradingView and Trading Economics show (ops 10375)"},
    "ECONOMICS:ROBCOI": {"kind": "oecdsdmx", "flow": "OECD.SDD.STES,DSD_STES@DF_BTS,4.0", "key": "ROU.M.BCICP.PB.C.Y._Z._Z.N",
                         "name": "Romania Business Confidence Index", "why": "OECD composite business confidence for Romania; equals the last Trading Economics value (ops 10375)"},
    "ECONOMICS:EUIPMM": {"kind": "route", "target": "eurostat:STS_INPR_M:M.PRD.B-D.SCA.PCH_PRE.EA20",
                         "name": "Euro Area Industrial Production MoM", "why": "Eurostat euro area industrial production, % change on the month; equals TradingView's (ops 10375)"},
}


def load(name, rel):
    import importlib.util as iu
    s = iu.spec_from_file_location(name, ROOT / rel)
    m = iu.module_from_spec(s)
    s.loader.exec_module(m)
    return m


def main():
    import boto3
    from ops_report import report
    M = load("m69", "aws/ops/STAGED/ops_10369_econ_free_match.py")
    W = load("w70", "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    A = load("e", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    s3 = boto3.client("s3")
    ids = json.loads((ROOT / "aws/ops/STAGED/ops_10367_econ_rows.json").read_text())
    want = [i for i in ids if i.endswith("GRES") or i.endswith("CBBS")]
    picks, notes = dict(HAND), {}
    with report("ops_10375_econ_gold_cbbs") as r:
        prices = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/te-feed.json")["Body"].read()).get("prices") or {}
        body = json.dumps({"symbols": {"tickers": want, "query": {"types": []}}, "columns": ["close", "description"]}).encode()
        tv = {}
        for row in json.loads(M.get("https://scanner.tradingview.com/economics2/scan", data=body, headers={
                "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"})).get("data") or []:
            tv[row["s"]] = row["d"]
        raw = M.get(M.IMF % ("IL", "13.0.1", ".GOLD35P_REVS..M"), headers={"Accept": "application/vnd.sdmx.structurespecificdata+xml;version=2.1"}, timeout=120)
        pairs = re.findall(rb"<Series\b([^>]*)>(.*?)</Series>", raw, re.S)
        gold = {}
        for attrs, inner in pairs:
            a = [(k.decode(), v.decode()) for k, v in re.findall(rb'(\w+)="([^"]*)"', attrs)]
            names = [k for k, _ in a]
            key = ".".join(v for _, v in a[:names.index("FREQUENCY") + 1])
            pts = []
            for o in re.finditer(rb"<Obs\b[^>]*>", inner):
                t = re.search(rb'TIME_PERIOD="([^"]+)"', o.group(0))
                v = re.search(rb'OBS_VALUE="([-0-9.Ee+]+)"', o.group(0))
                if t and v:
                    pts.append((M.period(t.group(1).decode()), float(v.group(1))))
            gold[key] = sorted(pts)
        r.kv(rows=len(want), tv=len(tv), gold_series=len(gold))
        for i in want:
            c = i.split(":")[1]
            tvv, desc = (tv.get(i) or [None, None])[:2]
            te = prices.get(c) or {}
            tev = M.te_full(te)
            iso = M.ISO.get(c[:2])
            cands = []
            if c.endswith("GRES"):
                for key, pts in gold.items():
                    if key.split(".")[0] == iso or (c[:2] == "EU" and key.split(".")[0] in ("U2", "G163", "EA", "EMU")):
                        cands.append(({"kind": "imfsdmx", "flow": "IL", "ver": "13.0.1", "key": key}, [(d, v * F_GOLD) for d, v in pts], F_GOLD))
            else:
                nm = (desc or "").replace(" Central Bank Balance Sheet", "").strip() or c[:2]
                for q in ("%s central bank total assets" % nm, "%s total assets liabilities Eurosystem" % nm):
                    try:
                        d = json.loads(M.get(W_PROXY + "/symsearch?" + urllib.parse.urlencode({"q": q, "limit": 12, "provider": "ecb"}), timeout=40))
                    except Exception:  # noqa: BLE001
                        continue
                    for row in (d.get("rows") or [])[:6]:
                        sid = str(row.get("id") or "")
                        if not sid.startswith("ecb:") or any(sid == x[0].get("target") for x in cands):
                            continue
                        try:
                            pts, _ = fetch_route(M, sid)
                        except Exception:  # noqa: BLE001
                            continue
                        cands.append(({"kind": "route", "target": sid, "title": str(row.get("name") or "")[:100]}, pts, None))
            best = None
            for e, pts, fixed in cands:
                j = M.judge(pts, tvv, te, tev)
                if j and fixed and j[1] != 1:
                    continue
                if j and (best is None or j[0] > best[0]):
                    sc = fixed if fixed else j[1]
                    best = (j[0], dict(e, **({"scale": sc} if sc != 1 else {})), j)
            notes[i] = {"tv": tvv, "te": te, "cands": len(cands), "best": best}
            if best and best[0] >= 5:
                e = {k: v for k, v in best[1].items() if k != "title"}
                e["name"] = desc or c
                e["why"] = "same measure for %s; equals TradingView's value and the last Trading Economics value (ops 10375)" % (desc or c)
                picks[i] = e
            r.log("%s %s tv=%s te=%s cands=%d best=%s" % (i, desc, tvv, te.get("value"), len(cands), json.dumps(best)[:200] if best else None))
        r.kv(picks=len(picks))
        A.embed(r, "n75", notes)
        tf = pathlib.Path(tempfile.gettempdir()) / "ops_10375_picks.json"
        tf.write_text(json.dumps(picks))
    import io
    import zipfile
    lam = boto3.client("lambda", region_name="us-east-1")
    for _ in range(40):                                            # the gold factor needs free_lanes 2.8.3 deployed
        try:
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(lam.get_function(FunctionName="justhodl-symdir")["Code"]["Location"], timeout=120).read()))
            if re.search(rb"free-lanes\.v2\.(8\.[3-9]|9|1[0-9])", next((z.read(n) for n in z.namelist() if n.endswith("free_lanes.py")), b"")):
                break
        except Exception as ex:  # noqa: BLE001
            print("check failed: %r" % ex)
        time.sleep(60)
    sys.argv = [sys.argv[0], "--picks", str(tf)]
    W.main()


W_PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def fetch_route(M, sid):
    d = json.loads(M.get(W_PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""), timeout=70))
    pts = []
    for row in d.get("ohlc") or []:
        try:
            pts.append((str(row[0])[:10], float(row[4])))
        except (IndexError, TypeError, ValueError):
            continue
    if not pts:
        for o in d.get("obs") or []:
            try:
                pts.append((str(o[0])[:10], float(o[1])))
            except (IndexError, TypeError, ValueError):
                continue
    return sorted(pts), d.get("name") or ""


if __name__ == "__main__":
    main()
