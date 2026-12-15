"""ops 7989 - follow-up to ops 7987's alias map.

1. Probe (read-only): why IMF DataMapper figures did not chart from symdir.  Ask DataMapper for one country
   the way the lane does, and look up the IMF's own SDMX service for the World Economic Outlook flow (the
   machine-readable channel IMF offers for the same figures).
2. Re-check the 19 market codes ops 7987 could not confirm because the data proxy's one-month answer held a
   single bar: read three months instead and compare TradingView's close now with the last five closes.
   Confirmed ones are added to the alias map (data/warm/free-lanes/alias-map.json), warmed and read back.
3. Drop two loose unemployment pairs (Lebanon, Guinea-Bissau) whose match was only to two digits.
"""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
DROP = ["ECONOMICS:LBUR", "ECONOMICS:GWUR"]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def status_of(url, headers):
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=40) as h:
            return h.status, h.read()[:600]
    except urllib.error.HTTPError as e:
        return e.code, (e.read() or b"")[:300]
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, b""


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    with report("ops_7989_alias_map_fixups") as r:
        # ---- 1. probe
        lane_ua = {"User-Agent": "Mozilla/5.0 (JustHodl personal research)"}
        for url in ["https://www.imf.org/external/datamapper/api/v1/GGXWDG_NGDP/AFG",
                    "https://www.imf.org/external/datamapper/api/v1/GGXWDG_NGDP",
                    "https://api.imf.org/external/sdmx/2.1/dataflow/IMF.RES/WEO",
                    "https://api.imf.org/external/sdmx/2.1/dataflow/all/WEO/latest"]:
            st, body = status_of(url, lane_ua)
            r.log("probe %s -> %s %s" % (url, st, body[:300].decode("utf-8", "replace").replace("\n", " ")))

        # ---- 2. markets again with three months of bars
        rej = P.unpack(ROOT / "aws/ops/reports/latest/ops_7987_alias_map_build_warm.md", "alias")["rejected"]
        retry = [t for t, why in rej.items() if "gave 1 closes" in why and t in P.MARKETS]
        tv = P.tv_scan(sorted(retry))
        found, still = {}, {}

        def check(tid):
            kind, sym = P.MARKETS[tid]
            row = tv.get(tid)
            if not row or row[0] is None:
                return tid, None, "TradingView gave no close"
            ref = float(row[0])
            try:
                d = json.loads(P.http(P.PROXY + "/yf-ohlc?" + urllib.parse.urlencode(
                    {"symbol": sym, "range": "3mo", "interval": "1d", "nowarehouse": "1"})))
                closes = [float(b["close"]) for b in d.get("bars") or [] if b.get("close") is not None]
            except Exception as e:  # noqa: BLE001
                return tid, None, "fetch %s" % type(e).__name__
            if len(closes) < 5:
                return tid, None, "%s gave %d closes over 3 months" % (sym, len(closes))
            if not any(abs(c - ref) <= 0.0015 * abs(ref) for c in closes[-5:]):
                return tid, None, "%s last %s vs TradingView %s" % (sym, closes[-1], ref)
            return tid, {"kind": kind, "symbol": sym, "name": row[1], "rule": "A",
                         "why": "%s under Yahoo's code %s; close checked against TradingView's (%s) on %s" % (
                             row[1], sym, ref, time.strftime("%Y-%m-%d"))}, None
        with ThreadPoolExecutor(max_workers=6) as ex:
            for tid, e, why in ex.map(check, retry):
                (found.__setitem__(tid, e) if e else still.__setitem__(tid, why))
        r.kv(markets_retried=len(retry), markets_confirmed_now=len(found))
        for t, why in sorted(still.items()):
            r.log("still not confirmed %s: %s" % (t, why))

        # ---- 3. update the map
        s3 = boto3.client("s3")
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        amap = cur["map"]
        dropped = [t for t in DROP if amap.pop(t, None)]
        amap.update(found)
        cur.update(map=amap, built_by="ops 7987 + ops 7989", built_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(dropped=len(dropped), map_size=len(amap))
        ok, bad = {}, {}
        if found:
            time.sleep(660)
            lam = boto3.client("lambda", region_name="us-east-1",
                               config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))

            def warm(tid):
                try:
                    lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                               Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 240}).encode())
                except Exception:  # noqa: BLE001
                    pass
            with ThreadPoolExecutor(max_workers=4) as ex:
                list(ex.map(warm, sorted(found)))
            for tid in sorted(found):
                good, why, src = P.chart_accepts(tid)
                (ok if good else bad)[tid] = why
                r.log("%s %s: %s" % ("charted" if good else "not charted", tid, why))
        r.kv(charted=len(ok), not_charted=len(bad))
        A.embed(r, "fix", {"found": found, "still": still, "charted": ok, "not_charted": bad, "dropped": dropped})
        r.ok("alias map fix-ups done")


if __name__ == "__main__":
    main()
