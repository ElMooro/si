"""ops 7990 - IMF monthly series into the alias map, and the live count of watchlist ids that now chart.

1. Wait until justhodl-symdir runs free lanes 1.3 (Description names "IMF monthly").
2. Alias map (data/warm/free-lanes/alias-map.json): drop the IMF DataMapper entries (imf.org/external/datamapper
   answers 403 Access Denied to our servers, so they never chart) and add the 51 IMF monthly or quarterly series
   that ops 7988 found equal to TradingView's latest value (read from api.imf.org, kind "imf").
3. Warm the new ids, then read every map id back through the data proxy /series (the id must echo, no routing,
   at least 8 rows) plus the three watchlist unemployment rows jh-econ-map.js now sends to the right country.
4. Count the ids ops 7984 found truly blank (read the way a watchlist row reads them) that now chart.
"""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
COUNTRY_ROWS = {"ECONOMICS:GEUR": "worldbank:SL.UEM.TOTL.ZS:GE",
                "ECONOMICS:CIUR": "worldbank:SL.UEM.TOTL.ZS:CI",
                "ECONOMICS:SZUR": "worldbank:SL.UEM.TOTL.ZS:SZ"}


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
    with report("ops_7990_alias_map_imf_monthly") as r:
        # ---- 1. deploy gate
        desc = ""
        for _ in range(40):
            desc = lam.get_function_configuration(FunctionName="justhodl-symdir").get("Description") or ""
            if "IMF monthly" in desc:
                break
            time.sleep(30)
        r.kv(symdir_description=desc[:120])
        if "IMF monthly" not in desc:
            r.fail("symdir 1.9.4 not deployed yet")
            return

        # ---- 2. map
        imf = P.unpack(ROOT / "aws/ops/reports/latest/ops_7988_imf_monthly_match.md", "imf")["matches"]
        census = P.unpack(ROOT / "aws/ops/reports/latest/ops_7984_true_watchlist_recount.md", "census")
        blank = {k for k, v in census.items() if v[0] == "none"}
        s3 = boto3.client("s3")
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        amap = cur["map"]
        dropped = sorted(t for t, e in amap.items() if e.get("kind") == "imfdm")
        for t in dropped:
            amap.pop(t)
        added = {}
        for tid, m in sorted(imf.items()):
            if tid in amap:
                continue
            added[tid] = {"kind": "imf", "key": m["key"], "name": m["desc"], "rule": "C",
                          "why": "%s: IMF %s, %s value %s equals TradingView's %s" % (
                              m["desc"], m["key"], m["period"], m["value"], m["tv"])}
        amap.update(added)
        cur.update(map=amap, built_by="ops 7987 + 7989 + 7990",
                   built_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(dropped_imfdm=len(dropped), added_imf=len(added), map_size=len(amap))

        # ---- 3. warm + read back
        time.sleep(660)

        def warm(tid):
            try:
                lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                           Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 240}).encode())
            except Exception:  # noqa: BLE001
                pass
        with ThreadPoolExecutor(max_workers=4) as ex:
            list(ex.map(warm, sorted(added)))
        ok, bad = {}, {}

        def check(tid):
            return (tid,) + tuple(P.chart_accepts(tid)[:2])
        with ThreadPoolExecutor(max_workers=4) as ex:
            for tid, good, why in ex.map(check, sorted(amap)):
                (ok if good else bad)[tid] = why
        for tid in sorted(bad):
            r.log("not charted %s (%s): %s" % (tid, amap[tid].get("kind"), bad[tid]))
        for tid in sorted(added):
            r.log("imf %s %s: %s" % ("charted" if tid in ok else "not charted", tid, ok.get(tid) or bad.get(tid)))
        country = {}
        for tid, sid in COUNTRY_ROWS.items():
            good, why, _src = P.chart_accepts(sid)
            country[tid] = [sid, good, why]
            r.log("country row %s -> %s: %s %s" % (tid, sid, "charted" if good else "NOT charted", why))

        # ---- 4. count
        now_filled = sorted(t for t in ok if t in blank)
        r.kv(map_charted=len(ok), map_not_charted=len(bad), truly_blank_before=len(blank),
             truly_blank_now_charting=len(now_filled), imf_charted=sum(1 for t in added if t in ok))
        A.embed(r, "final", {"charted": ok, "not_charted": bad, "added": added, "dropped": dropped,
                             "now_filled": now_filled, "country": country, "blank_before": len(blank)})
        r.ok("IMF monthly series in the alias map; live count done")


if __name__ == "__main__":
    main()
