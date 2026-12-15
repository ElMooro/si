"""ops 7999 - China indexes (CSI), official 2-year yields and IMF World Economic Outlook figures into the alias map.

1. Wait until justhodl-symdir runs free lanes 1.4 (Description names "official 2Y yields").
2. Alias map: add
   - the 56 SSE index ids whose official index code China Securities Index Co. publishes daily (ops 7997 read
     history from 2005 for each; SSE:000300 matched TradingView's close exactly), kind "csi";
   - TVC:CA02Y and 1-TVC:CA02Y (Bank of Canada 2Y benchmark, 3.14 vs TradingView 3.138), kind "boc";
   - TVC:JP02Y (Japan MOF 2Y JGB yield), kind "mof"; TVC:AU02Y (RBA table F2 2Y, updated weekly), kind "rba";
   - 11 IMF figures whose WEO April 2026 value equals TradingView's at TradingView's own decimals, kind "weo".
3. Warm the new ids, read every new id back through the data proxy /series.
4. Count ops 7984's truly blank ids that now chart, and the spreads whose every leg now charts.
"""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
WEO_GOOD = ["ECONOMICS:AZGDG", "ECONOMICS:BDGDG", "ECONOMICS:CRGDG", "ECONOMICS:DOGDG", "ECONOMICS:EGGDG",
            "ECONOMICS:KWGDG", "ECONOMICS:NZGDG", "ECONOMICS:PAGDG", "ECONOMICS:THGDG", "ECONOMICS:TLGDPYY",
            "ECONOMICS:UZGDG"]
YIELDS = {"TVC:CA02Y": ("boc", "BD.CDN.2YR.DQ.YLD", "Canada 2 Year Government Bonds Yield"),
          "1-TVC:CA02Y": ("boc", "BD.CDN.2YR.DQ.YLD", "Canada 2 Year Government Bonds Yield"),
          "TVC:JP02Y": ("mof", "2Y", "Japan 2 Year Government Bonds Yield"),
          "TVC:AU02Y": ("rba", "FCMYGBAG2D", "Australia 2 Year Government Bonds Yield")}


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
    with report("ops_7999_alias_official_sources") as r:
        desc = ""
        for _ in range(50):
            desc = lam.get_function_configuration(FunctionName="justhodl-symdir").get("Description") or ""
            if "official 2Y yields" in desc:
                break
            time.sleep(30)
        r.kv(symdir_description=desc[:120])
        if "official 2Y yields" not in desc:
            r.fail("symdir 1.9.5 not deployed yet")
            return

        m = P.unpack(ROOT / "aws/ops/reports/latest/ops_7997_csi_weo_yields_match.md", "match")
        census = P.unpack(ROOT / "aws/ops/reports/latest/ops_7984_true_watchlist_recount.md", "census")
        blank = {k for k, v in census.items() if v[0] == "none"}
        s3 = boto3.client("s3")
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-7999.json",
                      Body=json.dumps(cur).encode(), ContentType="application/json")
        amap = cur["map"]
        added = {}
        for tid, c in sorted(m["csi"].items()):
            if c.get("rows", 0) >= 250 and tid.startswith("SSE:") and tid not in amap:
                code = tid.split(":")[1]
                added[tid] = {"kind": "csi", "code": code, "name": c.get("name") or tid, "rule": "code",
                              "why": "same official index code %s, published daily by China Securities Index Co." % code}
        for tid, (kind, series, name) in YIELDS.items():
            if tid not in amap:
                added[tid] = {"kind": kind, "series": series, "name": name, "rule": "official",
                              "why": "the government bond's official 2-year yield from the central bank or finance "
                                     "ministry; TradingView quotes a dealer price, so the last digit can differ"}
        for tid in WEO_GOOD:
            w = m["weo"].get(tid) or {}
            if w.get("flow") and tid not in amap:
                added[tid] = {"kind": "weo", "flow": w["flow"], "iso3": w["iso3"], "ind": w["ind"],
                              "through": w["through"], "name": w.get("name") or tid, "rule": "C",
                              "why": "IMF WEO %s value %s equals TradingView's %s" % (w["hit"][0], w["hit"][1], w["tv"])}
        amap.update(added)
        cur.update(map=amap, built_by="ops 7987 + 7989 + 7990 + 7999",
                   built_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(added=len(added), added_csi=sum(e["kind"] == "csi" for e in added.values()),
             added_yields=sum(e["kind"] in ("boc", "mof", "rba") for e in added.values()),
             added_weo=sum(e["kind"] == "weo" for e in added.values()), map_size=len(amap))

        time.sleep(660)                                    # the lane rereads the map every 10 minutes

        def warm(tid):
            try:
                lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                           Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 240}).encode())
            except Exception:  # noqa: BLE001
                pass
        with ThreadPoolExecutor(max_workers=3) as ex:
            list(ex.map(warm, sorted(added)))
        ok, bad = {}, {}

        def check(tid):
            return (tid,) + tuple(P.chart_accepts(tid)[:2])
        with ThreadPoolExecutor(max_workers=3) as ex:
            for tid, good, why in ex.map(check, sorted(added)):
                (ok if good else bad)[tid] = why
        for tid in sorted(added):
            r.log("%s %-16s %-5s %s" % ("charted" if tid in ok else "NOT    ", tid, added[tid]["kind"], ok.get(tid) or bad.get(tid)))

        # spreads whose legs now all chart
        leg_ok = dict(ok)
        formulas = sorted(t for t in blank if re.search(r"[-+*/()]", t) and not re.match(r"^[A-Z0-9_.!-]+:[A-Z0-9_.!-]+$", t))
        touched = [f for f in formulas if any(n in f.upper() for n in added)]
        spreads = {}
        for f in touched:
            legs = sorted(set(re.findall(r"[A-Z0-9_.!]+:[A-Z0-9_.!]+", f.upper())))
            for lg in legs:
                if lg not in leg_ok:
                    leg_ok[lg] = P.chart_accepts(lg)[0]
            spreads[f] = all(leg_ok[lg] for lg in legs)
            r.log("spread %-30s %s" % (f, "all legs chart" if spreads[f] else "a leg is still blank"))
        now_filled = sorted(t for t in ok if t in blank)
        r.kv(new_charted=len(ok), new_not_charted=len(bad), truly_blank_now_charting=len(now_filled),
             spreads_touched=len(touched), spreads_now_complete=sum(spreads.values()))
        A.embed(r, "final", {"charted": ok, "not_charted": bad, "added": added, "now_filled": now_filled,
                             "spreads": spreads})
        if len(ok) >= 0.9 * len(added):
            r.ok("CSI, official 2Y yields and WEO figures in the alias map, live check done")
        else:
            r.fail("only %d of %d new ids chart" % (len(ok), len(added)))


if __name__ == "__main__":
    main()
