"""ops 10323 - wire more blank watchlist rows to free sources (Khalid 2026-12-18 14:51 UTC: "Make sure to map all
the free ones").

  1. CBOE: rows whose index the series service already reads from Cboe (the reviewed cboeindex catalogue:
     BXN, BXNTU, SISB ... ) get a "route" alias to that series; every other blank CBOE: row is tried against Cboe's
     own public daily history file (cdn-api.cboe.com .../historical/_<SYMBOL>.json) and gets a "cboeq" alias only
     when Cboe answers with 20+ daily closes for exactly that symbol.  CBOE:VXST is the index Cboe renamed VIX9D in
     2017, so it falls back to _VIX9D only when _VXST is gone.  Cboe's put/call ratios are tried for INDEX:CPC,
     INDEX:CPCE, INDEX:CPCI, INDEX:CPCS under the same symbols.
  2. Code that came with symdir free_lanes 2.1 (no map): per-exchange INDEX: breadth codes (ADVN/ADVQ/ADVA ...),
     CRYPTOCAP:TOTALES.D / TOTAL3ESBTC and coin shares (USDC.D, DOGE.D, SHIB.D, CRV.D, MATIC.D) are read back.
  3. Read-only look at Nasdaq's public index history (api.nasdaq.com) for a few blank NASDAQ: rows.

The alias map is backed up under data/backups/ first.  Waits until free_lanes 2.1 answers, then until the lanes
reread their map (10 minutes), warms every new id once through symdir and reads it back (/series and /quote).
"""
import importlib.util
import sys
import json
import pathlib
import re
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
UA = {"User-Agent": "Mozilla/5.0 (JustHodl data check)", "Accept": "application/json"}

CBOE_BLANK = ("AMT1S AMT3M AMT3S AVT5EQTB AVT5SMID BDEA BDEF BXEF BXN BXNTU BXRC BXTW BYC CLLR DJS DUX EFS ESGST IBHY "
              "IDB50N LTACQGN LTACQGT LTQDLXN LTQDLXT LTQDMXN LTQDMXT LTQDSXN LTQDSXT MINERS MXS OET PTLT QSWNXT SET SISB "
              "SISE SISIN SISM SISR SISRE SIST SISUT SISV SKEW SMLCW SNVIVBN SNVIVBT SPRI SRVIX SVRPO TLTPRO UKS VAEEM "
              "VBEEM VRO VX3MA VX3MB VXFWA VXHYG VXST WPEM XSR").split()
CODE_IDS = ["INDEX:ADVN", "INDEX:ADVQ", "INDEX:ADVA", "INDEX:ADDN", "INDEX:ADDQ", "INDEX:ADDA", "INDEX:DECQ",
            "INDEX:UNCQ", "INDEX:HIGQ", "INDEX:LOWN", "INDEX:LOWQ", "INDEX:LOWA", "INDEX:AVVN", "INDEX:AVVQ",
            "INDEX:AVVA", "INDEX:DVCN", "INDEX:DVCQ", "INDEX:DVCA", "INDEX:ADRN", "INDEX:ADRQ",
            "CRYPTOCAP:TOTALES.D", "CRYPTOCAP:TOTAL3ESBTC", "CRYPTOCAP:USDC.D", "CRYPTOCAP:DOGE.D",
            "CRYPTOCAP:SHIB.D", "CRYPTOCAP:CRV.D", "CRYPTOCAP:MATIC.D"]
NASDAQ_TRY = ["NQGEUR", "CRSPMIGT", "KRX", "BKXTR", "NQCRD", "XAI", "OMXI10"]


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def get(url, timeout=55):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
        return r.read()


def cboe_history(sym):
    try:
        j = json.loads(get("https://cdn-api.cboe.com/api/global/delayed_quotes/charts/historical/_%s.json" % sym))
    except Exception as e:  # noqa: BLE001
        return None, "fetch %s" % str(e)[:60]
    if not isinstance(j, dict) or j.get("symbol") != "_" + sym:
        return None, "other symbol"
    rows = []
    for row in j.get("data") or []:
        try:
            c = float(row.get("close"))
        except (TypeError, ValueError, AttributeError):
            continue
        if re.match(r"^\d{4}-\d{2}-\d{2}$", str(row.get("date") or "")) and c == c:
            rows.append((row["date"], c))
    if len(rows) < 20:
        return None, "%d rows" % len(rows)
    rows.sort()
    return {"n": len(rows), "first": rows[0][0], "last": rows[-1][0], "close": rows[-1][1]}, "ok"


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3")
    catalogue = set(json.loads((ROOT / "aws/lambdas/justhodl-symdir/source/cboe-indices.json").read_text())["series"])

    def quote(ids):
        out = {}
        for b in range(0, len(ids), 20):
            part = ids[b:b + 20]
            try:
                d = json.loads(P.http(P.PROXY + "/quote?ids=" + urllib.parse.quote(",".join(part), safe=""), timeout=60))
                out.update(d.get("quotes") or {})
            except Exception as e:  # noqa: BLE001
                for i in part:
                    out[i] = {"ok": False, "error": "fetch %s" % type(e).__name__}
        return out

    with report("ops_10323_cboe_breadth_coins_wire") as r:
        new = {}
        r.section("Cboe")
        for sym in CBOE_BLANK:
            tid = "CBOE:" + sym
            if sym in catalogue:
                new[tid] = {"kind": "route", "target": "cboeindex:" + sym, "rule": "C",
                            "why": "same Cboe index; the series service already reads it from Cboe (reviewed catalogue)"}
                r.log("%-14s route cboeindex:%s" % (tid, sym))
                continue
            info, why = cboe_history(sym)
            used = sym
            if not info and sym == "VXST":
                info, why = cboe_history("VIX9D")
                used = "VIX9D"
            r.log("%-14s %-6s %s %s" % (tid, used, why, json.dumps(info) if info else ""))
            if info:
                new[tid] = {"kind": "cboeq", "symbol": used, "rule": "C",
                            "why": "Cboe's own daily history file for %s%s" % (used, " (Cboe renamed VXST to VIX9D in 2017)" if used != sym else "")}
        for sym in ("CPC", "CPCE", "CPCI", "CPCS"):
            info, why = cboe_history(sym)
            r.log("%-14s %s %s" % ("INDEX:" + sym, why, json.dumps(info) if info else ""))
            if info:
                new["INDEX:" + sym] = {"kind": "cboeq", "symbol": sym, "rule": "C", "why": "Cboe's own daily history file for %s" % sym}

        r.section("Nasdaq index history (read only)")
        for sym in NASDAQ_TRY:
            for url in ("https://api.nasdaq.com/api/quote/%s/historical?assetclass=index&fromdate=2025-12-01&limit=30" % sym,
                        "https://api.nasdaq.com/api/quote/%s/chart?assetclass=index" % sym):
                try:
                    raw = get(url, timeout=30)
                    r.log("%s %s -> %s" % (sym, url.split("/")[-1][:20], raw[:300].decode("utf-8", "replace")))
                except Exception as e:  # noqa: BLE001
                    r.log("%s %s -> %s" % (sym, url.split("/")[-1][:20], str(e)[:80]))

        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10323-%s.json" % stamp,
                      Body=json.dumps(cur).encode(), ContentType="application/json")
        mp = cur.setdefault("map", {})
        have = {k.upper() for k in mp}
        added = {k: v for k, v in new.items() if k.upper() not in have}
        mp.update(added)
        cur["built_by"] = (cur.get("built_by") or "") + " + 10323"
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(alias_added=len(added), alias_already=len(new) - len(added), alias_size=len(mp))

        r.section("wait for free_lanes 2.1, then the map reread")
        t0 = time.time()
        live = False
        while time.time() - t0 < 25 * 60:
            q = quote(["CRYPTOCAP:TOTALES.D"]).get("CRYPTOCAP:TOTALES.D") or {}
            if q.get("ok"):
                live = True
                break
            try:
                lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                           Payload=json.dumps({"mode": "fmp-warm", "ids": ["CRYPTOCAP:TOTALES.D"], "nocache": True, "budget_s": 120}).encode())
            except Exception:  # noqa: BLE001
                pass
            time.sleep(60)
        r.kv(free_lanes_21_live=live, waited_s=int(time.time() - t0))
        rest = 660 - (time.time() - t0)
        if rest > 0:
            time.sleep(rest)

        def warm(tid):
            try:
                lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                           Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 240}).encode())
            except Exception:  # noqa: BLE001
                pass
        ids = sorted(set(added) | set(CODE_IDS))
        with ThreadPoolExecutor(max_workers=3) as ex:
            list(ex.map(warm, ids))
        ok, bad = {}, {}
        with ThreadPoolExecutor(max_workers=3) as ex:
            for tid, res in zip(ids, ex.map(P.chart_accepts, ids)):
                (ok if res[0] else bad)[tid] = res[1]
        qs = quote(ids)
        qok = {i for i in ids if (qs.get(i) or {}).get("ok")}
        for tid in ids:
            q = qs.get(tid) or {}
            r.log("%s %s %-24s last=%s date=%s %s" % ("chart" if tid in ok else "NOCHT", "quote" if tid in qok else "NOQTE",
                  tid, q.get("last"), q.get("date") or q.get("asof"), ok.get(tid) or bad.get(tid)))
        r.kv(ids=len(ids), chart_ok=len(ok), quote_ok=len(qok))
        A.embed(r, "wired", {"added": added, "code_ids": CODE_IDS, "chart_ok": ok, "chart_bad": bad, "quote_ok": sorted(qok),
                             "quotes": {i: qs.get(i) for i in ids}})
        if len(ok) >= 0.7 * max(1, len(ids)):
            r.ok("%d ids checked; %d chart, %d quote" % (len(ids), len(ok), len(qok)))
        else:
            r.fail("only %d of %d ids chart" % (len(ok), len(ids)))


if __name__ == "__main__":
    main()
