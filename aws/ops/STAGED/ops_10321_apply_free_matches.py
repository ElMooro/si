"""ops 10321 - wire the reviewed free matches from ops 10318 into the watchlist's free lanes.

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones."  ops 10318 matched blank watchlist ids to free
series whose latest value equals TradingView's own latest value.  A review in the thread kept 113 of 123 and
rejected 10 (a different measure, an annual series that stopped in 2023, one futures contract instead of the
continuous front month, a different market, a EUR total-return variant, an id CSI already serves).  The kept
pairs are listed in ops_10321_accepted.json:

  alias  -> data/warm/free-lanes/alias-map.json (Yahoo spelling of the same instrument, IMF DataMapper /
            World Bank yearly figures, three IMF MFS_IR monthly/quarterly rates from symdir's reviewed catalogue)
  fred   -> data/warm/free-lanes/fred-map.json (FRED's copy of OMX Copenhagen 20, two core HICP rows as FRED's
            own change on a year, Colombia industrial production month on month)
  econ   -> checked here through /quote; written to jh-econ-map.js in the repo by the next commit

Each map is backed up under data/backups/ first.  After the lanes reread their maps (10 minutes) every new id is
warmed once through symdir and read back through the data proxy (/series and the watchlist's /quote).  Also
reads /quote for a few CSI ids (SSE:000300 ...) that chart through /series to see whether the watchlist sees them.
"""
import importlib.util
import sys
import json
import pathlib
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
FRED_KEY = "data/warm/free-lanes/fred-map.json"


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    acc = json.loads((ROOT / "aws/ops/STAGED/ops_10321_accepted.json").read_text())
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3")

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

    with report("ops_10321_apply_free_matches") as r:
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        added = {}
        for key, name in ((P.MAP_KEY, "alias"), (FRED_KEY, "fred")):
            cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=key)["Body"].read())
            s3.put_object(Bucket=P.BUCKET, Key="data/backups/%s-map-before-10321-%s.json" % (name, stamp),
                          Body=json.dumps(cur).encode(), ContentType="application/json")
            mp = cur.setdefault("map", {})
            have = {k.upper() for k in mp}
            new = {k: v for k, v in acc[name].items() if k.upper() not in have}
            mp.update(new)
            cur["built_by"] = (cur.get("built_by") or "") + " + 10321"
            cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            s3.put_object(Bucket=P.BUCKET, Key=key, Body=json.dumps(cur, indent=1).encode(),
                          ContentType="application/json", CacheControl="no-store")
            r.kv(**{name + "_added": len(new), name + "_already": len(acc[name]) - len(new), name + "_size": len(mp)})
            for k, v in new.items():
                added[k] = name
        r.log("added: %s" % sorted(added))

        # econ candidates: does the watchlist's /quote serve the provider id itself?
        r.section("econ map candidates through /quote")
        eq = quote(sorted({v["id"] for v in acc["econ"].values()}))
        econ_ok = {}
        for k, v in sorted(acc["econ"].items()):
            q = eq.get(v["id"]) or {}
            r.log("%-18s %-60s ok=%s last=%s date=%s freq=%s first=%s" % (k, v["id"], q.get("ok"), q.get("last"),
                  q.get("date") or q.get("asof"), q.get("freq"), q.get("first")))
            if q.get("ok"):
                econ_ok[k] = {"id": v["id"], "last": q.get("last"), "date": q.get("date") or q.get("asof"),
                              "freq": q.get("freq"), "first": q.get("first"), "keys": sorted(q)[:30]}

        r.section("warm and read back")
        time.sleep(660)                                     # free lanes reread both maps every 10 minutes

        def warm(tid):
            try:
                lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                           Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 240}).encode())
            except Exception:  # noqa: BLE001
                pass
        ids = sorted(added)
        with ThreadPoolExecutor(max_workers=3) as ex:
            list(ex.map(warm, ids))
        ok, bad = {}, {}
        with ThreadPoolExecutor(max_workers=3) as ex:
            for tid, res in zip(ids, ex.map(P.chart_accepts, ids)):
                (ok if res[0] else bad)[tid] = res[1]
        qs = quote(ids)
        qok = {i for i in ids if (qs.get(i) or {}).get("ok")}
        for tid in ids:
            r.log("%s %s %-20s %-6s %s" % ("chart" if tid in ok else "NOCHT", "quote" if tid in qok else "NOQTE",
                  tid, added[tid], ok.get(tid) or bad.get(tid)))
        r.kv(new_ids=len(ids), chart_ok=len(ok), quote_ok=len(qok))

        r.section("CSI ids through the watchlist quote")
        csi = ["SSE:000300", "SSE:000905", "SSE:000016", "SSE:000852"]
        cq = quote(csi)
        for i in csi:
            r.log("%s %s" % (i, json.dumps(cq.get(i) or {})[:300]))

        A.embed(r, "applied", {"added": added, "chart_ok": ok, "chart_bad": bad, "quote_ok": sorted(qok),
                               "econ_ok": econ_ok, "csi_quote": cq})
        if len(ok) >= 0.85 * max(1, len(ids)):
            r.ok("%d free matches wired; %d chart, %d quote" % (len(ids), len(ok), len(qok)))
        else:
            r.fail("only %d of %d new ids chart" % (len(ok), len(ids)))


if __name__ == "__main__":
    main()
