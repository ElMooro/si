"""ops 10370 - wire blank ECONOMICS watchlist rows to the free official series ops 10369 matched (IMF central bank
survey / monetary aggregates / labour / production, OECD production, retail and capacity use, Eurostat, FRED).
Khalid 2026-12-20 14:40 UTC: "The economic figures fred and ecb should have".

The picks (ops_10370_econ_picks.json, reviewed by hand from ops 10369) each matched TradingView's current value with
no unit factor or one reviewed factor (thousands of persons, millions of dollars), and most also matched the last
Trading Economics value.  Pass --picks <file> to wire another reviewed batch.  Rows already in the alias map are left
as they are.  Every wired row is read back through JustHodl's series service; a row that does not answer is taken
back out.  Backs up the alias map first.  Needs symdir free_lanes 2.8 (oecdsdmx kind)."""
import json
import pathlib
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def load(name, rel):
    import importlib.util as iu
    s = iu.spec_from_file_location(name, ROOT / rel)
    m = iu.module_from_spec(s)
    s.loader.exec_module(m)
    return m


def series(proxy, tid, need=8):
    req = urllib.request.Request(proxy + "/series?id=" + urllib.parse.quote(tid, safe="") + "&nocache=%d" % time.time(),
                                 headers={"User-Agent": "Mozilla/5.0 (JustHodl ops)"})
    try:
        with urllib.request.urlopen(req, timeout=90) as h:
            d = json.loads(h.read())
    except urllib.error.HTTPError as e:
        return False, "HTTP %s" % e.code
    except Exception as e:  # noqa: BLE001
        return False, type(e).__name__
    rows = d.get("ohlc") or []
    if d.get("id") != tid or d.get("via") or len(rows) < need:
        return False, "id=%s via=%s rows=%d" % (d.get("id"), d.get("via"), len(rows))
    return True, "%d rows %s..%s last %s" % (len(rows), rows[0][0], rows[-1][0], rows[-1][4])


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    P = load("p", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    A = load("e", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3")
    pf = sys.argv[sys.argv.index("--picks") + 1] if "--picks" in sys.argv else "aws/ops/STAGED/ops_10370_econ_picks.json"
    tag = pathlib.Path(pf).stem
    picks = json.loads((ROOT / pf).read_text())

    def warm(tid):
        try:
            res = lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                             Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 120}).encode())
            return json.loads(res["Payload"].read()).get("results", {}).get(tid) or res.get("FunctionError") or "ok"
        except Exception as e:  # noqa: BLE001
            return type(e).__name__

    with report("ops_10370_wire_econ_matches" if tag == "ops_10370_econ_picks" else "ops_10374_rewire_econ_routes" if tag == "ops_10374_econ_picks" else "ops_wire_" + tag) as r:
        cfg = lam.get_function_configuration(FunctionName="justhodl-symdir")
        r.kv(picks_file=tag, picks=len(picks), symdir_modified=cfg.get("LastModified", "")[:19])
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10370-%s.json" % stamp, Body=json.dumps(cur).encode(), ContentType="application/json")
        mp = cur.setdefault("map", {})
        new = {t: e for t, e in picks.items() if t not in mp}
        mp.update(new)
        cur["built_by"] = (cur.get("built_by") or "") + " + 10370"
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(wired=len(new), already_mapped=len(picks) - len(new), alias_size=len(mp))
        probe = sorted(new)[0] if new else None
        t0 = time.time()
        while probe and time.time() - t0 < 12 * 60:                  # symdir rereads the map every 10 minutes
            w = warm(probe)
            ok, msg = series(P.PROXY, probe)
            if ok:
                break
            r.log("waiting: %s / warm %s" % (msg[:100], str(w)[:80]))
            time.sleep(60)
        res, t1 = {}, time.time()
        for tid in sorted(new):
            if time.time() - t1 > 35 * 60:
                r.warn("read-back time cap: %d left unread (kept)" % (len(new) - len(res)))
                break
            w = warm(tid)
            ok, msg = series(P.PROXY, tid)
            res[tid] = {"chart": ok, "msg": msg, "warm": str(w)[:120]}
            r.log("%s %-22s %s | %s" % ("ok   " if ok else "NOCHT", tid, msg[:90], str(w)[:70]))
            time.sleep(0.5)
        drop = [t for t, v in res.items() if not v["chart"]]
        if drop:
            cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
            for t in drop:
                cur.get("map", {}).pop(t, None)
            cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        ok_n = sum(1 for v in res.values() if v["chart"])
        r.kv(read_back=len(res), answering=ok_n, dropped=len(drop))
        A.embed(r, "w70", {"new": new, "res": res, "dropped": drop, "picks_file": tag})
        r.ok("%d of %d wired econ rows answer" % (ok_n, len(new)))


if __name__ == "__main__":
    main()
