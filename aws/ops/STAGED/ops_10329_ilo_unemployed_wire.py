"""ops 10329 - wire seven ILO unemployed-persons series into the watchlist's free lanes (symdir free_lanes 2.3 "ilo").

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones."  ops 10325 found ILO's own monthly / quarterly
unemployed persons (thousands) equal to TradingView's figure for these countries; reviewed in the thread:
  kept    ARUP (Q), CLUP (M), CYUP (M), MXUP (M), PRUP (M), SGUP (Q), MUUP (Q; TradingView and ILO both stop at 2024 Q4)
  left    ISUP (13.0 vs 13.3 thousand) and SIUP (42.0 vs 42.439): rounded or another count, not the same figure;
          JPUP and NZUP go through OECD in ops 10324.
Backs up the alias map, adds the entries, waits for free_lanes 2.3 to be live (ECONOMICS:CLUP answering), then warms
each id one at a time and reads it back through /series (HTTP status kept) and the watchlist's /quote.
"""
import importlib.util
import json
import pathlib
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))

WHY = "ILO's own unemployed persons series for the same country; value equal to TradingView's (ops 10325, reviewed)"
NEW = {
    "ECONOMICS:ARUP": ("UNE_TUNE_SEX_AGE_NB_Q", "ARG", "Argentina"),
    "ECONOMICS:CLUP": ("UNE_TUNE_SEX_AGE_NB_M", "CHL", "Chile"),
    "ECONOMICS:CYUP": ("UNE_TUNE_SEX_AGE_NB_M", "CYP", "Cyprus"),
    "ECONOMICS:MXUP": ("UNE_TUNE_SEX_AGE_NB_M", "MEX", "Mexico"),
    "ECONOMICS:PRUP": ("UNE_TUNE_SEX_AGE_NB_M", "PRI", "Puerto Rico"),
    "ECONOMICS:SGUP": ("UNE_TUNE_SEX_AGE_NB_Q", "SGP", "Singapore"),
    "ECONOMICS:MUUP": ("UNE_TUNE_SEX_AGE_NB_Q", "MUS", "Mauritius"),
}


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def series(proxy, tid):
    req = urllib.request.Request(proxy + "/series?id=" + urllib.parse.quote(tid, safe=""),
                                 headers={"User-Agent": "Mozilla/5.0 (JustHodl ops)"})
    try:
        with urllib.request.urlopen(req, timeout=90) as h:
            d = json.loads(h.read())
    except urllib.error.HTTPError as e:
        return False, "HTTP %s %s" % (e.code, (e.read() or b"")[:120].decode("utf-8", "replace"))
    except Exception as e:  # noqa: BLE001
        return False, "%s" % type(e).__name__
    rows = d.get("ohlc") or []
    if d.get("id") != tid or d.get("via") or len(rows) < 8:
        return False, "id=%s via=%s rows=%d" % (d.get("id"), d.get("via"), len(rows))
    return True, "%d rows to %s, last %s (%s)" % (len(rows), rows[-1][0], rows[-1][4], d.get("source"))


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3")

    def warm(tid):
        try:
            res = lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                             Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 120}).encode())
            return res.get("FunctionError") or "ok", res["Payload"].read()[:200].decode("utf-8", "replace")
        except Exception as e:  # noqa: BLE001
            return type(e).__name__, str(e)[:200]

    def quote(ids):
        try:
            return json.loads(P.http(P.PROXY + "/quote?ids=" + urllib.parse.quote(",".join(ids), safe=""),
                                     timeout=60)).get("quotes") or {}
        except Exception as e:  # noqa: BLE001
            return {i: {"ok": False, "error": type(e).__name__} for i in ids}

    with report("ops_10329_ilo_unemployed_wire") as r:
        new = {k: {"kind": "ilo", "indicator": ind, "ref_area": iso, "sex": "SEX_T", "classif1": "AGE_YTHADULT_YGE15",
                   "scale": 1000, "name": "%s unemployed persons (ILO)" % c, "why": WHY}
               for k, (ind, iso, c) in NEW.items()}
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10329-%s.json" % stamp,
                      Body=json.dumps(cur).encode(), ContentType="application/json")
        mp = cur.setdefault("map", {})
        have = {k.upper() for k in mp}
        added = {k: v for k, v in new.items() if k.upper() not in have}
        mp.update(added)
        cur["built_by"] = (cur.get("built_by") or "") + " + 10329"
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(alias_added=len(added), alias_already=len(new) - len(added), alias_size=len(mp))

        r.section("wait for free_lanes 2.3 and the map reread")
        t0, live = time.time(), False
        while time.time() - t0 < 35 * 60:
            w = warm("ECONOMICS:CLUP")
            ok, msg = series(P.PROXY, "ECONOMICS:CLUP")
            if ok and "ILO" in msg:
                live = True
                break
            r.log("waiting: warm=%s series=%s" % (w[0], msg[:120]))
            time.sleep(90)
        r.kv(free_lanes_23_live=live, waited_s=int(time.time() - t0))

        r.section("one at a time")
        res = {}
        for tid in sorted(new):
            w = warm(tid)
            ok, msg = series(P.PROXY, tid)
            res[tid] = {"warm": w[0], "chart": ok, "msg": msg}
            time.sleep(2)
        qs = quote(sorted(new))
        for tid in sorted(new):
            q = qs.get(tid) or {}
            res[tid]["quote"] = {"ok": q.get("ok"), "last": q.get("last"), "date": q.get("date") or q.get("asof")}
            r.log("%s %s %-16s warm=%s %s | quote last=%s" % ("chart" if res[tid]["chart"] else "NOCHT",
                  "quote" if q.get("ok") else "NOQTE", tid, res[tid]["warm"], res[tid]["msg"], q.get("last")))
        n = sum(1 for v in res.values() if v["chart"])
        r.kv(ids=len(res), chart_ok=n, quote_ok=sum(1 for v in res.values() if v["quote"]["ok"]))
        A.embed(r, "wired", {"added": added, "res": res})
        if n >= 0.7 * len(res):
            r.ok("%d ILO unemployed-persons ids wired; %d chart" % (len(res), n))
        else:
            r.fail("only %d of %d chart" % (n, len(res)))


if __name__ == "__main__":
    main()
