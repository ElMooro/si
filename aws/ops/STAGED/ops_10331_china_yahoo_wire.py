"""ops 10331 - wire the blank Shanghai / Shenzhen index ids to their index owners' own daily files, and recheck
the Yahoo-kind aliases after free_lanes 2.4 (Yahoo's one-bar "max" answer now falls back to 10 years).

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones."  ops 10327 found, for every blank SSE: id,
China Securities Index Co.'s own index-perf file under the same official six-character code (TradingView's
SSE:000300 = CSI 3990.70 both sides), and for six SZSE: 399xxx ids, CNI (Shenzhen Securities Information)'s own
daily file under the same code (CSI has none for them).  The code is the index's official identity at its owner,
so the owner's file is the same index.
Backs up the alias map, adds csi + cni entries, waits for the cni kind to be live (SZSE:399296 answering from
CNI), then warms and reads back each id one at a time through /series and the watchlist's /quote, and does the
same for the Yahoo ids ops 10326 found stuck at one bar.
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
REP = ROOT / "aws" / "ops" / "reports" / "latest"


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
        out = {}
        for i in range(0, len(ids), 25):
            part = ids[i:i + 25]
            try:
                out.update(json.loads(P.http(P.PROXY + "/quote?ids=" + urllib.parse.quote(",".join(part), safe=""),
                                             timeout=60)).get("quotes") or {})
            except Exception as e:  # noqa: BLE001
                out.update({x: {"ok": False, "error": type(e).__name__} for x in part})
        return out

    with report("ops_10331_china_yahoo_wire") as r:
        china = P.unpack(REP / "ops_10327_china_index_probe.md", "china")["res"]
        diag = P.unpack(REP / "ops_10326_alias_fetch_diag.md", "diag")
        new = {}
        for tid, row in sorted(china.items()):
            code = tid.split(":", 1)[1]
            csi, cni = row.get("csi") or {}, row.get("cni") or {}
            if (csi.get("n") or 0) >= 200 and csi.get("last") and str(csi["last"][0]) >= "20261201":
                new[tid] = {"kind": "csi", "code": code, "name": "CSI index %s" % code,
                            "why": "same official index code at its owner China Securities Index Co. (ops 10327; "
                                   "TradingView SSE:000300 = CSI 3990.70)"}
            elif (cni.get("n") or 0) >= 200 and cni.get("last") and str(cni["last"][0]) >= "20261201":
                new[tid] = {"kind": "cni", "code": code, "name": "CNI index %s" % code,
                            "why": "same official index code at its owner CNI / Shenzhen Securities Information (ops 10327)"}
        yahoo_ids = sorted(k for k, v in diag.items() if v.get("kind") == "yahoo")
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10331-%s.json" % stamp,
                      Body=json.dumps(cur).encode(), ContentType="application/json")
        mp = cur.setdefault("map", {})
        have = {k.upper() for k in mp}
        added = {k: v for k, v in new.items() if k.upper() not in have}
        mp.update(added)
        cur["built_by"] = (cur.get("built_by") or "") + " + 10331"
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(china_candidates=len(new), csi=sum(1 for v in new.values() if v["kind"] == "csi"),
             cni=sum(1 for v in new.values() if v["kind"] == "cni"), alias_added=len(added), alias_size=len(mp),
             yahoo_recheck=len(yahoo_ids))

        r.section("wait for the cni kind (free_lanes 2.4) and the map reread")
        t0, live = time.time(), False
        probe = "SZSE:399296" if "SZSE:399296" in new else sorted(new)[0]
        while time.time() - t0 < 35 * 60:
            w = warm(probe)
            ok, msg = series(P.PROXY, probe)
            if ok and ("CNI" in msg or "CSI" in msg):
                live = True
                break
            r.log("waiting: warm=%s series=%s" % (w[0], msg[:120]))
            time.sleep(90)
        r.kv(cni_live=live, waited_s=int(time.time() - t0))

        r.section("one at a time")
        res = {}
        for tid in sorted(new) + yahoo_ids:
            w = warm(tid)
            ok, msg = series(P.PROXY, tid)
            res[tid] = {"kind": (new.get(tid) or {}).get("kind") or "yahoo", "warm": w[0], "chart": ok, "msg": msg}
            time.sleep(2)
        qs = quote(sorted(res))
        for tid in sorted(res):
            q = qs.get(tid) or {}
            res[tid]["quote"] = {"ok": q.get("ok"), "last": q.get("last"), "date": q.get("date") or q.get("asof")}
            r.log("%s %s %-6s %-18s %s | quote last=%s" % ("chart" if res[tid]["chart"] else "NOCHT",
                  "quote" if q.get("ok") else "NOQTE", res[tid]["kind"], tid, res[tid]["msg"], q.get("last")))
        nc = sum(1 for k, v in res.items() if v["chart"] and k in new)
        ny = sum(1 for k, v in res.items() if v["chart"] and k not in new)
        r.kv(china_chart=nc, china_ids=len(new), yahoo_chart=ny, yahoo_ids=len(yahoo_ids),
             quote_ok=sum(1 for v in res.values() if v["quote"]["ok"]))
        A.embed(r, "wired", {"added": added, "res": res})
        if new and nc >= 0.7 * len(new):
            r.ok("%d of %d China index ids chart; %d of %d Yahoo ids chart" % (nc, len(new), ny, len(yahoo_ids)))
        else:
            r.fail("China: only %d of %d chart" % (nc, len(new)))


if __name__ == "__main__":
    main()
