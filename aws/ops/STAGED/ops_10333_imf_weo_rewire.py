"""ops 10333 - move the watchlist's IMF government-debt ids off IMF DataMapper (which answers 403 to cloud
machines, ops 10326) onto the IMF's own SDMX service, World Economic Outlook, newest edition (symdir free_lanes 2.5
"weo" flow "latest": the lane follows each new WEO and keeps the years up to the edition's year minus one).

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones."  ops 10330 read GGXWDG_NGDP (general government
gross debt, % of GDP) for each id from the April 2026 and October 2025 editions: 28 of 47 equal TradingView's figure
for some reported year (mostly 2025); the others are the same IMF measure for the same country where TradingView
shows another source's figure.  LIUR (unemployment 2.0 vs IMF 3.3), TWCAG and TWIRYY (monthly inflation vs yearly)
are not the same measure: their DataMapper entries are taken out instead.
Backs up the alias map, rewires, waits for free_lanes 2.5 (ECONOMICS:GHGDG answering from the newest edition), then
warms and reads back each id one at a time.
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

    with report("ops_10333_imf_weo_rewire") as r:
        rr = P.unpack(REP / "ops_10330_yahoo_imf_reroute_probe.md", "reroute")
        weo = rr.get("weo") or {}
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10333-%s.json" % stamp,
                      Body=json.dumps(cur).encode(), ContentType="application/json")
        mp = cur.setdefault("map", {})
        new, dropped = {}, []
        for tid, row in sorted(weo.items()):
            e = mp.get(tid) or {}
            if e.get("kind") != "imfdm":
                continue
            if row.get("ind") != "GGXWDG_NGDP":
                dropped.append(tid)
                mp.pop(tid, None)
                continue
            hit = any((t or {}).get("hit_years") for t in (row.get("tries") or {}).values())
            new[tid] = {"kind": "weo", "flow": "latest", "through": "auto", "iso3": row["iso3"], "ind": "GGXWDG_NGDP",
                        "name": e.get("name") or "%s government debt to GDP (IMF WEO)" % row["iso3"],
                        "why": ("IMF WEO general government gross debt %% of GDP; %s (ops 10330)"
                                % ("equal to TradingView's figure for a reported year" if hit else
                                   "same IMF measure, TradingView shows another source's figure"))}
        mp.update(new)
        cur["built_by"] = (cur.get("built_by") or "") + " + 10333"
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(rewired=len(new), equal_to_tv=sum(1 for v in new.values() if "equal" in v["why"]), dropped=len(dropped),
             alias_size=len(mp))
        r.log("dropped: %s" % ", ".join(dropped))

        r.section("wait for free_lanes 2.5 and the map reread")
        t0, live = time.time(), False
        probe = "ECONOMICS:GHGDG" if "ECONOMICS:GHGDG" in new else sorted(new)[0]
        while time.time() - t0 < 35 * 60:
            w = warm(probe)
            ok, msg = series(P.PROXY, probe)
            if ok and "newest" in msg:
                live = True
                break
            r.log("waiting: warm=%s series=%s" % (w[0], msg[:120]))
            time.sleep(90)
        r.kv(weo_latest_live=live, waited_s=int(time.time() - t0))
        yahoo_ids = []

        r.section("one at a time")
        res = {}
        for tid in sorted(new) + yahoo_ids:
            w = warm(tid)
            ok, msg = series(P.PROXY, tid)
            res[tid] = {"kind": "weo", "warm": w[0], "chart": ok, "msg": msg}
            time.sleep(2)
        qs = quote(sorted(res))
        for tid in sorted(res):
            q = qs.get(tid) or {}
            res[tid]["quote"] = {"ok": q.get("ok"), "last": q.get("last"), "date": q.get("date") or q.get("asof")}
            r.log("%s %s %-6s %-18s %s | quote last=%s" % ("chart" if res[tid]["chart"] else "NOCHT",
                  "quote" if q.get("ok") else "NOQTE", res[tid]["kind"], tid, res[tid]["msg"], q.get("last")))
        nc = sum(1 for k, v in res.items() if v["chart"])
        r.kv(chart=nc, ids=len(new), quote_ok=sum(1 for v in res.values() if v["quote"]["ok"]))
        A.embed(r, "wired", {"new": new, "dropped": dropped, "res": res})
        if new and nc >= 0.7 * len(new):
            r.ok("%d of %d IMF government-debt ids chart from the newest WEO" % (nc, len(new)))
        else:
            r.fail("only %d of %d chart" % (nc, len(new)))


if __name__ == "__main__":
    main()
