"""ops 10334 - wire the watchlist's 11 MULTPL:* rows (S&P 500 CAPE, P/E, earnings, earnings yield, earnings growth)
to Robert Shiller's monthly S&P 500 table (Yale ie_data, the original source multpl.com draws from), read through the
public datasets/s-and-p-500 CSV that justhodl-return-outlook already uses (symdir free_lanes 2.6, kind "shiller").

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones."  ops 7995 found Nasdaq Data Link's MULTPL tables
refuse us (403) and multpl.com refuses connections; Shiller's own file answers.  MULTPL:SP500_PSR_YEAR (price to
sales) is not in Shiller's table and stays unmapped.  Backs up the alias map, writes the entries, waits for
free_lanes 2.6, then warms and reads back each id.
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

    ENTRIES = {
        "MULTPL:SHILLER_PE_RATIO_MONTH": ("cape", "M", 1, "S&P 500 Shiller CAPE ratio, monthly"),
        "MULTPL:SHILLER_PE_RATIO_YEAR": ("cape", "Y", 1, "S&P 500 Shiller CAPE ratio, yearly (January)"),
        "MULTPL:SP500_PE_RATIO_MONTH": ("pe", "M", 1, "S&P 500 P/E ratio, monthly"),
        "MULTPL:SP500_PE_RATIO_YEAR": ("pe", "Y", 1, "S&P 500 P/E ratio, yearly (January)"),
        "MULTPL:SP500_EARNINGS_MONTH": ("earnings", "M", 1, "S&P 500 earnings per share (12 months), monthly"),
        "MULTPL:SP500_EARNINGS_YEAR": ("earnings", "Y", 12, "S&P 500 earnings per share (12 months), yearly (December)"),
        "MULTPL:SP500_EARNINGS_YIELD_MONTH": ("eyield", "M", 1, "S&P 500 earnings yield, monthly"),
        "MULTPL:SP500_EARNINGS_YIELD_YEAR": ("eyield", "Y", 1, "S&P 500 earnings yield, yearly (January)"),
        "MULTPL:SP500_EARNINGS_GROWTH_QUARTER": ("egrowth", "Q", 1, "S&P 500 earnings growth on a year, quarterly"),
        "MULTPL:SP500_EARNINGS_GROWTH_YEAR": ("egrowth", "Y", 12, "S&P 500 earnings growth on a year, yearly (December)"),
        "MULTPL:SP500_REAL_EARNINGS_GROWTH_YEAR": ("real_egrowth", "Y", 12, "S&P 500 real earnings growth on a year, yearly (December)"),
    }
    with report("ops_10334_multpl_shiller_wire") as r:
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10334-%s.json" % stamp,
                      Body=json.dumps(cur).encode(), ContentType="application/json")
        mp = cur.setdefault("map", {})
        new = {}
        for tid, (fld, freq, month, name) in ENTRIES.items():
            e = {"kind": "shiller", "field": fld, "name": name,
                 "why": "Robert Shiller's monthly S&P 500 data (Yale), the source multpl.com draws from (ops 10334)"}
            if freq != "M":
                e["freq"] = freq
            if freq == "Y":
                e["month"] = month
            new[tid] = e
        mp.update(new)
        cur["built_by"] = (cur.get("built_by") or "") + " + 10334"
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(wired=len(new), alias_size=len(mp))

        r.section("wait for free_lanes 2.6 and the map reread")
        t0, live, probe = time.time(), False, "MULTPL:SHILLER_PE_RATIO_MONTH"
        while time.time() - t0 < 35 * 60:
            w = warm(probe)
            ok, msg = series(P.PROXY, probe)
            if ok and "Shiller" in msg:
                live = True
                break
            r.log("waiting: warm=%s series=%s" % (w[0], msg[:120]))
            time.sleep(90)
        r.kv(shiller_live=live, waited_s=int(time.time() - t0))

        r.section("one at a time")
        res = {}
        for tid in sorted(new):
            w = warm(tid)
            ok, msg = series(P.PROXY, tid)
            res[tid] = {"kind": "shiller", "warm": w[0], "chart": ok, "msg": msg}
            time.sleep(2)
        qs = quote(sorted(res))
        for tid in sorted(res):
            q = qs.get(tid) or {}
            res[tid]["quote"] = {"ok": q.get("ok"), "last": q.get("last"), "date": q.get("date") or q.get("asof")}
            r.log("%s %s %-26s %s | quote last=%s" % ("chart" if res[tid]["chart"] else "NOCHT",
                  "quote" if q.get("ok") else "NOQTE", tid, res[tid]["msg"], q.get("last")))
        nc = sum(1 for v in res.values() if v["chart"])
        r.kv(chart=nc, ids=len(new), quote_ok=sum(1 for v in res.values() if v["quote"]["ok"]))
        A.embed(r, "wired", {"new": new, "res": res})
        if nc >= 0.7 * len(new):
            r.ok("%d of %d MULTPL rows chart from Shiller's data" % (nc, len(new)))
        else:
            r.fail("only %d of %d chart" % (nc, len(new)))


if __name__ == "__main__":
    main()
