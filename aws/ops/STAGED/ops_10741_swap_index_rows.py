"""ops 10741 (watchlist task) - second try of ops 10740: the chart service kept its saved one-day answer (6 hours) and the
read-back did not ask past it.  The six Euronext / OMX index rows that still answer with one saved day (five stood on Yahoo's
day-by-day value) or not at all (EURONEXT:ALASG) are pointed at their publishers' own daily history (Nasdaq Global Index Watch,
Euronext; reviewed in ops 10731).  The chart service rereads the reviewed map every 10 minutes, so this waits 11 minutes before it
reads each row back; a row that does not answer with at least 8 days goes back to what it had (backup kept)."""
import importlib.util as iu
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B, KEY = "justhodl-dashboard-live", "data/warm/free-lanes/alias-map.json"
IDS = ["EURONEXT:ALASI", "EURONEXT:BNEW", "OMXBALTIC:B50PI", "OMXBALTIC:B55GI", "OMXBALTIC:OMXB10", "EURONEXT:ALASG"]


def main():
    import boto3
    from ops_report import report
    s = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(s)
    s.loader.exec_module(W)
    P = W.load("p", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    picks = json.loads((ROOT / "aws/ops/STAGED/ops_10731_picks.json").read_text())
    s3 = boto3.client("s3")
    with report("ops_10741_swap_index_rows") as r:
        cur = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        s3.put_object(Bucket=B, Key="data/backups/alias-map-before-10741-%s.json" % stamp, Body=json.dumps(cur).encode(), ContentType="application/json")
        before = {t: cur["map"].get(t) for t in IDS}
        for t in IDS:
            cur["map"][t] = picks[t]
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=B, Key=KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.log("pointed %d rows at the publishers; waiting 11 minutes for the chart service to reread the map" % len(IDS))
        time.sleep(660)
        import urllib.parse
        import urllib.request
        for t in IDS:                                                     # read past the saved answer once; the fresh answer replaces it
            try:
                req = urllib.request.Request(P.PROXY + "/series?id=" + urllib.parse.quote(t, safe="") + "&nocache=1", headers={"User-Agent": "Mozilla/5.0 (JustHodl ops)"})
                with urllib.request.urlopen(req, timeout=120) as h:
                    d = json.loads(h.read())
                r.log("fresh %-20s rows=%d source=%s" % (t, len(d.get("ohlc") or []), str(d.get("source"))[:90]))
            except Exception as e:  # noqa: BLE001
                r.log("fresh %-20s %s" % (t, str(e)[:80]))
        bad = {}
        for t in IDS:
            ok, msg = W.series(P.PROXY, t)
            if not ok:
                time.sleep(20)
                ok, msg = W.series(P.PROXY, t)
            r.log("%s %-20s %s" % ("ok   " if ok else "NOCHT", t, msg[:120]))
            if not ok:
                bad[t] = before[t]
        if bad:
            cur = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
            for t, e in bad.items():
                if e:
                    cur["map"][t] = e
                else:
                    cur["map"].pop(t, None)
            s3.put_object(Bucket=B, Key=KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(rows=len(IDS), answering=len(IDS) - len(bad), put_back=len(bad))
        r.ok("%d of %d answer with the publisher's history" % (len(IDS) - len(bad), len(IDS)))


if __name__ == "__main__":
    main()
