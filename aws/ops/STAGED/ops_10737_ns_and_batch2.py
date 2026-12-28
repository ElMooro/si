#!/usr/bin/env python3
"""ops 10737 (watchlist task, colored leads) - waits for the deploy of national-stats 1.2.6 (new publisher: the UK Insolvency Service's
monthly company insolvency table, 2000 on) and symdir free-lanes 2.14.4 (OKX reader; publisher whole histories go before a saved
one-day answer), reads the publisher, builds its provider series and the libraries, then wires the second batch: the ten Euronext /
OMX index rows (the five that stood on Yahoo's day-by-day value are taken off first and put back if they do not answer), OKX's
CVX price, world GDP growth (World Bank) and UK company insolvencies.  Prints no keys."""
from pathlib import Path
import gzip
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
T0 = time.time()


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    with report("ops_10737_ns_and_batch2") as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok
        s3 = boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=905, retries={"max_attempts": 0}))

        def doc(k):
            b = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        slugs = ["ns-uk-insolvency"]
        want = {"justhodl-national-stats": "ns_*", "justhodl-provider-series": "adapters.py", "justhodl-data-library": "lib_core.py", "justhodl-symdir": "free_lanes.py"}
        while want and time.time() - T0 < 1100:                      # the run must use exactly the code in this commit
            for fn, pat in list(want.items()):
                try:
                    g = lam.get_function(FunctionName=fn)
                    z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
                    if g["Configuration"].get("LastUpdateStatus") == "Successful" and all(z.read(f.name) == f.read_bytes() for f in (ROOT / "aws/lambdas" / fn / "source").glob(pat)):
                        want.pop(fn)
                except Exception as e:  # noqa: BLE001
                    r.log("%s not yet: %s" % (fn, type(e).__name__))
            if want:
                time.sleep(20)
        if not check(not want, "deployed: %s" % (list(want) or "all four")):
            sys.exit(1)
        left = list(slugs)
        for n in range(4):
            t = time.time()
            a = json.loads(lam.invoke(FunctionName="justhodl-national-stats", Payload=json.dumps({"only": left}).encode())["Payload"].read() or b"{}")
            st = {p["slug"]: p for p in doc("data/national-stats.json")["publishers"]}
            for k in left:
                p = st.get(k) or {}
                r.log("%s: %s series, %s since 1996, last %s, %ss, %s calls, tables %s failed %s left %s %s" % (k, p.get("series"), p.get("since_1996"), p.get("last"), p.get("seconds"), p.get("calls"), p.get("tables"), p.get("tables_failed"), p.get("tables_left"), (p.get("errors") or [])[:4]))
            r.log("run %d %.0fs %s" % (n + 1, time.time() - t, {k: a.get(k) for k in ("version", "errorMessage")}))
            left = [k for k in left if (st.get(k) or {}).get("tables_left") or (st.get(k) or {}).get("tables_failed") or not (st.get(k) or {}).get("series")]
            if not left:
                break
        d = doc("data/national-stats.json")
        check(not left, "%s of %s publishers live, %s countries, %s series, %s observations; left %s" % (d["publishers_live"], d["publishers_planned"], len(d["countries"]), d["series"], d["observations"], left))
        for k in slugs:
            try:
                b = doc("data/warm/natstats/%s/series.json.gz" % k)
            except Exception:  # noqa: BLE001
                continue
            t = [[s["id"], s["name"], s["unit"], s["freq"], s["cat"], len(s["obs"]), s["obs"][0][0], s["obs"][-27:]] for s in b["series"]]
            s3.put_object(Bucket=BUCKET, Key="data/natstats/_dev/tail/%s.json" % k, Body=json.dumps(t, ensure_ascii=False, separators=(",", ":")).encode(), ContentType="application/json", CacheControl="no-store")
        for n in range(6):
            t = time.time()
            a = json.loads(lam.invoke(FunctionName="justhodl-provider-series", Payload=json.dumps({"providers": slugs, "no_chain": True}).encode())["Payload"].read() or b"{}")
            r.log("provider series %.0fs: built %s failed %s pending %s %s" % (time.time() - t, len(a.get("built") or []), a.get("failed"), a.get("pending"), {k: a[k] for k in ("skipped", "errorMessage") if k in a}))
            if a.get("skipped"):
                time.sleep(60)
            elif not a.get("pending"):
                break
        ix = doc("data/library/x/index.json")["providers"]
        got = {k: (ix.get(k) or {}).get("series") for k in slugs}
        r.log(json.dumps({k: [(ix.get(k) or {}).get("status"), v, (ix.get(k) or {}).get("reason")] for k, v in got.items()})[:3000])
        check(sum(1 for v in got.values() if v) >= 1, "%d of %d new publishers have their series one by one, %d series" % (sum(1 for v in got.values() if v), len(slugs), sum(v or 0 for v in got.values())))
        for fn in ("justhodl-data-library", "justhodl-search-library"):
            t = time.time()
            x = lam.invoke(FunctionName=fn, Payload=b"{}")
            b = x["Payload"].read().decode("utf-8", "replace")
            check(not x.get("FunctionError"), "%s %.0fs %s" % (fn, time.time() - t, b[:500]))
        try:
            tail = doc("data/natstats/_dev/tail/ns-uk-insolvency.json")
            for row in tail:
                r.log("TAIL %s %s n=%s from %s last %s" % (row[0], row[1][:60], row[5], row[6], row[7][-3:]))
        except Exception as e:  # noqa: BLE001
            r.log("no tail: %r" % e)
        r.kv(problems=len(fails))
    rewire()
    sys.exit(1 if fails else 0)


OLD = ["EURONEXT:ALASI", "EURONEXT:BNEW", "OMXBALTIC:B50PI", "OMXBALTIC:B55GI", "OMXBALTIC:OMXB10"]


def rewire():
    import importlib.util as iu
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")
    key = "data/warm/free-lanes/alias-map.json"
    cur = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    s3.put_object(Bucket=BUCKET, Key="data/backups/alias-map-before-10737-%s.json" % stamp, Body=json.dumps(cur).encode(), ContentType="application/json")
    kept = {t: cur["map"].pop(t) for t in OLD if t in cur["map"] and (cur["map"][t] or {}).get("kind") == "yahoo"}
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(spec)
    spec.loader.exec_module(W)
    picks = json.loads((ROOT / "aws/ops/STAGED/ops_10737_picks.json").read_text())
    try:                                                                  # UK insolvencies go in only when the publisher's last month equals TradingView's
        b = s3.get_object(Bucket=BUCKET, Key="data/warm/natstats/ns-uk-insolvency/series.json.gz")["Body"].read()
        bank = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        ob = next(x["obs"] for x in bank["series"] if x["id"] == "company.total_ew_sa")
        same = abs(float(ob[-1][1]) - 1882.0) < 0.5
        print("GBBR check: last %s, TradingView 1882 -> %s" % (ob[-1], same))
    except Exception as e:  # noqa: BLE001
        same = False
        print("GBBR check failed: %r" % e)
    if not same:
        picks.pop("ECONOMICS:GBBR", None)
    run = Path("/tmp/ops_10737_picks.json")
    run.write_text(json.dumps(picks))
    sys.argv = [sys.argv[0], "--picks", str(run)]
    try:
        W.main()
    except SystemExit:
        pass
    with report("ops_10737_restore") as r:
        cur = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
        back = {t: e for t, e in kept.items() if t not in cur["map"]}
        cur["map"].update(back)
        if back:
            s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(yahoo_taken_off=len(kept), yahoo_restored=len(back))
        r.ok("restored %s" % sorted(back))


if __name__ == "__main__":
    main()
