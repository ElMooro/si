#!/usr/bin/env python3
"""ops 15734 - third round of justhodl-national-stats: every-country files (IMF, UN, ILO, Africa, Latin America) and 22 more offices.  Waits for the deploy,
reads the new publishers' whole history, then builds their provider series, the data library and the search library once.  Prints no keys."""
from pathlib import Path
import base64
import gzip
import importlib.util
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
    with report("15734_national_stats_third_round") as r:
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
        slugs = [p["slug"] for p in json.loads((ROOT / "aws/lambdas/justhodl-national-stats/source/ns_plans.json").read_text())["publishers"] if p.get("round") == 3]

        def deployed(want, secs):                                    # the run must use exactly the code in this commit
            t1 = time.time()
            while want:
                for fn, pat in list(want.items()):
                    try:
                        g = lam.get_function(FunctionName=fn)
                        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
                        if g["Configuration"].get("LastUpdateStatus") == "Successful" and all(z.read(f.name) == f.read_bytes() for f in (ROOT / "aws/lambdas" / fn / "source").glob(pat)):
                            want.pop(fn)
                    except Exception as e:  # noqa: BLE001
                        r.log("%s not yet: %s" % (fn, type(e).__name__))
                if want and time.time() - t1 > secs:
                    check(False, "not deployed: %s" % list(want))
                    sys.exit(1)
                if want:
                    time.sleep(20)
        deployed({"justhodl-national-stats": "[ln][as]*.*"}, 2100)
        left = list(slugs)
        for n in range(5):
            t = time.time()
            x = lam.invoke(FunctionName="justhodl-national-stats", LogType="Tail", Payload=json.dumps({"only": left}).encode())
            a = json.loads(x["Payload"].read() or b"{}")
            tail = base64.b64decode(x.get("LogResult") or "").decode("utf-8", "replace")
            r.log(tail[tail.find("REPORT"):][:260])
            st = {p["slug"]: p for p in doc("data/national-stats.json")["publishers"]}
            for k in left:
                p = st.get(k) or {}
                r.log("%s: %s series, %s since 1996, last %s, %ss, %s calls, tables %s failed %s left %s %s" % (k, p.get("series"), p.get("since_1996"), p.get("last"), p.get("seconds"), p.get("calls"), p.get("tables"), p.get("tables_failed"), p.get("tables_left"), (p.get("errors") or [])[:4]))
            r.log("run %d %.0fs %s" % (n + 1, time.time() - t, {k: a.get(k) for k in ("version", "errorMessage")}))
            left = [k for k in left if (st.get(k) or {}).get("tables_left") or (st.get(k) or {}).get("tables_failed") or not (st.get(k) or {}).get("series")]
            if not left:
                break
        d = doc("data/national-stats.json")
        check(all((st.get(k) or {}).get("series") for k in slugs) and d["publishers_live"] >= 66, "%s of %s publishers live, %s countries, %s series, %s observations; left %s" % (d["publishers_live"], d["publishers_planned"], len(d["countries"]), d["series"], d["observations"], left))
        for k in slugs:
            try:
                b = doc("data/warm/natstats/%s/series.json.gz" % k)
            except Exception:  # noqa: BLE001
                continue
            t = [[s["id"], s["name"], s["unit"], s["freq"], s["cat"], len(s["obs"]), s["obs"][0][0], s["obs"][-14:]] for s in b["series"]]
            s3.put_object(Bucket=BUCKET, Key="data/natstats/_dev/tail/%s.json" % k, Body=json.dumps(t, ensure_ascii=False, separators=(",", ":")).encode(), ContentType="application/json", CacheControl="no-store")
        deployed({"justhodl-provider-series": "adapters.py", "justhodl-data-library": "lib_core.py"}, 1500)
        for n in range(10):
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
        check(sum(1 for v in got.values() if v)  >= len(slugs) - 1, "%d of %d new publishers have their series one by one, %d series" % (sum(1 for v in got.values() if v), len(slugs), sum(v or 0 for v in got.values())))
        for fn in ("justhodl-data-library", "justhodl-search-library"):
            t = time.time()
            x = lam.invoke(FunctionName=fn, Payload=b"{}")
            b = x["Payload"].read().decode("utf-8", "replace")
            check(not x.get("FunctionError"), "%s %.0fs %s" % (fn, time.time() - t, b[:500]))
        sys.argv = [sys.argv[0], "--picks", str(ROOT / "aws/ops/STAGED/ops_15738_picks.json")]                 # the rows that waited for these series
        spec = importlib.util.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
        W = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(W)
        r.kv(problems=len(fails))
    try:
        W.main()
    except SystemExit as e:
        if e.code:
            fails.append("wiring %s" % e.code)
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
