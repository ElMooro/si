"""ops 15733 - dry run of justhodl-national-stats' readers on the runner: every publisher, nothing banked for the site.
Writes only development files under data/natstats/_dev/run/ (a summary, and each publisher's series without most dates)."""
import gzip
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import boto3

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "aws/lambdas/justhodl-national-stats/source"))
sys.path.insert(0, os.path.join(ROOT, "aws/ops"))
from ops_report import report  # noqa: E402
import ns_build as B  # noqa: E402
import ns_read as R  # noqa: E402

REDO = "ns-saudi ns-qatar ns-bahrain ns-latin-america ns-kazakhstan ns-macau ns-germany-bundesbank ns-new-zealand ns-africa ns-morocco ns-hong-kong-hkma ns-indonesia ns-uzbekistan ns-imf-money ns-imf-gdp ns-ilo".split()
s3 = boto3.client("s3", region_name="us-east-1")
ONLY = [x for x in os.environ.get("NS_ONLY", "").split(",") if x]


def put(key, doc):
    s3.put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/run/" + key, Body=json.dumps(doc, ensure_ascii=False, separators=(",", ":")).encode(), ContentType="application/json", CacheControl="no-store")


def one(p, deadline):
    t0 = time.time()
    net = R.Net(gap=p["gap"], deadline=deadline)
    got, log = [], []
    for e in p["reads"]:
        t = time.time()
        try:
            rows = R.READ[e["k"]](net, dict(e, home=p.get("home")))
            got += rows
            log.append([e["t"].split("/")[-1], len(rows), round(time.time() - t, 1)])
        except Exception as ex:
            log.append([e["t"].split("/")[-1], "ERR %s %s" % (type(ex).__name__, str(ex)[:150]), round(time.time() - t, 1)])
        if time.time() > deadline - 20:
            break
    doc, st = B.merge({}, got, p)
    thin = [[s["id"], s["name"], s["unit"], s["freq"], s["cat"], len(s["obs"]), s["obs"][0][0], s["obs"][-1][0], [o[1] for o in s["obs"][-14:]]] for s in doc["series"]]
    raw = len(gzip.compress(json.dumps(doc).encode()))
    put(p["slug"] + ".json", {"log": log, "stat": st, "series": thin, "gz": raw, "seconds": round(time.time() - t0), "calls": net.calls})
    return p["slug"], st, log, raw, round(time.time() - t0), net.calls


with report("15733_national_stats_dry_run") as r:
    r.heading("ops 15733 national stats dry run")
    pl = [p for p in B.plans() if (p["slug"] in ONLY if ONLY else p["slug"] in REDO)]
    end = time.time() + 11 * 60
    with ThreadPoolExecutor(9) as ex:
        for f in as_completed([ex.submit(one, p, end) for p in pl]):
            try:
                slug, st, log, raw, sec, calls = f.result()
                bad = [x for x in log if isinstance(x[1], str) or not x[1]]
                r.log("%s: %d series, %d since 1996, %d dates, last %s, gz %d KB, %ds, %d calls, %d of %d tables bad" % (slug, st["series"], st["since_1996"], st["observations"], st["last"], raw // 1024, sec, calls, len(bad), len(log)))
                for b in bad[:6]:
                    r.log("    %s: %s" % (b[0], b[1]))
            except Exception as e:
                r.warn("publisher failed: %s %s" % (type(e).__name__, str(e)[:200]))
    r.ok("dry run finished")
