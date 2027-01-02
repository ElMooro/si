#!/usr/bin/env python3
"""ops 7678 - APPLY ONCE (rerun-safe): New York Fed complete provider page.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart.
  A  justhodl-nyfed-markets-full (411bfc5e) stores the NY Fed's all-series primary dealer CSV (since 1998) + catalog
  B  provider series nyfed (a1f76013): dealer series, reference rates with percentiles, repo/RRP, MBS and Treasury
     operations, liquidity swaps, SOMA; regional Fed banks (a867e662): each bank's FRED-hosted and site series
  C  rebuilds the data library
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7678_nyfed_provider_page"
BUCKET = "justhodl-dashboard-live"
M_STATE = "data/warm/sec-midas-agg/_state.json"
M_SUM = "data/sec-midas-agg.json"
PS_STATE = "data/warm/provider-series/_state.json"
INDEX = "data/library/x/index.json"
DEADLINE_S = 56 * 60


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    t_start = time.time()

    def get(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if key.endswith(".gz"):
            b = gzip.decompress(b)
        return json.loads(b)

    def age(key):
        try:
            return time.time() - s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp()
        except Exception:  # noqa: BLE001
            return 1e9

    with report(NAME) as r:
        r.heading("ops 7678 - New York Fed provider page")
        fails = []

        def check(ok, text):
            r.log(("OK   " if ok else "FAIL ") + text)
            if not ok:
                fails.append(text)

        r.section("A. NY Fed fetch (all dealer series CSV + catalog)")
        t0 = time.time()
        try:
            lam.invoke(FunctionName="justhodl-nyfed-markets-full", InvocationType="Event", Payload=b"{}")
            while time.time() - t0 < 660 and age("data/warm/nyfed-markets/pd-all.csv.gz") > 3600:
                time.sleep(20)
            time.sleep(20)
            r.log("nyfed-markets-full watched %.0f s" % (time.time() - t0))
        except Exception as e:  # noqa: BLE001
            r.log("invoke: %s" % e)
        hs = get("data/warm/nyfed-markets/hist-state.json")
        pa = (hs.get("families") or {}).get("pd_all") or {}
        r.log("pd_all: %s" % pa)
        check(pa.get("ok") and age("data/warm/nyfed-markets/pd-all.csv.gz") < 3600, "dealer CSV stored (%s bytes, catalog %s)" % (pa.get("bytes"), pa.get("catalog")))

        r.section("B. provider series nyfed")
        provs = ["atlantafed", "chicagofed", "clevelandfed", "nyfed", "regionalfed"]
        while (age(PS_STATE) < 120 or float(get(PS_STATE).get("lease_until") or 0) > time.time()) and time.time() - t_start < DEADLINE_S - 12 * 60:
            time.sleep(20)
        t1 = time.time()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": provs}).encode())
        r.log("started provider series for %s" % provs)
        since = datetime.fromtimestamp(t1 - 5, timezone.utc).isoformat()
        got = {}
        while time.time() - t_start < DEADLINE_S - 7 * 60:
            time.sleep(30)
            try:
                pv = get(INDEX).get("providers") or {}
            except Exception:  # noqa: BLE001
                continue
            for p in provs:
                v = pv.get(p) or {}
                if str(v.get("built_at") or "") > since or (v.get("status") in ("error", "failed", "empty") and time.time() - t1 > 90):
                    got[p] = v
            if len(got) == len(provs):
                break
        for p in provs:
            v = got.get(p) or (get(INDEX).get("providers") or {}).get(p) or {}
            r.log("%s: status %s series %s ext %s shards %s note %s" % (p, v.get("status"), v.get("series"), v.get("ext"), v.get("shards"), (v.get("note") or v.get("reason") or "")[:300]))
            r.log("%s categories: %s" % (p, [(c.get("name"), c.get("n")) for c in (v.get("categories") or [])][:30]))
            check(p in got and v.get("status") == "built" and (v.get("series") or 0) > 0, "%s rebuilt with %s series" % (p, v.get("series")))
        try:
            rows = get("data/library/x/nyfed/list.json.gz").get("rows") or []
            ids = {str(x[0]) for x in rows}
            r.log("nyfed rows %d; sample %s" % (len(rows), sorted(ids)[:10]))
            check(len(rows) > 1500 and "nyfed:sofr" in ids and "lib:nyfed/soma.total" in ids and any(i.startswith("lib:nyfed/pd.") for i in ids),
                  "nyfed lists dealer series, SOMA and the old SOFR id (%d rows)" % len(rows))
        except Exception as e:  # noqa: BLE001
            check(False, "list read: %s" % e)

        try:
            rows = get("data/library/x/clevelandfed/list.json.gz").get("rows") or []
            ids = {str(x[0]) for x in rows}
            check("fred:EXPINF10YR" in ids and "fred:MEDCPIM158SFRBCLE" in ids and not any("RECPROUSM156N" in i for i in ids),
                  "Cleveland lists its own series and no St. Louis data (%d rows)" % len(rows))
            rows = get("data/library/x/regionalfed/list.json.gz").get("rows") or []
            r.log("regionalfed rows %d, categories %d" % (len(rows), len({x[8] for x in rows})))
            check(len(rows) > 2500, "regional Fed page lists %d series" % len(rows))
        except Exception as e:  # noqa: BLE001
            check(False, "regional list read: %s" % e)

        r.section("C. data library")
        startc = datetime.now(timezone.utc).isoformat()
        lam.invoke(FunctionName="justhodl-data-library", InvocationType="Event", Payload=b"{}")
        ok = False
        t2 = time.time()
        while time.time() - t2 < 600 and time.time() - t_start < DEADLINE_S:
            time.sleep(15)
            try:
                ix = get("data/library/index.json")
            except Exception:  # noqa: BLE001
                continue
            if str(ix.get("generated_at") or "") > startc:
                ok = True
                for slug in ("nyfed", "atlantafed", "clevelandfed", "chicagofed", "regionalfed"):
                    p = next((x for x in ix.get("providers") or [] if x.get("slug") == slug), None) if isinstance(ix.get("providers"), list) else \
                        (ix.get("providers") or {}).get(slug)
                    r.log("library %s entry: %s" % (slug, json.dumps(p, default=str)[:500]))
                break
        check(ok, "library rebuilt")
        r.kv(failures=len(fails))
    return 0


if __name__ == "__main__":
    sys.exit(main())
