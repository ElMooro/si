#!/usr/bin/env python3
"""ops 7679 - APPLY ONCE (rerun-safe): CFTC complete provider page.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart.
  A  provider series cftc (9efa11f7): every Commitments of Traders market of all six reports, each group's long, short,
     net and spread, weekly from the start of each report; run alone because it is the largest
  B  rebuilds the data library
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7679_cftc_provider_page"
BUCKET = "justhodl-dashboard-live"
PS_STATE = "data/warm/provider-series/_state.json"
INDEX = "data/library/x/index.json"
DEADLINE_S = 56 * 60


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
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
        r.heading("ops 7679 - CFTC provider page")
        fails = []

        def check(ok, text):
            r.log(("OK   " if ok else "FAIL ") + text)
            if not ok:
                fails.append(text)

        r.section("A. provider series cftc")
        while (age(PS_STATE) < 120 or float(get(PS_STATE).get("lease_until") or 0) > time.time()) and time.time() - t_start < DEADLINE_S - 25 * 60:
            time.sleep(20)
        t1 = time.time()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": ["cftc"]}).encode())
        since = datetime.fromtimestamp(t1 - 5, timezone.utc).isoformat()
        v = {}
        while time.time() - t1 < 1000:
            time.sleep(30)
            try:
                v = (get(INDEX).get("providers") or {}).get("cftc") or {}
                st = (get(PS_STATE).get("providers") or {}).get("cftc") or {}
            except Exception:  # noqa: BLE001
                continue
            if str(v.get("built_at") or "") > since or (st.get("status") == "error" and str(st.get("checked_at") or "") > since):
                break
        st = (get(PS_STATE).get("providers") or {}).get("cftc") or {}
        r.log("state: %s" % json.dumps({k: st.get(k) for k in ("status", "reason", "series", "shards", "seconds", "built_at")}, default=str))
        r.log("categories: %s" % [(c.get("name"), c.get("n")) for c in (st.get("categories") or [])][:40])
        check(st.get("status") == "built" and str(st.get("built_at") or "") > since and (st.get("series") or 0) > 20000,
              "cftc built with %s series" % st.get("series"))
        try:
            rows = get("data/library/x/cftc/list.json.gz").get("rows") or []
            wti = [x for x in rows if ".067651." in str(x[0])]
            r.log("cftc rows %d; WTI sample %s" % (len(rows), [(x[0], x[5], x[6], x[7]) for x in wti[:6]]))
            check(any(str(x[5] or "") < "2000" for x in wti), "WTI positions reach back before 2000")
        except Exception as e:  # noqa: BLE001
            check(False, "list read: %s" % e)

        r.section("B. data library")
        startc = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
        lam.invoke(FunctionName="justhodl-data-library", InvocationType="Event", Payload=b"{}")
        ok = False
        t2 = time.time()
        while time.time() - t2 < 600 and time.time() - t_start < DEADLINE_S:
            time.sleep(15)
            try:
                ix = get("data/library/index.json")
            except Exception:  # noqa: BLE001
                continue
            if str(ix.get("generated_at") or "")[:19] >= startc[:19]:
                ok = True
                p = next((x for x in ix.get("providers") or [] if x.get("slug") == "cftc"), None)
                r.log("library cftc entry: %s" % json.dumps(p, default=str)[:600])
                break
        check(ok, "library rebuilt")
        r.kv(failures=len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
