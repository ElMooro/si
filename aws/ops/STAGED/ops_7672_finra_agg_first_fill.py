#!/usr/bin/env python3
"""ops 7672 - APPLY ONCE (rerun-safe): FINRA market-wide series first fill, its library page, then FINRA's refresh.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. justhodl-finra-agg
1.0.0 (2d799f3e, daily 13:25 UTC) adds FINRA's banked per-issue rows into market-wide series. This op:

  A  runs it once on the banked files (it continues itself until every dataset is added) and watches it
  B  builds provider series "finra" (lib:finra/<dataset>.<group>.<measure>) once the provider-series lease is free
  C  rebuilds the data library so library.html?p=finra lists them
  D  starts justhodl-finra-full 1.1.0 (keyless, resumable) to refresh the banked files, stale since August, unless a run
     already holds its lease; logs its state a few minutes later. The aggregator's daily run picks up refreshed files.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7672_finra_agg_first_fill"
BUCKET = "justhodl-dashboard-live"
M_STATE = "data/warm/finra-agg/_state.json"
M_SUM = "data/finra-agg.json"
F_STATE = "data/warm/finra-full/_state/state.json"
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
        r.heading("ops 7672 - FINRA market-wide series: first fill, library page, refresh")
        fails = []

        def check(ok, text):
            r.log(("OK   " if ok else "FAIL ") + text)
            if not ok:
                fails.append(text)

        r.section("A. first fill")
        try:
            st = get(M_STATE)
        except Exception:  # noqa: BLE001
            st = {}
        if float(st.get("lease_until") or 0) > time.time():
            r.log("a run already holds the lease until %s: watching it" % st.get("lease_until"))
        else:
            t0 = time.time()
            res = lam.invoke(FunctionName="justhodl-finra-agg", InvocationType="RequestResponse", Payload=b"{}")
            out = res["Payload"].read().decode("utf-8", "replace")
            r.log("first run %.0f s, error=%s: %s" % (time.time() - t0, res.get("FunctionError"), out[:1200]))
        last = None
        while time.time() - t_start < 30 * 60:
            try:
                st = get(M_STATE)
            except Exception as e:  # noqa: BLE001
                r.log("read: %s" % e)
                time.sleep(60)
                continue
            done, errs = st.get("done") or {}, st.get("errors") or {}
            line = (len(done), len(errs))
            if line != last:
                r.log("%5.0f s: datasets done %d, errors %s, lease %s" % (time.time() - t_start, len(done), {k: v.get("err") for k, v in errs.items()}, st.get("lease_until")))
                last = line
            busy = float(st.get("lease_until") or 0) > time.time() or age(M_STATE) < 90
            if not busy and age(M_STATE) > 180:
                break
            time.sleep(45)
        st = get(M_STATE)
        done = st.get("done") or {}
        r.log("per dataset (rows, bad, groups, seconds, source date): %s" % {k: (v.get("rows"), v.get("bad"), v.get("groups"), v.get("s"), v.get("source_at")) for k, v in sorted(done.items())})
        try:
            sm = get(M_SUM)
            r.kv(series=sm.get("series"))
            r.log("datasets: %s" % json.dumps(sm.get("datasets"))[:1500])
            r.log("latest: %s" % json.dumps(sm.get("latest"))[:2500])
        except Exception as e:  # noqa: BLE001
            r.log("summary: %s" % e)
        check(len(done) >= 4, "datasets added: %d" % len(done))

        r.section("B. provider series finra")
        while (age(PS_STATE) < 120 or float(get(PS_STATE).get("lease_until") or 0) > time.time()) and time.time() - t_start < DEADLINE_S - 12 * 60:
            time.sleep(20)
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": ["finra"]}).encode())
        r.log("started provider series for finra")
        v = {}
        t1 = time.time()
        while time.time() - t_start < DEADLINE_S - 6 * 60:
            time.sleep(30)
            try:
                v = (get(INDEX).get("providers") or {}).get("finra") or {}
            except Exception:  # noqa: BLE001
                continue
            if v.get("built_at") and str(v.get("built_at")) > datetime.fromtimestamp(t1 - 5, timezone.utc).isoformat() or \
                    (v.get("status") in ("built", "error", "empty", "failed") and age(INDEX) < 120 and time.time() - t1 > 60):
                break
        r.log("finra: status %s series %s shards %s note %s" % (v.get("status"), v.get("series"), v.get("shards"), v.get("note") or v.get("reason")))
        r.log("categories: %s" % [(c.get("name"), c.get("n")) for c in (v.get("categories") or [])][:30])
        check(v.get("status") == "built" and (v.get("series") or 0) > 0, "finra built with %s series" % v.get("series"))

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
                p = next((x for x in ix.get("providers") or [] if x.get("slug") == "finra"), None) if isinstance(ix.get("providers"), list) else \
                    (ix.get("providers") or {}).get("finra")
                r.log("library finra entry: %s" % json.dumps(p, default=str)[:600])
                break
        check(ok, "library rebuilt")

        r.section("D. FINRA refresh")
        try:
            fs = get(F_STATE)
        except Exception:  # noqa: BLE001
            fs = {}
        if float(fs.get("lease_until") or 0) > time.time():
            r.log("a finra-full run holds the lease until %s; not starting another" % fs.get("lease_until"))
        else:
            lam.invoke(FunctionName="justhodl-finra-full", InvocationType="Event", Payload=b"{}")
            r.log("started justhodl-finra-full")
        for _ in range(4):
            time.sleep(45)
            try:
                fs = get(F_STATE)
            except Exception:  # noqa: BLE001
                continue
            r.log("finra-full: version %s phase %s queue %s resume %s failures %s auth_fix %s" % (
                fs.get("version"), fs.get("phase"), (fs.get("queue") or [])[:8], {k: (v.get("off"), v.get("rows")) for k, v in (fs.get("resume") or {}).items()},
                {k: str(v)[:80] for k, v in list((fs.get("failures") or {}).items())[:8]}, fs.get("auth_fix")))
            if time.time() - t_start > DEADLINE_S + 3 * 60:
                break
        r.log("have: %s" % {k: (v.get("rows"), v.get("at")) for k, v in (fs.get("have") or {}).items()})
        r.kv(failures=len(fails))
    return 0


if __name__ == "__main__":
    sys.exit(main())
