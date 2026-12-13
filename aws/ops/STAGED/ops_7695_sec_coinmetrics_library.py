#!/usr/bin/env python3
"""ops 7695 - APPLY ONCE (rerun-safe): SEC's nested-zip quarters, Coin Metrics first fill, full library rebuild.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart.
  A  justhodl-sec-midas-agg 1.0.2 (cedcb27b) reads month zips nested in quarter zips (2012 Q1, 2014 Q1 failed before)
  B  justhodl-coinmetrics 1.0.0 (8b5e9c94, 50235fea) first fill
  C  provider series sec-midas + coinmetrics (adapter needs the provider-series redeploy dispatched after 8b5e9c94)
  D  data library rebuild now that symdir lookups answer again (ops 7694), so the IMF/OECD/BIS lists come back whole
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7695_sec_coinmetrics_library"
BUCKET = "justhodl-dashboard-live"
M_STATE = "data/warm/sec-midas-agg/_state.json"
M_SUM = "data/sec-midas-agg.json"
CM_SUM = "data/coinmetrics.json"
PS_STATE = "data/warm/provider-series/_state.json"
INDEX = "data/library/x/index.json"
DEADLINE_S = 56 * 60
NEED = {"justhodl-sec-midas-agg": datetime(2026, 12, 13, 4, 40, tzinfo=timezone.utc),
        "justhodl-coinmetrics": datetime(2026, 12, 13, 4, 50, tzinfo=timezone.utc),
        "justhodl-provider-series": datetime(2026, 12, 13, 5, 3, tzinfo=timezone.utc)}


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    t_start = time.time()

    def get(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if b[:2] == b"\x1f\x8b":
            b = gzip.decompress(b)
        return json.loads(b)

    def mtime(key):
        try:
            return s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp()
        except Exception:  # noqa: BLE001
            return 0

    def code_at(fn):
        try:
            c = lam.get_function_configuration(FunctionName=fn)
        except Exception as e:  # noqa: BLE001
            return None, str(e)[:80]
        return datetime.fromisoformat(c["LastModified"].replace("+0000", "+00:00")), c.get("LastUpdateStatus")

    def wait_code(fn, limit_s):
        t0 = time.time()
        while time.time() - t0 < limit_s:
            at, us = code_at(fn)
            if at and at >= NEED[fn] and us == "Successful":
                return True
            time.sleep(30)
        return False

    with report(NAME) as r:
        r.heading("ops 7695 - SEC nested quarters, Coin Metrics first fill, library rebuild")
        fails = []

        def check(ok, text):
            r.log(("OK   " if ok else "FAIL ") + text)
            if not ok:
                fails.append(text)

        r.section("A. SEC market structure 1.0.2")
        try:
            r.log("code %s" % (code_at("justhodl-sec-midas-agg"),))
            if wait_code("justhodl-sec-midas-agg", 300):
                st = get(M_STATE)
                if float(st.get("lease_until") or 0) <= time.time():
                    lam.invoke(FunctionName="justhodl-sec-midas-agg", InvocationType="Event", Payload=b"{}")
                    time.sleep(30)
                t0 = time.time()
                while time.time() - t0 < 15 * 60:
                    st = get(M_STATE)
                    if float(st.get("lease_until") or 0) <= time.time() and time.time() - mtime(M_STATE) > 120:
                        break
                    time.sleep(40)
                st = get(M_STATE)
                done, errs = st.get("done") or {}, st.get("errors") or {}
                sm = get(M_SUM)
                r.log("quarters done %d, errors %s; summary quarters %s series %s first %s last %s" % (
                    len(done), {k: (v or {}).get("err") for k, v in errs.items()}, sm.get("quarters"), sm.get("series"), sm.get("first"), sm.get("last")))
                check("2012_q1" in done and "2014_q1" in done, "2012 Q1 and 2014 Q1 read (%d quarters)" % len(done))
            else:
                check(False, "sec-midas-agg 1.0.2 not deployed")
        except Exception as e:  # noqa: BLE001
            check(False, "SEC: %s" % e)

        r.section("B. Coin Metrics first fill")
        try:
            if wait_code("justhodl-coinmetrics", 20 * 60):
                r.log("code %s" % (code_at("justhodl-coinmetrics"),))
                for rnd in range(2):
                    t0 = time.time()
                    lam.invoke(FunctionName="justhodl-coinmetrics", InvocationType="Event", Payload=json.dumps({"ignore_lease": rnd > 0}).encode())
                    while time.time() - t0 < 900 and mtime(CM_SUM) < t0:
                        time.sleep(20)
                    sm = get(CM_SUM)
                    r.log("round %d (%.0f s): %s" % (rnd + 1, time.time() - t0, json.dumps({k: sm.get(k) for k in (
                        "catalogue_assets", "volume_only_left_out", "over_point_cap", "chosen", "filled", "coins", "series", "points",
                        "parts", "fetched_this_run", "left", "errors", "bitcoin_latest")}, default=str)[:1500]))
                    if not sm.get("left"):
                        break
                sm = get(CM_SUM)
                check((sm.get("coins") or 0) >= 20 and (sm.get("series") or 0) >= 200 and not sm.get("left"),
                      "Coin Metrics: %s coins, %s series, %s points, left %s" % (sm.get("coins"), sm.get("series"), sm.get("points"), sm.get("left")))
                check(((sm.get("bitcoin_latest") or {}).get("PriceUSD") or [None])[0] is not None, "bitcoin price present")
            else:
                check(False, "coinmetrics not deployed (%s)" % (code_at("justhodl-coinmetrics"),))
        except Exception as e:  # noqa: BLE001
            check(False, "Coin Metrics: %s" % e)

        r.section("C. provider series sec-midas + coinmetrics")
        provs = ["sec-midas", "coinmetrics"]
        r.log("provider-series code %s; ready %s" % (code_at("justhodl-provider-series"), wait_code("justhodl-provider-series", 10 * 60)))
        while (time.time() - mtime(PS_STATE) < 120 or float(get(PS_STATE).get("lease_until") or 0) > time.time()) and time.time() - t_start < DEADLINE_S - 14 * 60:
            time.sleep(20)
        t1 = time.time()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": provs}).encode())
        since = datetime.fromtimestamp(t1 - 5, timezone.utc).isoformat()
        got = {}
        while time.time() - t_start < DEADLINE_S - 8 * 60:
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
            r.log("%s: status %s series %s shards %s note %s" % (p, v.get("status"), v.get("series"), v.get("shards"), (v.get("note") or v.get("reason") or "")[:300]))
            r.log("%s categories (%d): %s" % (p, len(v.get("categories") or []), [(c.get("name"), c.get("n")) for c in (v.get("categories") or [])][:30]))
            check(p in got and v.get("status") == "built" and (v.get("series") or 0) > 0, "%s built with %s series" % (p, v.get("series")))

        r.section("D. data library")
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
                r.log("library: %s" % json.dumps({k: v for k, v in ix.items() if not isinstance(v, (list, dict))}, default=str)[:800])
                pv = ix.get("providers")
                for slug in ("imf", "oecd", "bis", "census", "cboe", "regionalfed", "cftc", "occ", "snb", "coinmetrics", "sec-midas"):
                    p = next((x for x in pv if x.get("slug") == slug), None) if isinstance(pv, list) else (pv or {}).get(slug)
                    r.log("library %s: %s" % (slug, json.dumps(p, default=str)[:300]))
                break
        check(ok, "library rebuilt")
        r.kv(failures=len(fails))
    return 0


if __name__ == "__main__":
    sys.exit(main())
