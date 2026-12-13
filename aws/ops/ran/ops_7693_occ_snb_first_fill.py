#!/usr/bin/env python3
"""ops 7693 - APPLY ONCE (rerun-safe): first fill of OCC options volume and the Swiss central bank warehouse tables.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart.
  A  justhodl-occ-volume 1.0.0 (a9d81518): every trading day since OCC's first answer, all exchanges
  B  justhodl-snb 1.2.0 (2417c3bf): warehouse cubes under the "." id form; relists the portal and checks the 912
     warehouse ids again (it continues itself through chain_guard)
  C  provider series occ + snb, then the data library
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7693_occ_snb_first_fill"
BUCKET = "justhodl-dashboard-live"
PS_STATE = "data/warm/provider-series/_state.json"
INDEX = "data/library/x/index.json"
DEADLINE_S = 56 * 60
SNB_COMMIT_AT = datetime(2026, 12, 13, 4, 42, tzinfo=timezone.utc)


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
        c = lam.get_function_configuration(FunctionName=fn)
        return datetime.fromisoformat(c["LastModified"].replace("+0000", "+00:00")), c.get("State"), c.get("LastUpdateStatus")

    with report(NAME) as r:
        r.heading("ops 7693 - OCC options volume and Swiss central bank warehouse first fill")
        fails = []

        def check(ok, text):
            r.log(("OK   " if ok else "FAIL ") + text)
            if not ok:
                fails.append(text)

        r.section("A. OCC options volume")
        try:
            r.log("code: %s" % (code_at("justhodl-occ-volume"),))
            occ_ok = False
            for rnd in range(3):
                t0 = time.time()
                lam.invoke(FunctionName="justhodl-occ-volume", InvocationType="Event", Payload=json.dumps({"ignore_lease": rnd > 0}).encode())
                while time.time() - t0 < 900 and mtime("data/occ-volume.json") < t0:
                    time.sleep(20)
                sm = get("data/occ-volume.json")
                r.log("round %d (%.0f s): first %s last %s trading days %s series %s asked %s left %s errors %s latest %s" % (
                    rnd + 1, time.time() - t0, sm.get("first_day"), sm.get("last_day"), sm.get("trading_days"), sm.get("series"),
                    sm.get("asked"), sm.get("left"), list((sm.get("errors") or {}).items())[:5], sm.get("latest")))
                if not sm.get("left"):
                    occ_ok = True
                    break
            sm = get("data/occ-volume.json")
            check((sm.get("trading_days") or 0) > 1000 and (sm.get("series") or 0) > 50,
                  "OCC banked %s trading days from %s, %s series" % (sm.get("trading_days"), sm.get("first_day"), sm.get("series")))
            check(occ_ok, "OCC fill complete (left %s)" % sm.get("left"))
        except Exception as e:  # noqa: BLE001
            check(False, "OCC: %s" % e)

        r.section("B. Swiss central bank 1.2.0")
        try:
            t0 = time.time()
            while time.time() - t_start < 25 * 60:
                at, st, us = code_at("justhodl-snb")
                if at >= SNB_COMMIT_AT and us == "Successful":
                    break
                time.sleep(30)
            r.log("snb code: %s" % (code_at("justhodl-snb"),))
            if code_at("justhodl-snb")[0] >= SNB_COMMIT_AT:
                t1 = time.time()
                lam.invoke(FunctionName="justhodl-snb", InvocationType="Event", Payload=json.dumps({"relist": True, "ignore_lease": True}).encode())
                # chained runs follow; watch the catalogue until the warehouse ids are checked or time runs short
                while time.time() - t_start < DEADLINE_S - 18 * 60:
                    time.sleep(45)
                    try:
                        cat = get("data/warm/snb/catalog.json.gz")
                    except Exception:  # noqa: BLE001
                        continue
                    cubes = cat.get("cubes") or {}
                    wh = sum(1 for m in cubes.values() if m.get("wh"))
                    whs = sum(1 for m in cubes.values() if m.get("wh") and m.get("series"))
                    r.log("%.0f s: cubes %d (warehouse %d, with series %d), pending %d, rejected %d, series held %s" % (
                        time.time() - t1, len(cubes), wh, whs, len(cat.get("pending") or {}), len(cat.get("rejected") or {}), cat.get("series_held")))
                    if not cat.get("pending") and whs and time.time() - t1 > 300:
                        break
                cat = get("data/warm/snb/catalog.json.gz")
                cubes = cat.get("cubes") or {}
                whs = sum(1 for m in cubes.values() if m.get("wh") and m.get("series"))
                rej = cat.get("rejected") or {}
                r.log("rejected sample: %s" % list(rej.items())[:10])
                errs = [(c, m.get("err")) for c, m in cubes.items() if m.get("err")][:10]
                r.log("cube errors sample: %s" % errs)
                check(whs > 100, "SNB warehouse cubes with series: %d; series held %s" % (whs, cat.get("series_held")))
            else:
                check(False, "SNB 1.2.0 not deployed in time")
        except Exception as e:  # noqa: BLE001
            check(False, "SNB: %s" % e)

        r.section("C. provider series occ + snb")
        provs = ["occ", "snb"]
        while (time.time() - mtime(PS_STATE) < 120 or float(get(PS_STATE).get("lease_until") or 0) > time.time()) and time.time() - t_start < DEADLINE_S - 12 * 60:
            time.sleep(20)
        t1 = time.time()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": provs}).encode())
        since = datetime.fromtimestamp(t1 - 5, timezone.utc).isoformat()
        got = {}
        while time.time() - t_start < DEADLINE_S - 6 * 60:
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
            r.log("%s categories: %s" % (p, [(c.get("name"), c.get("n")) for c in (v.get("categories") or [])][:40]))
            check(p in got and v.get("status") == "built" and (v.get("series") or 0) > 0, "%s built with %s series" % (p, v.get("series")))
        try:
            rows = get("data/library/x/occ/list.json.gz").get("rows") or []
            ids = {str(x[0]) for x in rows}
            r.log("occ rows %d sample %s" % (len(rows), sorted(ids)[:12]))
            check(any(i.endswith("options.total.pcr") for i in ids), "OCC lists the market put/call ratio")
        except Exception as e:  # noqa: BLE001
            check(False, "occ list: %s" % e)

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
                r.log("library: %s" % {k: ix.get(k) for k in ("generated_at", "providers_count", "series_count", "total_series") if k in ix})
                for slug in provs:
                    pv = ix.get("providers")
                    p = next((x for x in pv if x.get("slug") == slug), None) if isinstance(pv, list) else (pv or {}).get(slug)
                    r.log("library %s: %s" % (slug, json.dumps(p, default=str)[:400]))
                break
        check(ok, "library rebuilt")
        r.kv(failures=len(fails))
    return 0


if __name__ == "__main__":
    sys.exit(main())
