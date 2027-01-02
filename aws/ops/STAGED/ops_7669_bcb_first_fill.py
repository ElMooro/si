#!/usr/bin/env python3
"""ops 7669 - APPLY ONCE (rerun-safe): Banco Central do Brasil first fill, then its series on the library page.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. justhodl-bcb-sgs
1.0.0 (deployed c2efd1dc, daily 12:30 UTC) lists every SGS series that BCB's open data portal names (~3,577) and keeps each
series' whole history. This op:

  A  runs it once (it continues itself until every listed series is held) and watches the catalogue fill
  B  builds provider series "bcb" (lib:bcb/sgs.<code>) once the provider-series lease is free
  C  rebuilds the data library so library.html?p=bcb lists them
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7669_bcb_first_fill"
BUCKET = "justhodl-dashboard-live"
BCB_STATE = "data/warm/bcb/_state.json"
BCB_CAT = "data/warm/bcb/catalog.json.gz"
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
        r.heading("ops 7669 - Brazil's central bank: first fill and library page")
        fails = []

        def check(ok, text):
            r.log(("OK   " if ok else "FAIL ") + text)
            if not ok:
                fails.append(text)

        r.section("A. first fill")
        try:
            st = get(BCB_STATE)
        except Exception:  # noqa: BLE001
            st = {}
        if float(st.get("lease_until") or 0) > time.time():
            r.log("a run already holds the lease until %s: watching it" % st.get("lease_until"))
        else:
            t0 = time.time()
            res = lam.invoke(FunctionName="justhodl-bcb-sgs", InvocationType="RequestResponse", Payload=b"{}")
            out = res["Payload"].read().decode("utf-8", "replace")
            r.log("first run %.0f s, error=%s: %s" % (time.time() - t0, res.get("FunctionError"), out[:900]))
        last = None
        while time.time() - t_start < 40 * 60:
            try:
                cat = get(BCB_CAT)
                st = get(BCB_STATE)
            except Exception as e:  # noqa: BLE001
                r.log("read: %s" % e)
                time.sleep(60)
                continue
            listed, held = cat.get("codes_listed"), cat.get("codes_held")
            errs = sum(1 for v in (cat.get("codes") or {}).values() if v.get("err"))
            line = (listed, held, errs)
            if line != last:
                r.log("%5.0f s: listed %s, held %s, errors %s, lease %s" % (time.time() - t_start, listed, held, errs, st.get("lease_until")))
                last = line
            busy = float(st.get("lease_until") or 0) > time.time() or age(BCB_STATE) < 90
            if not busy and listed and held is not None and held + errs >= listed:
                break
            if not busy and age(BCB_STATE) > 240:
                r.log("no run active for 4 min: stopping the watch")
                break
            time.sleep(45)
        cat = get(BCB_CAT)
        codes = cat.get("codes") or {}
        held = [c for c, v in codes.items() if v.get("n")]
        errs = {}
        for v in codes.values():
            if v.get("err"):
                k = v["err"][:70]
                errs[k] = errs.get(k, 0) + 1
        r.kv(listed=len(codes), held=len(held), packages=cat.get("packages"), points=sum(codes[c].get("n") or 0 for c in held))
        r.log("errors by kind: %s" % sorted(errs.items(), key=lambda x: -x[1])[:12])
        for c in ("433", "189", "11", "1", "432", "4380", "24364"):
            v = codes.get(c) or {}
            r.log("SGS %-6s %-60s n %-6s %s..%s %s %s" % (c, (v.get("title") or "")[:60], v.get("n"), v.get("first"), v.get("last"), v.get("freq"), v.get("err") or ""))
        check(len(held) > 0.6 * max(1, len(codes)), "most listed series are held (%d of %d)" % (len(held), len(codes)))

        r.section("B. provider series bcb")
        while (age(PS_STATE) < 120 or float(get(PS_STATE).get("lease_until") or 0) > time.time()) and time.time() - t_start < DEADLINE_S - 12 * 60:
            time.sleep(20)
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": ["bcb"]}).encode())
        r.log("started provider series for bcb")
        v = {}
        t1 = time.time()
        while time.time() - t_start < DEADLINE_S - 6 * 60:
            time.sleep(30)
            try:
                v = (get(INDEX).get("providers") or {}).get("bcb") or {}
            except Exception:  # noqa: BLE001
                continue
            if v.get("built_at") and str(v.get("built_at")) > datetime.fromtimestamp(t1 - 5, timezone.utc).isoformat() or \
                    (v.get("status") in ("built", "error", "empty", "failed") and age(INDEX) < 120 and time.time() - t1 > 60):
                break
        r.log("bcb: status %s series %s shards %s note %s" % (v.get("status"), v.get("series"), v.get("shards"), v.get("note") or v.get("reason")))
        r.log("categories: %s" % [(c.get("name"), c.get("n")) for c in (v.get("categories") or [])][:30])
        check(v.get("status") == "built" and (v.get("series") or 0) > 0, "bcb built with %s series" % v.get("series"))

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
                p = next((x for x in ix.get("providers") or [] if x.get("slug") == "bcb"), None) if isinstance(ix.get("providers"), list) else \
                    (ix.get("providers") or {}).get("bcb")
                r.log("library bcb entry: %s" % json.dumps(p, default=str)[:600])
                break
        check(ok, "library rebuilt")
        r.kv(failures=len(fails))
    return 0


if __name__ == "__main__":
    sys.exit(main())
