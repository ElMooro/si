#!/usr/bin/env python3
"""ops 7676 - APPLY ONCE (rerun-safe): SEC 2023-on quarters, FINRA identifier fix, Bank of England full curves, library.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart.
  A  justhodl-sec-midas-agg 1.0.1 (54f87b33) reads the newer MIDAS files whose header sits under a title line: run it until
     every quarter is added (it continues itself)
  B  justhodl-finra-agg 1.0.1 (a2e7eb7d) re-assembles without identifier fields
  C  provider series for boe (f6e187b8: full UK yield curves + IADB names), finra, sec-midas, defillama and deribit (crypto history bank first run 03:35)
  D  rebuilds the data library
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7676_sec_finra_boe_series"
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
        r.heading("ops 7676 - SEC 2023-on, FINRA fix, Bank of England curves, library")
        fails = []

        def check(ok, text):
            r.log(("OK   " if ok else "FAIL ") + text)
            if not ok:
                fails.append(text)

        r.section("A. SEC quarters 2023 on")
        try:
            st = get(M_STATE)
        except Exception:  # noqa: BLE001
            st = {}
        if float(st.get("lease_until") or 0) > time.time():
            r.log("a run already holds the lease until %s: watching it" % st.get("lease_until"))
        else:
            res = lam.invoke(FunctionName="justhodl-sec-midas-agg", InvocationType="Event", Payload=b"{}")
            r.log("started in the background (status %s); a long answer drops the connection, so the state file is watched" % res.get("StatusCode"))
            time.sleep(30)
        last = None
        while time.time() - t_start < 38 * 60:
            try:
                st = get(M_STATE)
            except Exception as e:  # noqa: BLE001
                r.log("read: %s" % e)
                time.sleep(60)
                continue
            done, errs = st.get("done") or {}, st.get("errors") or {}
            line = (len(done), len(errs))
            if line != last:
                r.log("%5.0f s: quarters done %d, errors %s, lease %s" % (time.time() - t_start, len(done), {k: v.get("err") for k, v in errs.items()}, st.get("lease_until")))
                last = line
            busy = float(st.get("lease_until") or 0) > time.time() or age(M_STATE) < 90
            if not busy and age(M_STATE) > 180:
                break
            time.sleep(45)
        st = get(M_STATE)
        done = st.get("done") or {}
        r.log("per quarter (days, columns, groups, seconds): %s" % {k: (v.get("days"), v.get("cols"), v.get("groups"), v.get("s")) for k, v in sorted(done.items())})
        try:
            sm = get(M_SUM)
            r.kv(quarters=sm.get("quarters"), series=sm.get("series"), first=sm.get("first"), last=sm.get("last"))
            r.log("groups: %s" % sm.get("groups"))
            r.log("latest, all securities: %s" % json.dumps(sm.get("latest_all"))[:1500])
        except Exception as e:  # noqa: BLE001
            r.log("summary: %s" % e)
        check(len(done) >= 45, "quarters added: %d" % len(done))

        r.section("B. FINRA re-assemble")
        try:
            fst = {}
            try:
                fst = get("data/warm/finra-agg/_state.json")
            except Exception:  # noqa: BLE001
                pass
            if fst.get("assembled_version") != "1.0.1":
                lam.invoke(FunctionName="justhodl-finra-agg", InvocationType="Event", Payload=json.dumps({"assemble": True, "no_chain": True}).encode())
                tb = time.time()
                while time.time() - tb < 900:
                    time.sleep(20)
                    try:
                        fst = get("data/warm/finra-agg/_state.json")
                    except Exception:  # noqa: BLE001
                        continue
                    if fst.get("assembled_version") == "1.0.1":
                        break
            r.log("finra-agg assembled_version %s" % fst.get("assembled_version"))
            check(fst.get("assembled_version") == "1.0.1", "finra-agg 1.0.1 re-assembled")
        except Exception as e:  # noqa: BLE001
            check(False, "finra-agg: %s" % e)

        r.section("C. provider series boe, finra, sec-midas")
        provs = ["boe", "finra", "sec-midas", "defillama", "deribit"]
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
            rows = get("data/library/x/finra/list.json.gz").get("rows") or []
            check(not any("accountingYearMonth" in str(x[0]) for x in rows), "no FINRA identifier series (%d rows)" % len(rows))
            rows = get("data/library/x/boe/list.json.gz").get("rows") or []
            ids = {str(x[0]) for x in rows}
            r.log("boe sample ids: %s" % sorted(ids)[:12])
            check("lib:boe/nominal.d.spot.10y" in ids and "boe:IUDSOIA" in ids, "boe 10-year gilt daily and SONIA listed (%d rows)" % len(rows))
        except Exception as e:  # noqa: BLE001
            check(False, "list read: %s" % e)

        r.section("D. data library")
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
                for slug in ("boe", "finra", "sec-midas", "defillama", "deribit"):
                    p = next((x for x in ix.get("providers") or [] if x.get("slug") == slug), None) if isinstance(ix.get("providers"), list) else \
                        (ix.get("providers") or {}).get(slug)
                    r.log("library %s entry: %s" % (slug, json.dumps(p, default=str)[:500]))
                break
        check(ok, "library rebuilt")
        r.kv(failures=len(fails))
    return 0


if __name__ == "__main__":
    sys.exit(main())
