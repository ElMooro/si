#!/usr/bin/env python3
"""ops 7673 - APPLY ONCE (rerun-safe): Swiss National Bank first fill, its library page, and Hong Kong's series again.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. justhodl-snb 1.0.0
(8be790a5, daily 10:05 UTC) lists every cube on data.snb.ch and banks its series. provider series 14ed3fd3 reads Hong Kong
files whose lines end in a bare carriage return (hk-data failed in ops 7665's build). This op:

  A  runs justhodl-snb once with a fresh listing (it continues itself) and watches its catalogue; logs what each listing
     call returned, cubes kept, topics, errors
  B  builds provider series "snb" and "hk-data" once the provider-series lease is free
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
NAME = "ops_7673_snb_first_fill"
BUCKET = "justhodl-dashboard-live"
S_STATE = "data/warm/snb/_state.json"
S_CAT = "data/warm/snb/catalog.json.gz"
PS_STATE = "data/warm/provider-series/_state.json"
INDEX = "data/library/x/index.json"
DEADLINE_S = 55 * 60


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
        r.heading("ops 7673 - Swiss National Bank first fill, Hong Kong again")
        fails = []

        def check(ok, text):
            r.log(("OK   " if ok else "FAIL ") + text)
            if not ok:
                fails.append(text)

        r.section("A. first fill")
        try:
            st = get(S_STATE)
        except Exception:  # noqa: BLE001
            st = {}
        if float(st.get("lease_until") or 0) > time.time():
            r.log("a run already holds the lease: watching it")
        else:
            t0 = time.time()
            res = lam.invoke(FunctionName="justhodl-snb", InvocationType="RequestResponse", Payload=json.dumps({"relist": True}).encode())
            out = res["Payload"].read().decode("utf-8", "replace")
            r.log("first run %.0f s, error=%s: %s" % (time.time() - t0, res.get("FunctionError"), out[:1500]))
        try:
            cat = get(S_CAT)
            r.log("listing calls (path, HTTP, bytes, ids): %s" % json.dumps((cat.get("listing") or {}).get("tried"))[:1500])
            lst = cat.get("listing") or {}
            r.log("listing found %s (warehouse %s), new %s; pending %d, rejected %d" % (lst.get("found"), lst.get("warehouse_found"), lst.get("new"),
                  len(cat.get("pending") or {}), len(cat.get("rejected") or {})))
        except Exception as e:  # noqa: BLE001
            r.log("catalog: %s" % e)
        last = None
        while time.time() - t_start < 30 * 60:
            try:
                st, cat = get(S_STATE), get(S_CAT)
            except Exception as e:  # noqa: BLE001
                r.log("read: %s" % e)
                time.sleep(45)
                continue
            line = (cat.get("cubes_held"), st.get("left"), len(cat.get("pending") or {}))
            if line != last:
                r.log("%5.0f s: cubes %d, held %s, series %s, left %s, pending %d" % (time.time() - t_start, len(cat.get("cubes") or {}),
                      cat.get("cubes_held"), cat.get("series_held"), st.get("left"), len(cat.get("pending") or {})))
                last = line
            busy = float(st.get("lease_until") or 0) > time.time() or age(S_STATE) < 90
            if not busy and age(S_STATE) > 150:
                break
            time.sleep(40)
        cat = get(S_CAT)
        cubes = cat.get("cubes") or {}
        topics = {}
        for c, m in cubes.items():
            topics.setdefault(m.get("topic") or "(none)", []).append(c)
        r.log("topics (%d): %s" % (len(topics), json.dumps({k: len(v) for k, v in sorted(topics.items())})[:1500]))
        r.log("sample: %s" % json.dumps({c: [m.get("title"), m.get("series"), m.get("first"), m.get("last")] for c, m in list(sorted(cubes.items()))[:25]})[:2500])
        r.log("errors: %s" % json.dumps({c: m.get("err") for c, m in cubes.items() if m.get("err")})[:1500])
        r.log("warehouse cubes kept %d; rejected sample %s" % (sum(1 for m in cubes.values() if m.get("wh")),
              json.dumps(dict(list((cat.get("rejected") or {}).items())[:20]))))
        r.kv(cubes=len(cubes), held=cat.get("cubes_held"), series=cat.get("series_held"))
        check((cat.get("cubes_held") or 0) >= 10, "SNB cubes held: %s" % cat.get("cubes_held"))

        r.section("B. provider series snb, hk-data")
        while (age(PS_STATE) < 120 or float(get(PS_STATE).get("lease_until") or 0) > time.time()) and time.time() - t_start < DEADLINE_S - 12 * 60:
            time.sleep(20)
        t1 = time.time()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": ["snb", "hk-data"]}).encode())
        r.log("started provider series for snb, hk-data")
        got = {}
        while time.time() - t_start < DEADLINE_S - 6 * 60:
            time.sleep(30)
            try:
                pv = get(INDEX).get("providers") or {}
            except Exception:  # noqa: BLE001
                continue
            stamp = datetime.fromtimestamp(t1 - 5, timezone.utc).isoformat()
            got = {k: pv.get(k) or {} for k in ("snb", "hk-data")}
            if all(str(v.get("built_at") or v.get("at") or "") > stamp or (v.get("status") == "error" and age(INDEX) < 90 and time.time() - t1 > 90)
                   for v in got.values()):
                break
        for k, v in got.items():
            r.log("%s: status %s series %s note %s" % (k, v.get("status"), v.get("series"), (v.get("note") or v.get("reason") or "")[:300]))
            r.log("%s categories: %s" % (k, [(c.get("name"), c.get("n")) for c in (v.get("categories") or [])][:30]))
        check((got.get("snb") or {}).get("status") == "built", "snb built with %s series" % (got.get("snb") or {}).get("series"))
        check((got.get("hk-data") or {}).get("status") == "built", "hk-data built with %s series" % (got.get("hk-data") or {}).get("series"))

        r.section("C. data library")
        startc = datetime.now(timezone.utc).isoformat()
        lam.invoke(FunctionName="justhodl-data-library", InvocationType="Event", Payload=b"{}")
        ok = False
        t2 = time.time()
        while time.time() - t2 < 600 and time.time() - t_start < DEADLINE_S + 120:
            time.sleep(15)
            try:
                ix = get("data/library/index.json")
            except Exception:  # noqa: BLE001
                continue
            if str(ix.get("generated_at") or "") > startc:
                ok = True
                for slug in ("snb", "hk-data", "census-us", "fed-board"):
                    p = next((x for x in ix.get("providers") or [] if x.get("slug") == slug), None)
                    r.log("library %s: %s" % (slug, json.dumps(p, default=str)[:400]))
                break
        check(ok, "library rebuilt")
        r.kv(failures=len(fails))
    return 0


if __name__ == "__main__":
    sys.exit(main())
