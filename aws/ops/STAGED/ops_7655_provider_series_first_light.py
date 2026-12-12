#!/usr/bin/env python3
"""ops 7655 - APPLY ONCE (rerun-safe): provider series first light (files-only providers made chartable).

Khalid, 2026-12-12: "All the data from every provider should be categorized under its own provider ... where I can
easily find it, view it and open it on chart." justhodl-provider-series reads the stored files of providers the library
listed as files only and writes named series (ids lib:<provider>/<id>), served by justhodl-symdir; justhodl-data-library 1.2.0
lists them under their providers.

  A. what is deployed: justhodl-provider-series, justhodl-symdir and justhodl-data-library code is the repository's; schedules exist
  B. build: invoke justhodl-provider-series until nothing is pending
  C. run the data library once; read back data/library/x/index.json and each built provider's page
  D. through the data proxy: /series for a series of each built provider, /symsearch for each provider
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import io
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7655_provider_series_first_light"
BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
DEPLOYED = {
    "justhodl-provider-series": ("lambda_function.py", "ps_core.py", "adapters.py"),
    "justhodl-symdir": ("lambda_function.py", "ps_core.py", "provider_series.py"),
    "justhodl-data-library": ("lambda_function.py", "lib_core.py"),
}
SCHEDULES = ("justhodl-provider-series-daily", "justhodl-data-library-daily")
PINS = ("lib:fhfa-hpi/US_SA", "lib:nyfed-hhdc/P3_TOTAL", "lib:epu/GEPU_CURRENT", "official-yields:au-10y-rba")
DEADLINE_S = 40 * 60


def fetch(url, timeout=60):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops/1.0", "Origin": "https://justhodl.ai"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:400]
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()[:400]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    t_start = time.time()
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

        def invoke(fn, payload=None, done_key=None, field="updated_at"):
            """Start the function without holding a connection (GitHub runners drop idle connections after a few
            minutes) and wait until it rewrites done_key; returns (summary, error, log tail, seconds)."""
            t0 = time.time()
            start = datetime.now(timezone.utc).isoformat()
            lam.invoke(FunctionName=fn, InvocationType="Event", Payload=json.dumps(payload or {}).encode())
            while time.time() - t0 < 930:
                time.sleep(15)
                try:
                    j = get(done_key)
                except Exception:  # noqa: BLE001
                    continue
                if str(j.get(field) or "") > start:
                    return j, None, "", time.time() - t0
            return {}, "no new %s after %.0f s" % (done_key, time.time() - t0), "", time.time() - t0

        r.heading("ops 7653 - EIA series library: deployed, built, listed, served")
        r.section("A. what is deployed")
        for fn, files in DEPLOYED.items():
            differ = list(files)
            for _ in range(40):
                try:
                    info = lam.get_function(FunctionName=fn)
                    with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                        z = zipfile.ZipFile(io.BytesIO(resp.read()))
                    held = set(z.namelist())
                    differ = [n for n in files if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / fn / "source" / n).read_bytes())]
                    cfg = info["Configuration"]
                    if not differ and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                        r.log("%s: code of %s; %s MB, %s s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
                        break
                except lam.exceptions.ResourceNotFoundException:
                    pass
                time.sleep(30)
            if not check(not differ, "%s deployed code is the repository's" % fn if not differ else "%s deployed code differs: %s" % (fn, differ)):
                raise SystemExit(1)
        for name in SCHEDULES:
            try:
                sch = sched.get_schedule(Name=name)
                check(sch.get("State") == "ENABLED", "schedule %s: %s %s" % (name, sch.get("ScheduleExpression"), sch.get("State")))
            except Exception as e:  # noqa: BLE001
                check(False, "schedule %s not found: %s" % (name, str(e)[:200]))

        r.section("B. build")
        runs, last = 0, {}
        while time.time() - t_start < DEADLINE_S - 15 * 60:
            runs += 1
            body, err, tail, secs = invoke("justhodl-provider-series", {"force": runs == 1}, "data/library/x/index.json")
            if err:
                for line in tail.splitlines()[-25:]:
                    r.log("  log: " + line[:300])
                check(False, "run %d failed after %.0f s: %s" % (runs, secs, json.dumps(body)[:800]))
                break
            last = body
            pv = body.get("providers") or {}
            bad = {k: v.get("reason") for k, v in pv.items() if v.get("status") != "built"}
            r.log("run %d: %.0f s; providers built %d of %d; series %s; not built %s" % (runs, secs, len(pv) - len(bad), len(pv), body.get("series"), json.dumps(bad)[:600]))
            break
        check(last and last.get("providers"), "the builder ran and wrote its index")
        ix = get("data/library/x/index.json")
        built = sorted(k for k, v in (ix.get("providers") or {}).items() if v.get("status") == "built")
        for slug, v in sorted((ix.get("providers") or {}).items()):
            r.log("  %-24s %-8s series %-7s stored %-7s shards %-3s categories %s %s" % (slug, v.get("status"), v.get("series"), v.get("stored"), v.get("shards"),
                                                                                     [(c["name"], c["n"]) for c in (v.get("categories") or [])][:5], v.get("reason") or ""))
        r.kv(providers_built=len(built), series=ix.get("series"))
        check(len(built) >= 12, "providers built: %d" % len(built))

        r.section("C. the data library")
        body, err, tail, secs = invoke("justhodl-data-library", None, "data/library/index.json", "generated_at")
        if not check(not err, "library run in %.0f s: %s" % (secs, json.dumps({k: body.get(k) for k in ("generated_at", "totals")})[:600])):
            for line in tail.splitlines()[-25:]:
                r.log("  log: " + line[:300])
        for slug in built:
            try:
                h = get("data/library/p/%s.json" % slug)
            except Exception as e:  # noqa: BLE001
                check(False, "%s page missing: %s" % (slug, str(e)[:100]))
                continue
            n_cat = sum(c["n"] for c in h.get("categories") or [])
            check(h.get("level") == "series" and n_cat >= (ix["providers"][slug].get("series") or 0),
                  "%s: level %s, %s series in %d categories, first %s" % (slug, h.get("level"), n_cat, len(h.get("categories") or []), [x[1] for x in (h.get("featured") or [])[:2]]))
        t = (get("data/library/index.json").get("totals") or {})
        r.kv(providers=t.get("providers"), all_series=t.get("series"), with_series_pages=t.get("with_series_pages"))

        r.section("D. through the data proxy")
        for sid in PINS:
            st, raw = fetch("%s/series?id=%s&t=%d" % (PROXY, urllib.parse.quote(sid), time.time()))
            try:
                d = json.loads(raw)
            except Exception:  # noqa: BLE001
                d = {}
            obs = d.get("obs") or []
            check(st == 200 and len(obs) > 3, "%s: %s, %d points, %s .. %s, name %s, unit %s" % (
                sid, st, len(obs), obs[0] if obs else None, obs[-1] if obs else None, d.get("name"), d.get("unit")) if st == 200 else "%s: %s %s" % (sid, st, raw[:200]))
        for prov, q in (("fhfa-hpi", "texas"), ("nyfed-hhdc", "credit card"), ("lib", "uncertainty"), ("official-yields", "germany")):
            st, raw = fetch("%s/symsearch?q=%s&provider=%s&limit=6" % (PROXY, urllib.parse.quote(q), prov))
            try:
                d = json.loads(raw)
            except Exception:  # noqa: BLE001
                d = {}
            rows = d.get("rows") or []
            check(st == 200 and rows, "search %s %r: %s, %s found, first %s" % (prov, q, st, d.get("total"), [(x.get("id"), x.get("name")) for x in rows[:3]]))
        r.kv(status="RED" if fails else "GREEN", minutes=round((time.time() - t_start) / 60, 1),
             finished=datetime.now(timezone.utc).isoformat()[:19])
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
