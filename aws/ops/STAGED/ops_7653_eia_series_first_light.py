#!/usr/bin/env python3
"""ops 7653 - APPLY ONCE (rerun-safe): EIA series library first light.

Khalid, 2026-12-12: "All the data from every provider should be categorized under its own provider ... where I can
easily find it, view it and open it on chart." justhodl-eia-series turns every fully downloaded EIA v2 route in the
eia-bank into one chartable series per id (eia:<code>), served by justhodl-symdir; justhodl-data-library 1.1.0 lists them.

  A. what is deployed: justhodl-eia-series, justhodl-symdir and justhodl-data-library code is the repository's; schedules exist
  B. build: invoke justhodl-eia-series again and again until nothing is pending (each run keeps its place)
  C. run the data library once; read back data/library/eia/leaves.json and data/library/p/eia.json
  D. through the data proxy: /series for pinned ids (WTI, Brent, Henry Hub, gasoline, crude stocks), /symsearch provider=eia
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
NAME = "ops_7653_eia_series_first_light"
BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
DEPLOYED = {
    "justhodl-eia-series": ("lambda_function.py", "eia_core.py"),
    "justhodl-symdir": ("lambda_function.py", "eia_core.py", "eia_series.py"),
    "justhodl-data-library": ("lambda_function.py", "lib_core.py"),
}
SCHEDULES = ("justhodl-eia-series-daily", "justhodl-data-library-daily")
PINS = ("eia:RWTC", "eia:RBRTE", "eia:RNGWHHD", "eia:EMM_EPMR_PTE_NUS_DPG", "eia:WCESTUS1", "eia:STEO.BREPUUS", "eia:MER.TETCBUS")
DEADLINE_S = 50 * 60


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

        def invoke(fn, payload=None):
            t0 = time.time()
            resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=json.dumps(payload or {}).encode(), LogType="Tail")
            body = json.loads(resp["Payload"].read() or b"{}")
            tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
            return body, resp.get("FunctionError"), tail, time.time() - t0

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

        r.section("B. build every finished EIA route")
        runs, last = 0, {}
        while time.time() - t_start < DEADLINE_S - 16 * 60:
            runs += 1
            body, err, tail, secs = invoke("justhodl-eia-series")
            if err:
                for line in tail.splitlines()[-25:]:
                    r.log("  log: " + line[:300])
                check(False, "run %d failed after %.0f s: %s" % (runs, secs, json.dumps(body)[:800]))
                break
            last = body
            r.log("run %d: %.0f s; built %d (%s); pending %d; routes built %s; series %s" % (
                runs, secs, len(body.get("built") or []), ", ".join((body.get("built") or [])[:6]), len(body.get("pending") or []),
                body.get("routes_built"), body.get("series")))
            if not body.get("pending"):
                break
        check(last and not last.get("pending"), "nothing left pending after %d runs (pending: %s)" % (runs, (last.get("pending") or [])[:10]))

        lv = get("data/library/eia/leaves.json")
        rt = lv.get("routes") or {}
        by = {}
        for route, v in rt.items():
            by.setdefault(v.get("status"), []).append(route)
        r.kv(routes_total=lv.get("routes_total"), routes_built=lv.get("routes_built"), series=lv.get("series"),
             statuses=json.dumps({k: len(v) for k, v in by.items()}))
        for st in sorted(by):
            if st != "built":
                r.log("%s: %s" % (st, ", ".join(sorted(by[st])[:40])))
        cats = {}
        for route, v in rt.items():
            if v.get("status") == "built":
                c = cats.setdefault(v.get("category_name"), [0, 0])
                c[0] += 1
                c[1] += v.get("series") or 0
        for name, (nr, ns) in sorted(cats.items(), key=lambda x: -x[1][1]):
            r.log("  %-46s routes %-4d series %d" % (name, nr, ns))
        check((lv.get("routes_built") or 0) >= 150, "routes built: %s" % lv.get("routes_built"))
        check((lv.get("series") or 0) >= 100_000, "EIA series listed one by one: %s" % lv.get("series"))

        r.section("C. the data library")
        body, err, tail, secs = invoke("justhodl-data-library")
        if not check(not err, "library run in %.0f s: %s" % (secs, json.dumps(body)[:600])):
            for line in tail.splitlines()[-25:]:
                r.log("  log: " + line[:300])
        h = get("data/library/p/eia.json")
        r.kv(level=h.get("level"), series=h.get("series"), categories=len(h.get("categories") or []),
             featured=",".join(x[0] for x in (h.get("featured") or [])[:8]))
        check(h.get("level") == "series", "EIA page is series by series: %s" % h.get("level"))
        check((h.get("featured") or [[None]])[0][0] == "eia:RWTC", "EIA starts with WTI crude")
        n_cat = sum(c["n"] for c in h.get("categories") or [])
        check(n_cat >= (h.get("series") or 0), "categories add up: %s of %s" % (n_cat, h.get("series")))
        for c in (h.get("categories") or [])[:40]:
            r.log("  %-46s %d" % (c["name"], c["n"]))
        missing = []
        for c in h.get("categories") or []:
            try:
                d = get("data/library/p/eia/%s/0.json" % c["id"])
                if not d.get("rows"):
                    missing.append("empty " + c["id"])
            except Exception:  # noqa: BLE001
                missing.append("missing " + c["id"])
        check(not missing, "every EIA category has its first page: %s" % "; ".join(missing[:20]))
        ix = get("data/library/index.json")
        t = ix.get("totals") or {}
        r.kv(providers=t.get("providers"), all_series=t.get("series"))

        r.section("D. through the data proxy")
        for sid in PINS:
            st, raw = fetch("%s/series?id=%s&t=%d" % (PROXY, urllib.parse.quote(sid), time.time()))
            try:
                d = json.loads(raw)
            except Exception:  # noqa: BLE001
                d = {}
            obs = d.get("obs") or d.get("observations") or d.get("data") or []
            lastv = obs[-1] if obs else None
            check(st == 200 and len(obs) > 10, "%s: %s, %d points, %s .. %s, name %s, unit %s" % (
                sid, st, len(obs), obs[0] if obs else None, lastv, d.get("name"), d.get("unit")) if st == 200 else "%s: %s %s" % (sid, st, raw[:200]))
        for q in ("brent", "henry hub", "gasoline retail", "crude oil stocks"):
            st, raw = fetch("%s/symsearch?q=%s&provider=eia&limit=6" % (PROXY, urllib.parse.quote(q)))
            try:
                d = json.loads(raw)
            except Exception:  # noqa: BLE001
                d = {}
            rows = d.get("rows") or d.get("results") or []
            check(st == 200 and rows, "search %r: %s, %s found, first %s" % (q, st, d.get("total"), [x[:2] if isinstance(x, list) else (x.get("id"), x.get("name")) for x in rows[:3]]))
        r.kv(status="RED" if fails else "GREEN", minutes=round((time.time() - t_start) / 60, 1),
             finished=datetime.now(timezone.utc).isoformat()[:19])
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
