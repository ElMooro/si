#!/usr/bin/env python3
"""ops 7656 - APPLY ONCE (rerun-safe): EIA builder 1.1.0 finishes every downloaded EIA dataset.

Khalid, 2026-12-12: "All the data from every provider should be categorized under its own provider ... where I can
easily find it, view it and open it on chart." justhodl-eia-series 1.1.0 holds a lease (one run at a time),
rebuilds the code map from every built route, and continues big routes in a fresh run (chain_guard self-continuation).

  A. what is deployed: justhodl-eia-series code is the repository's
  B. wait for any older run to finish (state untouched for 2 minutes), start one run, then follow it through its continuations
  C. run the data library once; the EIA page counts
  D. through the data proxy: EIA series by code and by route, search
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
NAME = "ops_7656_eia_finish_every_dataset"
BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
DEPLOYED = {"justhodl-eia-series": ("lambda_function.py", "eia_core.py")}
STATE = "data/warm/eia-series/_state.json"
PINS = ("eia:RWTC", "eia:PET.RWTC.D", "eia:NG.RNGWHHD.D", "eia:ELEC.PRICE.US-RES.M", "eia:STEO.PAPR_WORLD.M")
DEADLINE_S = 55 * 60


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
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=120, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

        def age(key):
            return time.time() - s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp()

        r.heading("ops 7656 - EIA builder finishes every downloaded EIA dataset")
        r.section("A. what is deployed")
        for fn, files in DEPLOYED.items():
            differ = list(files)
            for _ in range(40):
                info = lam.get_function(FunctionName=fn)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                differ = [n for n in files if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / fn / "source" / n).read_bytes())]
                cfg = info["Configuration"]
                if not differ and "chain_guard.py" in held and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("%s: code of %s; %s MB, %s s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
                    break
                time.sleep(30)
            if not check(not differ, "%s deployed code is the repository's (with chain_guard)" % fn if not differ else "%s deployed code differs: %s" % (fn, differ)):
                raise SystemExit(1)

        r.section("B. build")
        while age(STATE) < 120 and time.time() - t_start < 20 * 60:
            time.sleep(20)
        st = get(STATE)
        r.log("state quiet for %.0f s; lease_until %s" % (age(STATE), st.get("lease_until")))
        before = sum(1 for v in st["routes"].values() if v.get("status") == "built")
        lam.invoke(FunctionName="justhodl-eia-series", InvocationType="Event", Payload=json.dumps({"codes": True}).encode())
        last_change, last_sig, lv = time.time(), None, {}
        while time.time() - t_start < DEADLINE_S - 14 * 60:
            time.sleep(60)
            try:
                lv = get("data/library/eia/leaves.json")
                st = get(STATE)
            except Exception:  # noqa: BLE001
                continue
            rt = lv.get("routes") or {}
            todo = {k: (st["routes"].get(k) or {}).get("reason") for k, v in rt.items() if v.get("status") in ("building", None) or ((st["routes"].get(k) or {}).get("status") == "building")}
            sig = (lv.get("routes_built"), json.dumps(st["routes"], sort_keys=True)[-4000:])
            if sig != last_sig:
                last_sig, last_change = sig, time.time()
            r.log("%5.0f s: routes built %s of %s, series %s, left to build %d %s, lease %s" % (
                time.time() - t_start, lv.get("routes_built"), lv.get("routes_total"), lv.get("series"), len(todo), json.dumps(todo)[:300], st.get("lease_until")))
            pending = [k for k, v in st["routes"].items() if v.get("status") in ("building",)]
            if not pending and float(st.get("lease_until") or 0) == 0 and lv.get("routes_built", 0) >= before and age(STATE) > 90:
                break
            if time.time() - last_change > 20 * 60:
                check(False, "no progress for 20 minutes")
                break
        from collections import Counter
        c = Counter((st["routes"].get(k) or {}).get("status") for k in (lv.get("routes") or {}))
        r.kv(routes_built=lv.get("routes_built"), routes_total=lv.get("routes_total"), series=lv.get("series"), statuses=dict(c))
        left = [k for k, v in st["routes"].items() if v.get("status") == "building"]
        if left:
            r.log("still building in its own continued runs (not a failure while progress shows): %s" % left[:20])
        else:
            r.ok("every downloaded EIA dataset built")
        for k, v in sorted((lv.get("routes") or {}).items()):
            if v.get("status") not in ("built",):
                r.log("  not built: %s %s %s" % (k, v.get("status"), v.get("reason")))

        r.section("C. the data library")
        t0 = time.time()
        startc = datetime.now(timezone.utc).isoformat()
        lam.invoke(FunctionName="justhodl-data-library", InvocationType="Event", Payload=b"{}")
        ok = False
        while time.time() - t0 < 900:
            time.sleep(15)
            try:
                if str(get("data/library/index.json").get("generated_at") or "") > startc:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
        check(ok, "library rebuilt in %.0f s" % (time.time() - t0))
        h = get("data/library/p/eia.json")
        n_cat = sum(c["n"] for c in h.get("categories") or [])
        check(h.get("level") == "series" and n_cat > 0, "EIA page: level %s, %s series in %d categories" % (h.get("level"), n_cat, len(h.get("categories") or [])))

        r.section("D. through the data proxy")
        for sid in PINS:
            stt, raw = fetch("%s/series?id=%s&t=%d" % (PROXY, urllib.parse.quote(sid), time.time()))
            try:
                d = json.loads(raw)
            except Exception:  # noqa: BLE001
                d = {}
            obs = d.get("obs") or []
            (check if sid == "eia:RWTC" else (lambda ok, t: r.log(("ok   " if ok else "miss ") + t)))(
                stt == 200 and len(obs) > 3, "%s: %s, %d points, %s .. %s, name %s" % (sid, stt, len(obs), obs[0] if obs else None, obs[-1] if obs else None, d.get("name")))
        for q in ("crude oil", "natural gas storage", "electricity price texas", "gasoline"):
            stt, raw = fetch("%s/symsearch?q=%s&provider=eia&limit=6" % (PROXY, urllib.parse.quote(q)))
            try:
                d = json.loads(raw)
            except Exception:  # noqa: BLE001
                d = {}
            rows = d.get("rows") or []
            check(stt == 200 and rows, "search eia %r: %s, %s found, first %s" % (q, stt, d.get("total"), [(x.get("id"), x.get("name")) for x in rows[:3]]))
        r.kv(status="RED" if fails else "GREEN", minutes=round((time.time() - t_start) / 60, 1),
             finished=datetime.now(timezone.utc).isoformat()[:19])
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
