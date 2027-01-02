#!/usr/bin/env python3
"""ops 7650 - APPLY ONCE (rerun-safe): justhodl-data-library is deployed and run once; its files are read back.

Khalid, 2026-12-12: "All the data from every provider should be categorized under its own provider ... where I can
easily find it, view it and open it on chart." justhodl-data-library files every directory document under its provider
and category into data/library/ for library.html.

  A. what is deployed: the function's code is the repository's, byte for byte; the daily schedule exists
  B. one run by hand (skipped when files were built after the code within 90 minutes)
  C. read back: index.json, every provider head, page 0 of every category of the big providers; counts add up;
     S&P 500 first; public on S3 and through justhodl.ai
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import io
import json
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7650_data_library_first_light"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-data-library"
FILES = ("lambda_function.py", "lib_core.py")
SCHEDULE = "justhodl-data-library-daily"
P = "data/library/"


def fetch(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, b""


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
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

        r.heading("ops 7650 - data library: deployed, first run, files read back")
        r.section("A. what is deployed")
        differ, cfg = list(FILES), {}
        for _ in range(30):
            try:
                info = lam.get_function(FunctionName=FN)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                differ = [n for n in FILES if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes())]
                cfg = info["Configuration"]
                if not differ and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("%s: code of %s; %s MB, %s s" % (FN, str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not check(not differ, "deployed code is the repository's" if not differ else "deployed code differs: %s" % differ):
            raise SystemExit(1)
        try:
            sch = sched.get_schedule(Name=SCHEDULE)
            check(sch.get("State") == "ENABLED", "schedule %s: %s %s" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            check(False, "schedule %s not found: %s" % (SCHEDULE, str(e)[:200]))

        r.section("B. one run by hand")
        try:
            prev = get(P + "index.json").get("generated_at") or ""
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(prev)).total_seconds() / 60
        except Exception:  # noqa: BLE001
            prev, age = "", 1e9
        code_at = str(cfg.get("LastModified") or "")[:19].replace("T", " ")
        if age < 90 and prev[:19].replace("T", " ") > code_at:
            r.log("files built %.0f minutes ago (%s), after the code (%s): not run again" % (age, prev[:19], code_at))
        else:
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
            body = json.loads(resp["Payload"].read() or b"{}")
            tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
            r.log("ran in %.0f s" % (time.time() - t0))
            for line in tail.splitlines()[-30:]:
                r.log("  log: " + line[:300])
            if resp.get("FunctionError"):
                check(False, "run failed: %s" % json.dumps(body)[:1000])
                raise SystemExit(1)
            r.log("answer: %s" % json.dumps(body)[:1500])

        r.section("C. the files")
        ix = get(P + "index.json")
        t = ix.get("totals") or {}
        r.kv(providers=t.get("providers"), series=t.get("series"), datasets=t.get("datasets"), symbols=t.get("symbols"),
             in_datasets=t.get("series_in_datasets"), pages=t.get("with_series_pages"), reviewed=json.dumps(ix.get("reviewed")))
        check((t.get("providers") or 0) >= 110, "providers: %s" % t.get("providers"))
        check((t.get("series") or 0) >= 1_000_000, "series listed one by one: %s" % t.get("series"))
        check(fetch("https://%s.s3.amazonaws.com/%sindex.json" % (BUCKET, P))[0] == 200, "index.json is public on S3")
        st, raw = fetch("https://justhodl.ai/%sindex.json?t=%d" % (P, time.time()))
        check(st == 200 and b'"providers"' in raw, "index.json through justhodl.ai: %s" % st)
        bad_heads, cat_pages, mism = [], 0, []
        for prow in ix.get("providers") or []:
            slug = prow["slug"]
            try:
                h = get(P + "p/%s.json" % slug)
            except Exception:  # noqa: BLE001
                bad_heads.append(slug)
                continue
            n_cat = sum(c["n"] for c in h.get("categories") or [])
            lvl = h.get("level")
            want = {"series": h.get("series"), "datasets": h.get("datasets"), "symbols": h.get("symbols")}.get(lvl)
            if lvl in ("series", "datasets", "symbols") and want and n_cat < want:
                mism.append("%s %s<%s" % (slug, n_cat, want))
            if lvl != "files":
                r.log("%-14s %-8s series %-9s datasets %-6s symbols %-6s categories %s" % (slug, lvl, h.get("series"), h.get("datasets"), h.get("symbols"), len(h.get("categories") or [])))
            if slug in ("fred", "bls", "ecb", "instrument", "boj", "eurostat", "worldbank", "imf"):
                for c in h.get("categories") or []:
                    k = P + "p/%s/%s/0.json" % (slug, c["id"])
                    try:
                        d = get(k)
                        cat_pages += 1
                        if not d.get("rows"):
                            mism.append("empty " + k)
                    except Exception:  # noqa: BLE001
                        mism.append("missing " + k)
        check(not bad_heads, "every provider has its page file (%d missing: %s)" % (len(bad_heads), ",".join(bad_heads[:20])))
        check(not mism, "every category adds up and every first page exists (%d checked): %s" % (cat_pages, "; ".join(mism[:20])))
        fred = get(P + "p/fred.json")
        check((fred.get("featured") or [[None]])[0][0] == "fred:SP500", "FRED starts with the S&P 500")
        ins = get(P + "p/instrument.json")
        check((ins.get("featured") or [[None]])[0][0] == "SPY", "stocks and funds start with SPY, then %s" % ",".join(x[0] for x in (ins.get("featured") or [])[1:6]))
        for slug in ("imf", "census", "oecd", "bis", "cftc"):
            try:
                h = get(P + "p/%s.json" % slug)
                r.log("%s: %s series, categories %s" % (slug, h.get("series"), [(c["name"], c["n"]) for c in (h.get("categories") or [])][:6]))
            except Exception as e:  # noqa: BLE001
                r.warn("%s head: %s" % (slug, str(e)[:120]))
        eu = get(P + "p/eurostat.json")
        other = [c["n"] for c in eu.get("categories") or [] if c["id"] == "other"]
        r.log("eurostat: %s datasets, %s categories, %s under Other" % (eu.get("datasets"), len(eu.get("categories") or []), other[0] if other else 0))
        r.kv(status="RED" if fails else "GREEN")
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
