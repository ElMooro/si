#!/usr/bin/env python3
"""ops 7790 - APPLY ONCE (rerun-safe): justhodl-search-library is deployed and run once; the search files are read back.

Khalid, 2026-12-14: "I like tradingview search bar. Mine should be like it ... see how you can improve it so that i can
search every single data in my system and pull it in a chart very easily. You should have name suggestions ... If you
have to create a library for all the data in my system ... add it to data.html". justhodl-search-library turns
data/library (every provider) plus well-known market names into static search files under data/search-lib/, read by
jh-search-lib.js on chart.html (search dialog) and data.html (search box).

  A. what is deployed: the function's code is the repository's, byte for byte; the daily schedule exists
  B. one run by hand (skipped when the manifest was written after the code within 90 minutes)
  C. read back: manifest, counts per category, a few words looked up the way the page does; public on S3 and through
     justhodl.ai; generations kept (live + previous only)
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7790_search_library_first_light"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-search-library"
FILES = ("lambda_function.py", "search_core.py", "headlines.py")
SCHEDULE = "justhodl-search-library-daily"
P = "data/search-lib/"
WORDS = [("us10y", "^TNX"), ("spx", "^GSPC"), ("unemployment rate", "fred:UNRATE"), ("eur usd", "fred:DEXUSEU"),
         ("gold", "GC=F"), ("bitcoin", "BTC-USD"), ("aapl", "AAPL"), ("cpi", "fred:CPIAUCSL")]


def fetch(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, b""


def compact(s):
    return re.sub(r"[^a-z0-9]", "", str(s).lower())


def dec(s):
    out, prev = [], -1
    for m in re.finditer(r"(\d+)([a-z])", s or ""):
        prev += int(m.group(1)) + 1
        out.append((prev, m.group(2)))
    return out


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    sys.path.insert(0, str(ROOT / "aws/lambdas" / FN / "source"))
    import search_core as C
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

        r.heading("ops 7790 - search library: deployed, first run, files read back")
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
            prev = get(P + "manifest.json").get("generated_at") or ""
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(prev)).total_seconds() / 60
        except Exception:  # noqa: BLE001
            prev, age = "", 1e9
        code_at = str(cfg.get("LastModified") or "")[:19].replace("T", " ")
        if age < 90 and prev[:19].replace("T", " ") > code_at:
            r.log("manifest written %.0f minutes ago (%s), after the code (%s): not run again" % (age, prev[:19], code_at))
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
        m = get(P + "manifest.json")
        cats = {c["id"]: c["n"] for c in m.get("categories") or []}
        r.kv(gen=m.get("gen"), docs=m.get("docs"), tokens=m.get("tokens"), providers=m.get("providers"), headlines=m.get("headlines"),
             headline_docs=m.get("headline_docs"), split=len(m.get("split") or []), categories=json.dumps(cats),
             headlines_left_out=json.dumps(m.get("headlines_left_out"))[:400], not_in_library=json.dumps(m.get("headlines_not_in_library"))[:400],
             left_out=json.dumps(m.get("left_out")))
        check((m.get("docs") or 0) >= 1_000_000, "documents: %s" % m.get("docs"))
        check(all((cats.get(c) or 0) > 0 for c in "sfuxcibed"), "every category but Options has rows: %s" % cats)
        check((m.get("headline_docs") or 0) >= 150, "well-known names placed first: %s" % m.get("headline_docs"))
        base, split = m["base"], set(m.get("split") or [])

        def term(q):
            if len(q) < 3:
                return dict(dec(get(base + "top/%s.json" % q)))
            k = q[:3]
            while k in split and len(q) > len(k):
                k = q[:len(k) + 1]
            try:
                sh = get(base + "t/%s.json" % k)
            except Exception:  # noqa: BLE001
                return {}
            res = {}
            for t, v in sh.items():
                if t == q or (t.startswith(q) and len(res) < 20000):
                    res.update(dec(get(base + "b/%s.json" % t) if v == 1 else v))
            return res

        docs_cache = {}

        def doc(n):
            k = n // m["chunk"]
            if k not in docs_cache:
                docs_cache[k] = get(base + "d/%d.json" % k)
            ch = docs_cache[k]
            return ch["r"][n - ch["b"]]

        for q, want in WORDS:
            sets = None
            for t in C.tokens(q):
                d = term(t)
                sets = d if sets is None else {n: c for n, c in sets.items() if n in d}
            cq = compact(q)
            if len(C.tokens(q)) > 1:
                for n, c in term(cq).items():
                    (sets if sets is not None else {}).setdefault(n, c)
            hits = sorted((sets or {}).items())[:400]
            ids = [doc(n)[0] for n, _ in hits]
            heads = [i for n, i in zip([h[0] for h in hits], ids) if n < m["headline_docs"]]
            exact = [i for i in ids if compact(i) == cq]
            top = (exact or heads or ids or ["-"])[0]
            check(want in ids[:400] and (top == want or want in heads[:3]), "%r finds %s (first: %s; %d hits)" % (q, want, top, len(sets or {})))
        st, _ = fetch("https://%s.s3.amazonaws.com/%smanifest.json" % (BUCKET, P))
        check(st == 200, "manifest is public on S3: %s" % st)
        st, _ = fetch("https://%s.s3.amazonaws.com/%sd/0.json" % (BUCKET, base))
        check(st == 200, "documents are public on S3: %s" % st)
        st, raw = fetch("https://justhodl.ai/%smanifest.json?t=%d" % (P, time.time()))
        check(st == 200 and b'"base"' in raw, "manifest through justhodl.ai: %s" % st)
        gens = set()
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=P + "g/", Delimiter="/"):
            for cp in page.get("CommonPrefixes") or []:
                gens.add(cp["Prefix"])
        check(1 <= len(gens) <= 2 and base in gens, "generations kept: %s" % sorted(gens))
        st, raw = fetch("https://justhodl.ai/jh-search-lib.js?t=%d" % time.time())
        check(st == 200 and b"JHSearchLib" in raw, "jh-search-lib.js is live: %s" % st)
        st, raw = fetch("https://justhodl.ai/data.html?t=%d" % time.time())
        check(st == 200 and b"jh-data-search" in raw, "data.html carries the search box: %s" % st)
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
