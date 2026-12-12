#!/usr/bin/env python3
"""ops 7563 - APPLY ONCE: justhodl-unemployment is deployed and runs once (its first reading).

Khalid, 2026-12-12: "I want you to create an unemployment engine that tracks unemployment worldwide and put them on a
map and also track unemployment by state and display it and all sort of unemployment data feom fred and european
database in my system and also hong kong, chile, peru, korea"

  A. what is deployed: the function's code is the repository's, byte for byte; its daily schedule exists
  B. one run by hand (FRED, Eurostat, OECD, ILO, Hong Kong C&SD, BCRP, the warehouse); graded signals are logged
  C. the published reading: the three documents are public, the United States and the aggregates sit on top, every
     country and state is ordered lowest rate first, the four focus economies are filled; the reading is handed back
     for the page's test fixture

A rerun repeats the run (harmless: same data month logs no new signals). No key is logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7563_unemployment_first_light"
BUCKET = "justhodl-dashboard-live"
FN, OUT = "justhodl-unemployment", "data/unemployment.json"
HIST, WHIST = "data/unemployment/history.json", "data/unemployment/world-history.json"
FILES = ("lambda_function.py", "ue_catalog.py", "ue_fetch.py", "ue_build.py", "iso3_names.json")
SCHEDULE = "justhodl-unemployment-daily"


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":"), default=str).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def stranger(key):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=660, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7563 - unemployment worldwide and by state: deployed, and its first reading")
        r.section("A. what is deployed")
        differ = list(FILES)
        for attempt in range(20):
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
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHEDULE)
            check(sch.get("State") == "ENABLED", "schedule %s: %s %s" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:
            check(False, "schedule %s not found: %s" % (SCHEDULE, e))

        r.section("B. one run by hand")
        try:
            prev = unpacked(OUT).get("generated_at") or ""
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(prev.replace("Z", "+00:00"))).total_seconds() / 60
        except Exception:  # noqa: BLE001
            age = 1e9
        if age < 90:
            r.log("the reading was built %.0f minutes ago (%s): not run again" % (age, prev[:19]))
        else:
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
            body = json.loads(resp["Payload"].read() or b"{}")
            r.log("ran in %.0f s" % (time.time() - t0))
            if resp.get("FunctionError"):
                import base64
                tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")[-2500:]
                check(False, "the run failed: %s | %s" % (json.dumps(body)[:600], tail))
                raise SystemExit(1)
            r.log("answer: %s" % json.dumps(body)[:1500])

        r.section("C. the published reading")
        doc = unpacked(OUT)
        hist = unpacked(HIST)
        wh = unpacked(WHIST)
        for k in (OUT, HIST, WHIST):
            head = s3.head_object(Bucket=BUCKET, Key=k)
            check(stranger(k) == 200, "a stranger can read %s (%s bytes)" % (k, format(head["ContentLength"], ",")))
        w = doc.get("world") or []
        isos = [x["iso"] for x in w]
        check(isos[:1] == ["USA"], "United States on top of the world table")
        aggs = [x["iso"] for x in w if x.get("aggregate")]
        check(isos[1:1 + len(aggs)] == aggs, "then the aggregates: %s" % aggs)
        ranked = [x["value"] for x in w if x.get("rank")]
        check(ranked == sorted(ranked) and len(ranked) >= 120, "%d ranked countries, lowest rate first" % len(ranked))
        check(all(x["name"] != x["iso"] for x in w), "every country has its name: %s" % [x["iso"] for x in w if x["name"] == x["iso"]])
        r.log("counts: %s" % json.dumps(doc.get("counts")))
        for x in w[:8] + [x for x in w if x.get("rank")][-5:] + [x for x in w if x.get("stale")][:6]:
            r.log("  %-4s %-26s %6s %-8s %-8s chg12 %6s gap %6s %-11s %s%s" % (x["iso"], x["name"][:26], x.get("value"), x.get("period"), x["src"],
                  x.get("chg_12m"), x.get("sahm_gap"), x.get("trend"), "rank %s" % x.get("rank") if x.get("rank") else "", " STALE" if x.get("stale") else ""))
        st = doc.get("states") or []
        vals = [x["value"] for x in st]
        check(len(st) >= 51 and vals == sorted(vals), "%d states, lowest rate first" % len(st))
        check(sum(1 for x in st if x.get("chg_12m") is not None) >= 50, "states carry the 12-month change")
        r.log("states top: %s" % [(x["st"], x["value"], x.get("chg_12m"), x.get("sahm_gap")) for x in st[:4]])
        r.log("states bottom: %s" % [(x["st"], x["value"], x.get("chg_12m"), x.get("sahm_gap")) for x in st[-4:]])
        r.log("Sahm alert states: %s" % [x["st"] for x in st if (x.get("sahm_gap") or 0) >= 0.5])
        foc = {f["iso"]: f for f in doc.get("focus") or []}
        check(list(foc) == ["HKG", "CHL", "PER", "KOR"], "focus economies: %s" % list(foc))
        for iso, f in foc.items():
            r.log("  %s: %s" % (iso, json.dumps([(m.get("key"), m.get("value"), m.get("period")) for m in f.get("measures") or []])[:700]))
        h = (doc.get("headline") or {}).get("us") or {}
        check(bool(h.get("rate")), "US headline: %s" % json.dumps({k: h.get(k) for k in ("rate", "trend", "sahm_realtime", "openings_per_unemployed")})[:700])
        r.log("US measures: %d in %d groups" % (len((doc.get("us") or {}).get("measures") or []), len((doc.get("us") or {}).get("groups") or [])))
        r.log("europe rows: %d; sources: %s" % (len(doc.get("europe") or []), [s.get("key") for s in (doc.get("sources") or [])]))
        r.log("missing: %s" % json.dumps(doc.get("missing"))[:900])
        r.log("history: %d US series, %d states, %d recession months; world history: %d countries, %d youth" % (
            len(hist.get("us") or {}), len(hist.get("states") or {}), len(hist.get("recessions") or []),
            len(wh.get("countries") or {}), len(wh.get("youth") or {})))
        block(r, "unemployment-doc.json.gz", doc)
        r.log("checked %s" % datetime.now(timezone.utc).isoformat()[:19])
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
