#!/usr/bin/env python3
"""ops 7195 - READ-ONLY: the buy desk's entry module is live, and what its own runs say.

    1. justhodl-katlin: handler new_sources_door.lambda_handler, state Active; its package holds the repo's door, the
       engine's own file untouched and the repo's stand-in, byte for byte
    2. its runs since the deploy: no run failed to start; the door's own lines; the coin lane's and the 4-hour lane's
       own lines; what data/katlin.json says of itself (degraded, the 4-hour reads and where their bars came from)
    3. the splits list the engine kept for the day and where it came from; the warehouse's recent-splits list
       (written by justhodl-actions-index 1.1.0 at 03:40 UTC)
    4. whether the fleet's switch names the buy desk

Nothing is written; no provider is asked; no function is invoked.  The package's address is used and never logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7195_buy_desk_door_live_check"
BUCKET, FN = "justhodl-dashboard-live", "justhodl-katlin"
DEPLOYED = datetime(2026, 12, 3, 4, 56, tzinfo=timezone.utc)
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1500])      # noqa: E731

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            try:
                raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            except Exception:                       # noqa: BLE001
                return None

        now = datetime.now(timezone.utc)
        r.heading("7195 - the buy desk's entry module, live (read-only), %s" % now.isoformat(timespec="minutes"))
        r.section("1. the function")
        fn = lam.get_function(FunctionName=FN)
        cfg = fn["Configuration"]
        check(cfg.get("Handler") == "new_sources_door.lambda_handler" and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") == "Successful",
              "handler %s, state %s, last update %s at %s (%s s, %s MB)" % (cfg.get("Handler"), cfg.get("State"), cfg.get("LastUpdateStatus"), cfg.get("LastModified", "")[:16], cfg.get("Timeout"), cfg.get("MemorySize")))
        try:                                           # the engine is released through an alias: its schedules start what "live" points at
            alias = lam.get_alias(FunctionName=FN, Name="live")
            live = lam.get_function_configuration(FunctionName=FN, Qualifier="live")
            check(live.get("Handler") == "new_sources_door.lambda_handler" and live.get("CodeSha256") == cfg.get("CodeSha256"),
                  "the alias live points at version %s: handler %s, the same code as the newest (%s)" % (alias.get("FunctionVersion"), live.get("Handler"), live.get("CodeSha256") == cfg.get("CodeSha256")))
        except Exception as e:                          # noqa: BLE001
            say("no alias live could be read (%s)" % type(e).__name__)
        with urllib.request.urlopen(fn["Code"]["Location"], timeout=120) as resp:
            pack = zipfile.ZipFile(io.BytesIO(resp.read()))
        same = {}
        for inside, repo in (("new_sources_door.py", ROOT / "aws/lambdas/justhodl-katlin/source/new_sources_door.py"), ("lambda_function.py", ROOT / "aws/lambdas/justhodl-katlin/source/lambda_function.py"),
                             ("massive_standin.py", ROOT / "aws/shared/massive_standin.py")):
            try:
                same[inside] = pack.read(inside) == repo.read_bytes()
            except KeyError:
                same[inside] = None
        check(all(v is True for v in same.values()), "its package holds the repo's door, the engine's own file and the repo's stand-in, byte for byte: %s" % same)

        r.section("2. its runs since the deploy")
        group, since = "/aws/lambda/" + FN, int(DEPLOYED.timestamp() * 1000)
        seen = {"runs": 0, "bad": [], "door": [], "lanes": []}
        for st in logs.describe_log_streams(logGroupName=group, orderBy="LastEventTime", descending=True, limit=6).get("logStreams", []):
            if (st.get("lastEventTimestamp") or 0) < since:
                continue
            token = None
            for _ in range(10):
                kw = dict(logGroupName=group, logStreamName=st["logStreamName"], startFromHead=True, startTime=since, limit=10000)
                if token:
                    kw["nextToken"] = token
                page = logs.get_log_events(**kw)
                for e in page.get("events", []):
                    m = e["message"].strip()
                    at = datetime.fromtimestamp(e["timestamp"] / 1000.0, tz=timezone.utc).strftime("%m-%d %H:%M")
                    if m.startswith("REPORT"):
                        seen["runs"] += 1
                        say("   %s %s" % (at, re.sub(r"\s+", " ", m)[:170]))
                    elif re.search(r"ImportModuleError|Unable to import|HandlerNotFound|Traceback|Task timed out|Runtime\.", m):
                        seen["bad"].append("%s %s" % (at, m[:200]))
                    elif "[new-sources-door]" in m or "[massive-standin]" in m:
                        seen["door"].append("%s %s" % (at, m[:220]))
                    elif re.search(r"crypto lane:|sniper:|split repair", m):
                        seen["lanes"].append("%s %s" % (at, m[:260]))
                if page.get("nextForwardToken") == token or not page.get("events"):
                    break
                token = page.get("nextForwardToken")
        check(not seen["bad"], "no run failed to start or broke: %s (%d runs so far)" % (seen["bad"][:3], seen["runs"]))
        for line in seen["door"][:12] + seen["lanes"][:8]:
            say("   " + line)
        if not seen["runs"]:
            say("no run yet since the deploy (its own runs: 23:51 UTC, and 04:10 UTC Tuesday to Saturday)")
        desk = get("data/katlin.json") or {}
        src = {}
        for x in desk.get("picks") or []:
            if isinstance(x, dict) and isinstance(x.get("sniper"), dict):
                src[str(x["sniper"].get("state"))] = src.get(str(x["sniper"].get("state")), 0) + 1
        say("data/katlin.json: generated %s, session %s, degraded %s; crypto scored %s; 4-hour reads by state %s" % (
            desk.get("generated_at"), desk.get("session"), desk.get("degraded"), (desk.get("universe") or {}).get("crypto_scored"), src))
        keys = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/katlin/intraday-4h/", MaxKeys=1000).get("Contents", [])
        newest = sorted(keys, key=lambda o: o["LastModified"], reverse=True)[:40]
        by = {}
        for o in newest:
            d = get(o["Key"]) or {}
            label = " ".join(str(d.get("source")).split(" ")[:1] + str(d.get("source")).split(" ")[2:])
            by[label] = by.get(label, 0) + 1
        say("the 40 newest 4-hour documents, by where their bars came from: %s (newest written %s)" % (by, newest[0]["LastModified"].strftime("%m-%d %H:%M") if newest else "-"))

        r.section("3. the splits lists")
        kept = get("data/warm/katlin/splits.json") or {}
        say("the engine's list of the day: banked %s, %s rows, source %s" % (kept.get("banked_at"), kept.get("n"), kept.get("source", "polygon (the engine's own request)")))
        shelf = get("data/warm/massive-standin/splits-recent/latest.json.gz")
        say("the warehouse's recent-splits list: %s" % ("%d rows since %s" % (shelf.get("count", len(shelf.get("results") or [])), shelf.get("since")) if shelf else "not written yet (justhodl-actions-index 1.1.0 writes it at 03:40 UTC)"))

        r.section("4. the switch")
        sw = get("data/warm/polygon-full/_switch.json") or {}
        named = sw.get("massive") in ("first", "off") and (not isinstance(sw.get("only"), list) or FN in sw["only"]) and FN not in (sw.get("except") or [])
        say("the switch says %s; it %s the buy desk" % (sw.get("massive"), "names" if named else "does not name"))
        r.kv(runs=seen["runs"], door_lines=len(seen["door"]), named=named)
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
