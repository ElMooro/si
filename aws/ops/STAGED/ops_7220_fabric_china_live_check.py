#!/usr/bin/env python3
"""ops 7220 - read only, re-runnable: the two repaired engines at their OWN runs.

  * justhodl-signal-fabric 2.4 (deployed 2026-12-03 ~16:40 UTC, commit 9301a340): own run 00:10 UTC. Expect version
    2.4, the three adapters contributing (insider-clusters, magic-formula, opportunities), no copy of a source row
    inside a ticker entry, every row found where its stance says it is kept, documents under 60 % of the 16 MiB bound.
  * justhodl-china-liquidity (transport stops asking at 70 s): own run weekdays 14:30 UTC. Expect a document of that
    run, the run's length against its 95 s limit, and what the transport declined to ask.
  * justhodl-best-setups embeds the bus it reads: its document shrinks at its first run after the fabric's.

Nothing is written; nothing is invoked. Log lines are masked.
"""
from pathlib import Path
import json
import re
import sys
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7220_fabric_china_live_check"
BUCKET = "justhodl-dashboard-live"
BOUND = 16 * 1024 * 1024
DEPLOYED = datetime(2026, 12, 3, 16, 26, tzinfo=timezone.utc)
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{28,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    waits, fails = [], []

    def runs(fn, since):
        out = []
        try:
            for s in logs.describe_log_streams(logGroupName="/aws/lambda/" + fn, orderBy="LastEventTime", descending=True, limit=3).get("logStreams", []):
                for e in logs.get_log_events(logGroupName="/aws/lambda/" + fn, logStreamName=s["logStreamName"], startTime=int(since.timestamp() * 1000), limit=400, startFromHead=True).get("events", []):
                    out.append((datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc), e.get("message") or ""))
        except Exception as e:  # noqa: BLE001
            out.append((now, "log not read: %s" % type(e).__name__))
        return sorted(out)

    with report(NAME) as r:
        r.heading("ops 7220 - the repaired signal fabric and China liquidity engines at their own runs (read only)")

        r.section("A. signal fabric")
        cfg = lam.get_function_configuration(FunctionName="justhodl-signal-fabric")
        got = s3.get_object(Bucket=BUCKET, Key="data/signal-fabric.json")
        raw = got["Body"].read()
        fab = json.loads(raw)
        bus_head = s3.head_object(Bucket=BUCKET, Key="data/feature-bus.json")
        r.log("code of %s; document written %s, %s B (%.1f%% of the bound); bus %s B (%.1f%%)" % (
            str(cfg.get("LastModified"))[:19], got["LastModified"].isoformat()[:19], format(len(raw), ","), 100.0 * len(raw) / BOUND,
            format(bus_head["ContentLength"], ","), 100.0 * bus_head["ContentLength"] / BOUND))
        stats = {k: v for k, v in (fab.get("source_stats") or {}).items() if v}
        rows = fab.get("tickers") or []
        depth = {}
        for t in rows:
            depth[t["n_engines"]] = depth.get(t["n_engines"], 0) + 1
        r.log("version %s, generated_at %s, tickers %s, by number of engines %s, conflicts %s" % (
            fab.get("version"), str(fab.get("generated_at"))[:19], fab.get("n_tickers"), dict(sorted(depth.items())), fab.get("n_conflicts")))
        r.log("contributions: %s" % json.dumps(stats))
        if fab.get("version") != "2.4":
            waits.append("the fabric's document is still version %s (its own run is 00:10 UTC)" % fab.get("version"))
        else:
            copies = sum(1 for t in rows for e in t["engines"] + (t.get("all_occurrences") or []) if "record" in (e.get("provenance") or {}))
            ctx = fab.get("source_context") or {}
            lost = 0
            for t in rows:
                for e in t["engines"]:
                    ref = (e.get("provenance") or {}).get("record_at") or ""
                    name, _, n = ref[len("source_context/"):].rpartition("/occurrences/")
                    occ = (ctx.get(name) or {}).get("occurrences") or []
                    if not n.isdigit() or int(n) >= len(occ) or occ[int(n)].get("evidence_id") != e.get("evidence_id") or not isinstance(occ[int(n)].get("record"), dict):
                        lost += 1
            for ok, text in (
                    (all(stats.get(k) for k in ("insider-clusters", "magic-formula", "opportunities", "trend-reversal")), "insider-clusters, magic-formula, opportunities and trend-reversal all contribute"),
                    (copies == 0, "no copy of a source row inside a ticker entry (%d)" % copies),
                    (lost == 0, "every stance's row is where it says it is kept (%d not found)" % lost),
                    (not [k for k, v in ctx.items() if "packet" in v], "no whole copy of a source"),
                    (len(raw) <= 0.6 * BOUND and bus_head["ContentLength"] <= 0.6 * BOUND, "both documents under 60%% of the bound (%.1f%%, %.1f%%)" % (100.0 * len(raw) / BOUND, 100.0 * bus_head["ContentLength"] / BOUND)),
                    (all(fab.get(k) is False for k in ("calls_eligible", "sizing_eligible", "forecast_qualified", "current_vote_eligible")), "still research context only (no call, sizing or forecast flag)")):
                (r.ok if ok else r.fail)(text)
                if not ok:
                    fails.append(text)
            top = sorted(rows, key=lambda t: (-t["n_engines"], -abs(t.get("fabric_score") or 0), t["ticker"]))[:8]
            for t in top:
                r.log("    %-6s %d engines %-4s agreement %s%% | %s" % (t["ticker"], t["n_engines"], t.get("net_direction"), t.get("agreement_pct"),
                      "; ".join("%s: %s" % (e["engine"], e["value"]) for e in t["engines"])[:200]))
        for at, m in runs("justhodl-signal-fabric", DEPLOYED)[-400:]:
            if '"ok"' in m or "WARN" in m or "Traceback" in m or "REPORT RequestId" in m:
                r.log("  %s %s" % (at.strftime("%m-%d %H:%M"), clean(m)[:330]))
        h = s3.head_object(Bucket=BUCKET, Key="data/best-setups.json")
        r.log("data/best-setups.json: written %s, %s B (was 17,801,614 B on 12-02 with the 16 MB bus inside)" % (h["LastModified"].isoformat()[:19], format(h["ContentLength"], ",")))

        r.section("B. China liquidity")
        cfg = lam.get_function_configuration(FunctionName="justhodl-china-liquidity")
        got = s3.get_object(Bucket=BUCKET, Key="data/china-liquidity.json")
        doc = json.loads(got["Body"].read())
        r.log("code of %s; document written %s; generated_at %s; regime %s" % (
            str(cfg.get("LastModified"))[:19], got["LastModified"].isoformat()[:19], str(doc.get("generated_at"))[:19], doc.get("regime")))
        own = [x for x in runs("justhodl-china-liquidity", DEPLOYED) if x[0] > DEPLOYED + timedelta(minutes=20)]
        n_runs = 0
        for at, m in own:
            if m.startswith("REPORT RequestId"):
                n_runs += 1
                d = re.search(r"Duration: ([\d.]+) ms.*?Max Memory Used: (\d+) MB", m)
                r.log("  %s run: %s s, %s MB" % (at.strftime("%m-%d %H:%M"), round(float(d.group(1)) / 1000, 1) if d else "?", d.group(2) if d else "?"))
            elif "page references not asked" in m or "refused" in m or "failure context" in m or "Traceback" in m:
                r.log("  %s %s" % (at.strftime("%m-%d %H:%M"), clean(m)[:300]))
        if not n_runs:
            waits.append("china-liquidity has not run on its own since the 70 s change (weekdays 14:30 UTC)")
        elif got["LastModified"] < DEPLOYED + timedelta(minutes=20):
            fails.append("china-liquidity ran but did not publish")
            r.fail("china-liquidity ran but did not publish")
        else:
            r.ok("china-liquidity published at its own run")
        r.kv(fabric_version=fab.get("version"), tickers=fab.get("n_tickers"), fabric_bytes=len(raw), china_generated=str(doc.get("generated_at"))[:19],
             waiting=len(waits), problems=len(fails))
        for w in waits:
            r.warn("not yet: " + w)
        if not fails and not waits:
            r.ok("both engines published at their own runs")


if __name__ == "__main__":
    main()
