#!/usr/bin/env python3
"""ops 7203 - DRY RUN of the freshness monitor 3.1.0 and the engine directory 1.1.0 on the real bucket, before deploy.

The two engines' NEW code is loaded from the repository and run here, on the runner, with every write and every
notice caught in memory:
  * the engine directory is BUILT (its listing and one read per Scheduler entry) and kept in memory - not written;
  * the monitor runs its whole normal path twice on the directory 1.1.0 would write - once with the engine list
    that is in the bucket today, once with the repository's current engine list - reading the real documents;
    its four writes and its notice are caught and shown, never sent or stored.

Shown: the states beside this morning's real report, how many documents get a longer limit and from which pause,
what became of the five "not valid" documents, the notice as it would read, the open findings whose engine has a
live schedule, and the run's seconds and memory.

Nothing is written; no function is invoked; nothing is sent.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import json
import re
import resource
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7203_freshness_monitor_rehearsal"
BUCKET = "justhodl-dashboard-live"
REPORT = "data/_freshness-monitor.json"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class Caught:
    """The real S3 client for every read; writes are kept in memory. One key can be answered from memory."""

    def __init__(self, real, stand=None):
        self.real, self.stand, self.writes = real, stand or {}, {}

    def get_object(self, **kw):
        if kw.get("Key") in self.stand and "Range" not in kw:
            body = self.stand[kw["Key"]]

            class B:
                def read(self_inner):
                    return body
            return {"Body": B()}
        return self.real.get_object(**kw)

    def head_object(self, **kw):
        return self.real.head_object(**kw)

    def get_paginator(self, name):
        return self.real.get_paginator(name)

    def put_object(self, **kw):
        self.writes[kw["Key"]] = kw["Body"]
        return {}


def main():
    import boto3
    from ops_report import report
    real = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7203 - dry run: freshness monitor 3.1.0 with the engine directory 1.1.0 (nothing written, nothing sent)")
        fails = []

        r.section("A. the engine directory as 1.1.0 would write it (built in memory)")
        reg = load(ROOT / "aws/lambdas/justhodl-engine-registry/source/lambda_function.py", "registry_new")
        t0 = time.time()
        directory = reg.build()
        took = time.time() - t0
        eng = directory["engines"]
        ent = Counter()
        tz = Counter()
        for e in eng.values():
            for x in e["schedules"]:
                if x.get("state") == "ENABLED":
                    ent[f"{x['kind']} {'with' if x.get('expr') else 'WITHOUT'} expression"] += 1
                    if x.get("kind") == "scheduler":
                        tz[x.get("tz")] += 1
        body = json.dumps(directory, separators=(",", ":")).encode()
        r.log(f"built in {took:.1f} s: version {directory['version']}, {len(eng)} engines, {directory['n_scheduled']} scheduled, {len(body):,} B")
        r.log("enabled entries: " + json.dumps(dict(ent)) + " | Scheduler time zones: " + json.dumps(dict(tz)))
        if ent.get("scheduler WITHOUT expression"):
            r.log("NOTE: some Scheduler entries could not be read here; their engines keep the flat limit")
        r.kv(directory_build_s=round(took, 1), scheduler_with_expression=ent.get("scheduler with expression", 0),
             scheduler_without_expression=ent.get("scheduler WITHOUT expression", 0))

        morning = json.loads(real.get_object(Bucket=BUCKET, Key=REPORT)["Body"].read())
        was = {x["key"]: x for x in morning.get("results") or []}
        r.log(f"this morning's real report: {morning.get('generated_at')} | {json.dumps(dict(Counter(x.get('status') for x in was.values()).most_common()))}")

        def run(label, stand):
            r.section(label)
            mon = load(ROOT / "aws/lambdas/justhodl-fleet-freshness-monitor/source/lambda_function.py", "monitor_new_" + str(len(stand)))
            caught = Caught(real, stand)
            mon.s3 = caught
            sent = []
            mon.send_telegram = lambda text: sent.append(("telegram", text)) or False
            mon.publish_sns = lambda subject, text: sent.append(("sns", subject, text)) or True
            lines = []
            import builtins
            real_print = builtins.print

            def quiet_print(*a, **k):
                lines.append(" ".join(str(x) for x in a))
            mon.print = quiet_print
            t0 = time.time()
            out = mon.lambda_handler({})
            took = time.time() - t0
            mem = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
            builtins.print = real_print
            for line in lines:
                r.log("  monitor: " + clean(line)[:220])
            r.log(f"ran {took:.0f} s (limit 300 s), runner memory high-water {mem:.0f} MB | returned {clean(json.dumps(out))[:300]}")
            if took > 240:
                fails.append(f"{label}: {took:.0f} s is too close to the 300 s limit")
            r.log("writes caught (not stored): " + json.dumps({k: len(v) for k, v in caught.writes.items()}))
            if REPORT not in caught.writes:
                fails.append(f"{label}: no report produced")
                return None
            doc = json.loads(caught.writes[REPORT])
            rows = doc.get("results") or []
            now = {x["key"]: x for x in rows}
            by = Counter(x.get("status") for x in rows)
            r.log(f"states: {json.dumps(dict(by.most_common()))} | status {doc.get('status')} | tracked {len(rows)} | notice raised {doc.get('n_alerts_raised')}")
            moved = Counter((was[k].get("status"), x.get("status")) for k, x in now.items() if k in was and was[k].get("status") != x.get("status"))
            r.log("changed state against this morning: " + json.dumps({f"{a}->{b}": n for (a, b), n in moved.most_common()}))
            worse = [k for k, x in now.items() if k in was and was[k].get("status") == "FRESH" and x.get("status") != "FRESH"]
            r.log(f"fresh this morning, not fresh now ({len(worse)}): " + ", ".join(f"{k} [{now[k].get('status')}/{now[k].get('reason_code')}, {now[k].get('artifact_age_h')} h]" for k in sorted(worse)[:25]))
            lim = Counter()
            for x in rows:
                m = x.get("max_age_h")
                if isinstance(m, (int, float)):
                    h = m * 1.5
                    lim["39 h (flat)" if abs(h - 39) < 0.1 else "under 39 h (hand-set)" if h < 39 else "40-120 h" if h <= 120 else "121-260 h" if h <= 260 else "over 260 h"] += 1
            r.log("limit each document is held to: " + json.dumps(dict(lim.most_common())))
            with_engine = sum(1 for x in rows if x.get("engine"))
            r.log(f"rows naming their engine: {with_engine} of {len(rows)}")
            for k in ("data/global-flow-map-funds.json", "data/global-flow-map-history.json", "data/global-flow-map.json", "data/industry-case.json",
                      "data/warm/worldbank-full/_state/state.json", "data/strength.json", "data/ciss-stress.json", "data/fund-owners.json", "data/equity-risk-premium.json",
                      "data/warroom-weights.json", "data/share-flows.json", "data/crypto-funding.json", "data/dark-pool.json"):
                x = now.get(k)
                if x:
                    r.log(f"    {k}: {x.get('status')} / {x.get('reason_code')} | written {x.get('artifact_age_h')} h, own date {x.get('source_age_h')} h, "
                          f"limit {round((x.get('max_age_h') or 0) * 1.5)} h | validated {x.get('validated')} | engine {x.get('engine')}")
            still_invalid = [k for k, x in now.items() if x.get("status") in ("INVALID", "EMPTY")]
            r.log(f"not valid / empty now ({len(still_invalid)}): {still_invalid[:10]}")
            findings = [x for x in rows if mon.overdue(x)]
            r.log(f"FINDINGS (missing, unreadable, dated or written too long ago): {len(findings)} | unverified only: {sum(1 for x in rows if x.get('status') != 'FRESH') - len(findings)}")
            r.kv(**{label[:1].lower() + "_findings": len(findings), label[:1].lower() + "_fresh": by.get("FRESH", 0), label[:1].lower() + "_seconds": round(took)})
            hand = [x for x in rows if isinstance(x.get("max_age_h"), (int, float)) and x["max_age_h"] * 1.5 < 38.9]
            r.log(f"documents still held to a hand-set limit under 39 h: {len(hand)}: " + ", ".join(f"{x['key']} ({x['max_age_h'] * 1.5:.0f} h, {x.get('status')})" for x in hand[:20]))
            for kind, *rest in sent:
                if kind == "sns":
                    r.log("NOTICE THAT WOULD GO OUT - subject: " + clean(rest[0]))
                    for line in clean(rest[1]).splitlines():
                        r.log("    | " + line[:230])
            if not sent:
                r.log("no notice would go out")
            hist = caught.writes.get("data/_freshness-alert-history.json")
            if hist:
                h = json.loads(hist)
                r.log(f"alert history as it would be kept: {len(h)} entries, _standing {'set' if '_standing' in h else 'not set'}")
            return doc, mon

        today_dir = real.get_object(Bucket=BUCKET, Key="data/engine-registry.json")["Body"].read()
        r.section("B. the engine list the monitor reads in the bucket (data/engine-manifest.json) beside the repository's")
        head = real.head_object(Bucket=BUCKET, Key="data/engine-manifest.json")
        in_bucket = json.loads(real.get_object(Bucket=BUCKET, Key="data/engine-manifest.json")["Body"].read())
        repo_bytes = (ROOT / "engine-manifest.json").read_bytes()
        in_repo = json.loads(repo_bytes)

        def facts(m):
            keys = {k for e in m.get("engines") or [] for k in e.get("keys") or []}
            return keys, f"generated {str(m.get('generated_at'))[:19]}, schema {m.get('schema_version')}, {len(m.get('engines') or [])} engines, {len(keys)} documents"
        kb, fb = facts(in_bucket)
        kr, fr = facts(in_repo)
        r.log(f"in the bucket: written {head['LastModified'].isoformat()[:19]}, {head['ContentLength']:,} B | {fb}")
        r.log(f"in the repository: {len(repo_bytes):,} B | {fr}")
        r.log(f"documents only the repository's list knows: {len(kr - kb)} | only the bucket's: {len(kb - kr)}")
        r.log("    e.g. " + ", ".join(sorted(k for k in kr - kb if k.count('/') == 1)[:30]))
        r.kv(engine_list_in_bucket_written=head["LastModified"].isoformat()[:19], documents_bucket_list_lacks=len(kr - kb))
        run("C. the monitor on the 1.1.0 directory with the bucket's engine list as it is", {"data/engine-registry.json": body})
        res = run("E. the monitor on the 1.1.0 directory with the repository's engine list (what tomorrow's run sees once that list is refreshed)",
                  {"data/engine-registry.json": body, "data/engine-manifest.json": repo_bytes})
        if res:
            doc, mon = res
            r.section("D. open findings whose engine has a live schedule (the ones that should be refreshing)")
            writers = {}
            for name, e in eng.items():
                for k in e.get("outs") or []:
                    writers.setdefault(k, set()).add(name)
            man = json.loads(real.get_object(Bucket=BUCKET, Key="data/engine-manifest.json")["Body"].read())
            for e in man.get("engines") or []:
                for k in e.get("keys") or []:
                    writers.setdefault(k, set()).add(e.get("engine"))
            rh = {}
            for name, e in eng.items():
                entries = [(x.get("expr"), x.get("tz")) for x in e["schedules"] if x.get("state") == "ENABLED" and x.get("expr")]
                if entries:
                    rr = mon.Rhythm(entries)
                    if rr.specs:
                        rh[name] = rr
            live = [x for x in doc["results"] if mon.overdue(x) and mon.rhythms_for(x["key"], writers, rh)]
            r.log(f"{len(live)} finding(s) with a live schedule; by state {json.dumps(dict(Counter(x.get('status') for x in live)))}")
            live.sort(key=mon._overdue_age)
            for x in live[:75]:
                who = ",".join(sorted(w for w in writers.get(x["key"], ()) if w in rh))[:60]
                r.log(f"    {x['key']} [{x.get('status')}] written {x.get('artifact_age_h')} h, own date {x.get('source_age_h')} h, limit {round((x.get('max_age_h') or 0) * 1.5)} h <- {who}")
            r.kv(findings_with_live_schedule=len(live))
            size = len(json.dumps(doc))
            r.log(f"report as it would be published: {size:,} B, fields {sorted(doc.keys())[:40]}")
        if len(today_dir) < 1000:
            fails.append("today's directory is unexpectedly small")
        if fails:
            for f in fails:
                r.fail(f)
        else:
            r.ok("dry run complete: nothing written, nothing sent")


if __name__ == "__main__":
    main()
