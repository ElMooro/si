#!/usr/bin/env python3
"""ops 7341 - read only, re-runnable: the engines that read their statements from the own bank, on their own runs.

Khalid, 2026-12-07 12:56 CT: "Everything should read the new bank. We are moving away from all paid sources so we
should rely on our bank and data.html to feed all engines."

After the statements switch is set (ops 7339 for five engines, ops 7342 for everyone), this reads what happened when
the engines ran by themselves:

  1. the switch as it stands, and the own bank's heartbeat
  2. each engine named by the switch (or, when it covers everyone, a fixed handful of statement readers): its runs
     since the switch - how many, how long beside its runs before, any failure line - and what the bank-first door
     counted: answers in all, answers from the own bank, requests sent on to the provider
  3. what each of those engines published: the document now beside the copy from before the switch - the same
     fields?  how many of its numbers moved by more than one percent?

Nothing is asked of any provider; nothing is written; no function is run; no key is read.  A document's content is
not printed: field names, counts and shares only.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7341_statements_switch_own_runs_read"
BUCKET = "justhodl-dashboard-live"
EVERYONE = ["justhodl-backlog", "justhodl-gap-metrics", "justhodl-coffee-can", "justhodl-cds-monitor", "justhodl-investor-lenses", "justhodl-buyback-engine", "justhodl-opportunity-engine",
            "justhodl-ai-rerating-radar", "justhodl-cyclical-bagger", "justhodl-chokepoint", "justhodl-gf-value", "justhodl-deal-scanner", "justhodl-magic-formula", "justhodl-predictability",
            "justhodl-eva-spread"]
BAD = '?"Task timed out" ?"Traceback" ?"errorMessage" ?"Runtime.ExitError" ?"Runtime.ImportModuleError" ?"MemoryError"'
MOST_KEYS = 3
DOCS = {"justhodl-gap-metrics": ["data/gap-metrics.json", "data/miner-margin.json", "data/revision-breadth.json"]}     # of its fourteen documents, the ones statements feed or sit beside


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def leaves(doc, path="", out=None, most=60000):
    """{path: number} of a document's numeric leaves (lists by position), up to `most`."""
    out = {} if out is None else out
    if len(out) >= most:
        return out
    if isinstance(doc, bool) or doc is None:
        return out
    if isinstance(doc, (int, float)):
        out[path] = doc
    elif isinstance(doc, dict):
        for k, v in doc.items():
            leaves(v, path + "/" + str(k), out, most)
    elif isinstance(doc, list):
        for n, v in enumerate(doc[:4000]):
            leaves(v, path + "/" + str(n), out, most)
    return out


def fields(doc, depth=2):
    """The field names of a document down to a depth, as a set of paths."""
    out = set()

    def walk(x, path, d):
        if d < 0:
            return
        if isinstance(x, dict):
            for k, v in x.items():
                out.add(path + "/" + str(k))
                walk(v, path + "/" + str(k), d - 1)
        elif isinstance(x, list) and x:
            walk(x[0], path + "/[]", d - 1)
    walk(doc, "", depth)
    return out


def main():
    import boto3
    from ops_report import report
    import sec_statements as S
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    fails, waiting = [], []
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1700])      # noqa: E731

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def body(key, version=None):
            kw = {"Bucket": BUCKET, "Key": key}
            if version:
                kw["VersionId"] = version
            raw = s3.get_object(**kw)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        now = datetime.now(timezone.utc)
        r.heading("ops 7341 - engines reading statements from the own bank, on their own runs (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        r.section("1. the switch and the bank")
        try:
            sw = body(S.SWITCH)
        except Exception as e:                      # noqa: BLE001
            r.warn("no switch file (%s): no engine reads a statement from the own bank; nothing to read" % type(e).__name__)
            r.kv(status="WAITING", failures=0, waiting=1)
            return 0
        say("the switch: %s" % json.dumps({k: sw.get(k) for k in ("statements", "only", "except", "set_at", "set_by")}))
        if sw.get("statements") != "first":
            r.warn("the switch says %s: nothing to read" % sw.get("statements"))
            r.kv(status="WAITING", failures=0, waiting=1)
            return 0
        at = datetime.fromisoformat(str(sw.get("set_at")).replace("Z", "+00:00"))
        since = int(at.timestamp() * 1000)
        try:
            beat = body(S.HEARTBEAT)
            age = (now - datetime.fromisoformat(str(beat.get("generated_at")).replace("Z", "+00:00"))).total_seconds() / 3600
            check(age < 48 and (beat.get("statements") or {}).get("schema") == S.SCHEMA, "the own bank is alive: made %s (%.1f hours ago), version %s, statements %s, %s companies held" % (
                beat.get("generated_at"), age, beat.get("version"), beat.get("statements"), format(len(beat.get("tickers") or []), ",")))
        except Exception as e:                      # noqa: BLE001
            check(False, "the heartbeat could not be read: %s" % type(e).__name__)
        engines = list(sw.get("only") or [e for e in EVERYONE if e not in (sw.get("except") or [])])
        manifest = json.loads((ROOT / "engine-manifest.json").read_text(encoding="utf-8"))["engines"]
        by_name = {e.get("engine"): e for e in (manifest if isinstance(manifest, list) else [dict(v, engine=k) for k, v in manifest.items()])}

        r.section("2. each engine's own runs since the switch (%s UTC, %.1f hours ago)" % (at.strftime("%m-%d %H:%M"), (now - at).total_seconds() / 3600))
        ran, own_total = [], 0
        for fn in engines:
            group, short = "/aws/lambda/" + fn, fn.replace("justhodl-", "")

            def events(pattern, start=since, end=None, limit=60):
                try:
                    kw = {"logGroupName": group, "filterPattern": pattern, "startTime": start, "limit": limit}
                    if end:
                        kw["endTime"] = end
                    return logs.filter_log_events(**kw).get("events", [])
                except Exception as e:              # noqa: BLE001
                    say("   %s: its log could not be read (%s)" % (short, type(e).__name__))
                    return []

            def seconds(found):
                out = []
                for e in found:
                    m = re.search(r"Duration: ([\d.]+) ms", e["message"])
                    if m:
                        out.append(round(float(m.group(1)) / 1000, 1))
                return out
            runs = events("REPORT", limit=40)
            before = seconds(events("REPORT", start=since - 4 * 86400 * 1000, end=since, limit=40))[-4:]
            if not runs:
                waiting.append(short)
                say("%-22s has not run since the switch (its runs before took %s s)" % (short, before))
                continue
            bad = events(BAD, limit=20)
            door = [e["message"].strip() for e in events('"fmp-bankfirst"', limit=200)]
            best = {}
            for line in door:
                got = {k: int(v) for k, v in re.findall(r"\b(hits|own|stale|misses|unshaped|passthrough|bypassed|errors)=(\d+)", line)}
                if got.get("hits", -1) >= best.get("hits", -1):
                    best = got
            ran.append(short)
            own_total += best.get("own", 0)
            say("%-22s %d run(s), %d failure line(s); seconds %s (before: %s); the door: %s" % (short, len(runs), len(bad), seconds(runs)[-4:], before, best or "no line from the door"))
            if bad:
                fails.append("%s failed" % short)
                r.fail("   %s: last failure line: %s" % (short, clean(bad[-1]["message"].strip())[:300]))
            elif best and not best.get("own"):
                r.warn("   %s ran but took no answer from the own bank (it may have started before the switch was read, or asks no statement the bank holds)" % short)

        r.section("3. what they published: now beside the copy from before the switch")
        for fn in engines:
            short = fn.replace("justhodl-", "")
            if short not in ran:
                continue
            entry = by_name.get(fn) or {}
            keys = DOCS.get(fn) or [k for k in (entry.get("keys") or []) if isinstance(k, str) and k.startswith("data/") and k.endswith(".json") and "{" not in k and "*" not in k
                                    and "/_cache/" not in k][:MOST_KEYS]
            if not keys:                                             # an engine that writes a folder of documents: the two largest rewritten since the switch
                for pattern in entry.get("key_patterns") or []:
                    if not (isinstance(pattern, str) and pattern.startswith("data/") and pattern.endswith("/*.json")):
                        continue
                    try:
                        listed = s3.list_objects_v2(Bucket=BUCKET, Prefix=pattern[:-6], MaxKeys=1000).get("Contents", [])
                    except Exception:                                # noqa: BLE001
                        listed = []
                    fresh = sorted((o for o in listed if o["LastModified"] >= at), key=lambda o: -o["Size"])
                    say("%-22s writes %s: %d documents there, %d rewritten since the switch" % (short, pattern, len(listed), len(fresh)))
                    keys += [o["Key"] for o in fresh[:2]]
            if not keys:
                say("%-22s no single published document is named for it in the engine list" % short)
                continue
            for key in keys:
                try:
                    versions = [v for v in s3.list_object_versions(Bucket=BUCKET, Prefix=key, MaxKeys=40).get("Versions", []) if v["Key"] == key]
                    after = [v for v in versions if v["LastModified"] >= at]
                    prior = [v for v in versions if v["LastModified"] < at]
                    if not after:
                        say("%-22s %s: not rewritten since the switch" % (short, key))
                        continue
                    if not prior:
                        say("%-22s %s: rewritten, but no copy from before the switch is kept" % (short, key))
                        continue
                    new, old = body(key, after[0]["VersionId"]), body(key, prior[0]["VersionId"])
                    f_new, f_old = fields(new), fields(old)
                    n_new, n_old = leaves(new), leaves(old)
                    shared = [p for p in n_new if p in n_old]
                    moved = sum(1 for p in shared if abs(n_new[p] - n_old[p]) > 0.01 * max(abs(n_new[p]), abs(n_old[p]), 1e-9))
                    zeroed = sum(1 for p in shared if n_old[p] and not n_new[p])
                    tops = Counter(p.split("/")[1] for p in shared if abs(n_new[p] - n_old[p]) > 0.01 * max(abs(n_new[p]), abs(n_old[p]), 1e-9))
                    say("%-22s %s: %s -> %s bytes; fields gained %s, lost %s; numbers %d now, %d before, %d in both places: %d moved by more than 1%% (%.1f%%), %d went to 0; moved mostly under %s" % (
                        short, key, format(prior[0]["Size"], ","), format(after[0]["Size"], ","), sorted(f_new - f_old)[:6], sorted(f_old - f_new)[:6], len(n_new), len(n_old), len(shared), moved,
                        100.0 * moved / max(1, len(shared)), zeroed, tops.most_common(4)))
                    if f_old - f_new:
                        r.warn("   %s: %d field(s) the document had before are gone" % (key, len(f_old - f_new)))
                    two_before = prior[1] if len(prior) > 1 else None
                    if two_before:                                   # how much the same document moves on an ordinary day, for scale
                        older = leaves(body(key, two_before["VersionId"]))
                        both = [p for p in n_old if p in older]
                        usual = sum(1 for p in both if abs(n_old[p] - older[p]) > 0.01 * max(abs(n_old[p]), abs(older[p]), 1e-9))
                        say("%-22s    for scale, between its two runs before the switch: %d of %d numbers moved by more than 1%% (%.1f%%)" % ("", usual, len(both), 100.0 * usual / max(1, len(both))))
                except Exception as e:              # noqa: BLE001
                    say("%-22s %s: could not be compared (%s)" % (short, key, type(e).__name__))

        r.section("Verdict")
        say("ran since the switch: %s; not yet: %s; answers taken from the own bank in all: %d" % (ran or "none", waiting or "none", own_total))
        r.kv(status="RED" if fails else "WAITING" if waiting else "GREEN", failures=len(fails), waiting=len(waiting), ran=len(ran))
        if fails:
            sys.exit(1)
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)
