#!/usr/bin/env python3
"""ops 7274 - READ ONLY, re-runnable: the engines running with Massive OFF (the switch's "modes"), since the switch.

For every engine the switch names off:
  1. its own runs since the switch was set: how many, how many ended in an error, how long
  2. what the stand-in said in them: that Massive is off, and each kind of request it refused (the warehouse does not hold it)
  3. how often the engine itself met a refusal (counts of its own HTTP 403 / 404 / 429 lines)
  4. its document: the last version written BEFORE the switch beside the newest written AFTER it (the bucket keeps
     versions) - fields gone, a table that lost a fifth of its rows, more empty values, and what a dividend is waiting for
Nothing is written. No function is invoked. Massive is not asked.

The firm's book is private: of justhodl-factor-risk only counts are shown - no row, no log line of its own.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import importlib.util
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7274_massive_off_group_read"
BUCKET, SWITCH = "justhodl-dashboard-live", "data/warm/polygon-full/_switch.json"
DOCS = {
    "justhodl-breadth-thrust": ["data/breadth-thrust.json"],
    "justhodl-ma200-reclaim": ["data/ma200-reclaim.json"],
    "justhodl-supply-chain-graph": ["data/supply-chain-graph.json", "data/polygon-related-graph.json"],
    "justhodl-crypto-ma200": ["data/crypto-ma200.json"],
    "justhodl-corporate-actions": ["data/corporate-actions-index.json"],
    "justhodl-deal-scanner": ["data/deal-scanner.json"],
    "justhodl-factor-risk": ["data/factor-risk.json"],
    "justhodl-liquidity-profile": ["data/liquidity-profile.json"],
}
PRIVATE = {"justhodl-factor-risk"}
BAD = '?"Task timed out" ?"[ERROR]" ?"Traceback" ?"errorMessage" ?"Runtime.ExitError"'
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[0-9a-fA-F]{24,}\b"), "[hex]"), (re.compile(r"\b\d{12}\b"), "[account]")]


_NAMES = re.compile(r"/(ticker|tickers|options|related-companies|contracts|quotes|trades)/[^/\s?]+")


def no_names(text):
    """A stand-in line with every name taken out of its path: the stand-in's own rule lets a name that starts with a digit
    (6752.T) through, and a report is public while the firm's book is not."""
    return _NAMES.sub(r"/\1/<name>", str(text))


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ")


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def census(doc, field="pending_reason"):
    """{value: count} of one field wherever it sits in a document."""
    out = {}

    def walk(x):
        if isinstance(x, dict):
            if field in x and isinstance(x[field], (str, type(None))):
                out[str(x[field])] = out.get(str(x[field]), 0) + 1
            for v in x.values():
                walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)
    walk(doc)
    return out


def main():
    import boto3
    from ops_report import report
    shape = load("ops_7183").shape
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1700])      # noqa: E731
        now = datetime.now(timezone.utc)
        r.heading("7274 - the engines running with Massive off (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        try:
            sw = json.loads(s3.get_object(Bucket=BUCKET, Key=SWITCH)["Body"].read())
        except Exception as e:                      # noqa: BLE001
            r.fail("no switch object (%s)" % type(e).__name__)
            return 1
        off = sorted(k for k, v in (sw.get("modes") or {}).items() if str(v).lower() == "off")
        if str(sw.get("massive")).lower() == "off":
            say("the switch says off for the whole fleet (except %s; own modes %s): this op reads the engines it knows documents for" % (sw.get("except"), sw.get("modes")))
            off = sorted(set(off) | set(DOCS))
        if not off:
            r.warn("the switch names nobody off (massive=%s, set_by %s at %s): nothing to read" % (sw.get("massive"), sw.get("set_by"), sw.get("set_at")))
            return 0
        at = datetime.fromisoformat(str(sw.get("set_at")).replace("Z", "+00:00"))
        since = int(at.timestamp() * 1000)
        say("the switch: massive=%s, %d engine(s) off, set %s UTC by %s (%.1f h ago)" % (sw.get("massive"), len(off), at.strftime("%m-%d %H:%M"), sw.get("set_by"), (now - at).total_seconds() / 3600))

        ran_off, waiting, refused_kinds, named = [], [], {}, []
        for fn in off:
            group, short = "/aws/lambda/" + fn, fn.replace("justhodl-", "")
            r.section(short)

            def events(pattern, limit=60):
                try:
                    return logs.filter_log_events(logGroupName=group, filterPattern=pattern, startTime=since, limit=limit).get("events", [])
                except Exception as e:              # noqa: BLE001
                    say("   its log could not be read (%s)" % type(e).__name__)
                    return []
            runs = events("REPORT", 50)
            if not runs:
                waiting.append(short)
                say("   has not run since the switch")
                continue
            secs = []
            for e in runs:
                m = re.search(r"Duration: ([\d.]+) ms", e["message"])
                if m:
                    secs.append(float(m.group(1)) / 1000)
            bad = events(BAD, 20)
            said = [no_names(e["message"].strip()) for e in events('"massive-standin"', 80)]
            is_off = any("Massive is off: the warehouse answers alone" in x for x in said)
            kinds = sorted({m.group(1) for x in said for m in [re.search(r"Massive is off: nothing held for (\S+) - refused here", x)] if m})
            sent = sorted({m.group(1) for x in said for m in [re.search(r"nothing held for (\S+) - Massive asked", x)] if m})
            counts = {code: len(events('"HTTP" "%s"' % code, 200)) for code in ("403", "404", "429")}
            say("   %d run(s) since the switch, %d failure line(s); seconds %s; first %s UTC, last %s UTC" % (
                len(runs), len(bad), [round(x, 1) for x in secs[-4:]],
                datetime.fromtimestamp(runs[0]["timestamp"] / 1000, tz=timezone.utc).strftime("%m-%d %H:%M"), datetime.fromtimestamp(runs[-1]["timestamp"] / 1000, tz=timezone.utc).strftime("%m-%d %H:%M")))
            say("   the stand-in: %s; refused (the warehouse does not hold it): %s%s" % (
                "Massive is OFF" if is_off else "NO off line (%d stand-in lines) - the run may have started before the switch was read" % len(said), kinds or "nothing",
                ("; STILL SENT ON to Massive: %s" % sent) if sent else ""))
            say("   the engine's own lines naming an HTTP status: %s" % counts)
            if bad and fn not in PRIVATE:
                say("   last failure line: %s" % bad[-1]["message"].strip()[:300])
            if is_off:
                ran_off.append(short)
            for k in kinds:
                refused_kinds.setdefault(k, set()).add(short)

            def read(key, version):
                raw = s3.get_object(Bucket=BUCKET, Key=key, VersionId=version)["Body"].read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                return json.loads(raw), len(raw)
            for key in DOCS.get(fn, []):
                try:
                    vs = [v for v in s3.list_object_versions(Bucket=BUCKET, Prefix=key, MaxKeys=60).get("Versions", []) if v["Key"] == key]
                except Exception as e:              # noqa: BLE001
                    say("   %s: versions could not be listed (%s)" % (key, type(e).__name__))
                    continue
                vs.sort(key=lambda v: v["LastModified"], reverse=True)
                after, before = [v for v in vs if v["LastModified"] > at], [v for v in vs if v["LastModified"] <= at]
                if not after:
                    say("   %s: not written since the switch (newest %s)" % (key, vs[0]["LastModified"].strftime("%m-%d %H:%M") if vs else "no versions"))
                    continue
                if not before:
                    say("   %s: written after the switch, no earlier version kept" % key)
                    continue
                try:
                    (a, an), (b, bn) = read(key, after[0]["VersionId"]), read(key, before[0]["VersionId"])
                except Exception as e:              # noqa: BLE001
                    say("   %s: could not be read (%s)" % (key, type(e).__name__))
                    continue
                (sa, ea, ta), (sb, eb, tb) = shape(a), shape(b)
                notes = []
                if isinstance(a, dict) and isinstance(b, dict):
                    lost = sorted(set(b) - set(a))
                    if lost:
                        notes.append("fields gone: %s" % lost[:8])
                for path, nb in sorted(sb.items()):
                    na = sa.get(path)
                    if na is None:
                        if nb >= 5:
                            notes.append("%s: %d rows -> gone" % (path, nb))
                    elif nb >= 5 and na < 0.8 * nb:
                        notes.append("%s: %d rows -> %d" % (path, nb, na))
                if tb and ta and (ea / ta) > (eb / tb) + 0.03:
                    notes.append("empty values %.1f%% -> %.1f%%" % (100.0 * eb / tb, 100.0 * ea / ta))
                if an < 0.7 * bn:
                    notes.append("size %d -> %d bytes" % (bn, an))
                say("   %s  %s: before %s (%d bytes, %d values, %d empty) | after %s (%d bytes, %d values, %d empty)" % (
                    "CHANGED SHAPE" if notes else "same shape   ", key, before[0]["LastModified"].strftime("%m-%d %H:%M"), bn, tb, eb, after[0]["LastModified"].strftime("%m-%d %H:%M"), an, ta, ea))
                for n in notes[:8]:
                    say("        " + n)
                if notes:
                    named.append(key)
                tables = sorted(((n, p) for p, n in sa.items()), reverse=True)[:4]
                say("        its tables now: %s | before: %s" % (["%s %d" % (p, n) for n, p in tables], ["%s %s" % (p, sb.get(p)) for _n, p in tables]))
                pend_b, pend_a = census(b), census(a)
                if pend_b or pend_a:
                    say("        what a dividend's factor is waiting for, before -> after: %s -> %s" % (json.dumps(pend_b, sort_keys=True), json.dumps(pend_a, sort_keys=True)))
                if isinstance(a, dict) and isinstance(b, dict):
                    tops = {k: (b.get(k), a.get(k)) for k in a if isinstance(a.get(k), (str, int, float, bool)) and not isinstance(b.get(k), (dict, list)) and k not in ("generated_at", "updated_at", "elapsed_s", "duration_s")}
                    if fn not in PRIVATE:
                        say("        its own top-level figures, before -> after: %s" % json.dumps({k: v for k, v in list(tops.items())[:14]}, default=str)[:900])
        r.section("together")
        say("ran with Massive off: %s; not run yet: %s" % (ran_off or "nobody yet", waiting or "nobody"))
        for kind, who in sorted(refused_kinds.items()):
            say("   refused (the warehouse does not hold it): %s  <- %s" % (kind, ", ".join(sorted(who))))
        r.kv(off=len(off), ran_off=len(ran_off), waiting=len(waiting), refused_kinds=len(refused_kinds), changed_shape=len(named))
        (r.ok if not named else r.warn)("no document changed shape" if not named else "read each: %s" % named)
    return 0


if __name__ == "__main__":
    sys.exit(main())
