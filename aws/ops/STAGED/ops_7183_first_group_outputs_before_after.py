#!/usr/bin/env python3
"""ops 7183 - READ-ONLY: the first group's own documents, the last one written BEFORE the switch beside the one
written AFTER it (the bucket keeps versions), so a change of source that emptied or bent a document is seen.

For every engine named in the switch object's "only" list (ops 7181) and each of its main documents:
    size, when written, the top-level fields, how many rows every list / table holds, how many values are empty
before and after.  A document that lost a fifth of a list's rows, lost a field, or gained many empty values is named.
A day's market move changes values; this op judges the SHAPE of a document, and shows its first rows for the eye.

Nothing is written; no function is invoked.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7183_first_group_outputs_before_after"
BUCKET, SWITCH = "justhodl-dashboard-live", "data/warm/polygon-full/_switch.json"
DOCS = {
    "justhodl-corporate-actions": ["data/corporate-actions-index.json"],
    "justhodl-crypto-ma200": ["data/crypto-ma200.json"],
    "justhodl-etf-flows": ["data/etf-flows.json"],
    "justhodl-upside-radar": ["data/upside-radar.json"],
    "justhodl-supply-chain-graph": ["data/supply-chain-graph.json", "data/polygon-related-graph.json"],
    "justhodl-deal-scanner": ["data/deal-scanner.json"],
    "justhodl-market-internals": ["data/market-internals.json"],
    "justhodl-ma200-reclaim": ["data/ma200-reclaim.json"],
    "justhodl-risk-regime": ["data/risk-regime.json"],
    "justhodl-spx-ma": ["data/spx-ma.json"],
    "justhodl-sector-tilt": ["data/sector-tilt.json"],
    "justhodl-breadth-thrust": ["data/breadth-thrust.json"],
    "justhodl-asset-compass": ["data/asset-compass.json"],
    "justhodl-gap-metrics": ["data/gap-metrics.json"],
    "justhodl-price-redundancy": ["data/price-redundancy.json", "data/quote-health.json"],
    "justhodl-accumulation-radar": ["data/accumulation-radar.json"],
    "justhodl-tape-reader": ["data/tape-reader.json"],
    "justhodl-symbol-dictionary": ["data/symbol-dictionary.json"],
    "justhodl-financial-secretary": ["data/secretary-latest.json"],
}
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def shape(doc):
    """{path: rows} for every list / table two levels down, and the count of empty values in all."""
    sizes, empties, total = {}, 0, 0

    def walk(x, depth):
        nonlocal empties, total
        if isinstance(x, dict):
            for v in x.values():
                walk(v, depth + 1)
        elif isinstance(x, list):
            for v in x[:4000]:
                walk(v, depth + 1)
        else:
            total += 1
            if x is None or x == "" or (isinstance(x, float) and x != x):
                empties += 1

    def tables(x, path, depth):
        if depth > 2:
            return
        if isinstance(x, list):
            sizes[path or "(top)"] = len(x)
        elif isinstance(x, dict):
            if depth > 0 and len(x) >= 12 and all(isinstance(v, (dict, list)) for v in list(x.values())[:12]):
                sizes[path + "{}"] = len(x)
                return
            for k, v in x.items():
                tables(v, (path + "." if path else "") + str(k), depth + 1)

    walk(doc, 0)
    tables(doc, "", 0)
    return sizes, empties, total


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    named = []
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1700])      # noqa: E731
        now = datetime.now(timezone.utc)
        r.heading("7183 - the first group's documents before and after the switch (read-only), %s" % now.isoformat(timespec="minutes"))
        try:
            sw = json.loads(s3.get_object(Bucket=BUCKET, Key=SWITCH)["Body"].read())
        except Exception as e:                      # noqa: BLE001
            r.fail("no switch object (%s): nothing to compare" % type(e).__name__)
            return 1
        only = sw.get("only") if isinstance(sw.get("only"), list) else sorted(DOCS)
        at = datetime.fromisoformat(str(sw.get("set_at")).replace("Z", "+00:00"))
        say("the switch: massive=%s for %d engines, set %s" % (sw.get("massive"), len(only), at.isoformat(timespec="seconds")))

        def read(key, version):
            raw = s3.get_object(Bucket=BUCKET, Key=key, VersionId=version)["Body"].read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return json.loads(raw), len(raw)

        waiting, same, changed = [], [], []
        for fn in only:
            for key in DOCS.get(fn, []):
                try:
                    vs = [v for v in s3.list_object_versions(Bucket=BUCKET, Prefix=key, MaxKeys=60).get("Versions", []) if v["Key"] == key]
                except Exception as e:              # noqa: BLE001
                    say("   %s: versions could not be listed (%s)" % (key, type(e).__name__))
                    continue
                vs.sort(key=lambda v: v["LastModified"], reverse=True)
                after = [v for v in vs if v["LastModified"] > at]
                before = [v for v in vs if v["LastModified"] <= at]
                if not after:
                    waiting.append("%s (%s)" % (fn.replace("justhodl-", ""), vs[0]["LastModified"].strftime("%m-%d %H:%M") if vs else "no versions"))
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
                line = "%s  %s: before %s (%d bytes, %d values, %d empty) | after %s (%d bytes, %d values, %d empty)" % (
                    fn.replace("justhodl-", ""), key, before[0]["LastModified"].strftime("%m-%d %H:%M"), bn, tb, eb, after[0]["LastModified"].strftime("%m-%d %H:%M"), an, ta, ea)
                if notes:
                    changed.append(key)
                    named.append(key)
                    say("   CHANGED SHAPE  " + line)
                    for n in notes[:8]:
                        say("        " + n)
                else:
                    same.append(key)
                    say("   same shape     " + line)
                big = sorted(((n, p) for p, n in sa.items()), reverse=True)[:1]
                if big and isinstance(a, dict):
                    node = a
                    try:
                        for part in big[0][1].rstrip("{}").split("."):
                            node = node[part]
                        rows = list(node.items())[:2] if isinstance(node, dict) else node[:2]
                        say("        its largest table %s (%d rows), first rows now: %s" % (big[0][1], big[0][0], clean(json.dumps(rows, default=str))[:420]))
                    except Exception:               # noqa: BLE001
                        pass
        say("documents written since the switch: %d (same shape %d, changed shape %d); engines that have not run since: %s" % (len(same) + len(changed), len(same), len(changed), waiting))
        r.kv(same=len(same), changed=len(changed), waiting=len(waiting))
        (r.ok if not named else r.fail)("no document changed shape" if not named else "read each: %s" % named)
    return 0


if __name__ == "__main__":
    sys.exit(main())
