#!/usr/bin/env python3
"""ops 7210 - DRY RUN / measure: why justhodl-signal-fabric refuses to publish since 2026-12-02
("Complete Fabric output exceeds bound; no partial population published").

The engine's own code is loaded from the repository and run here with the size bound lifted and its four writes
caught in memory, so the documents it WOULD write are measured: total bytes against the 16 MiB bound, bytes per
top-level field, per ticker row, and the largest pieces two levels down. The sources it reads are listed with their
sizes. Beside it: the last documents it did publish.

Nothing is written; no function is invoked.
"""
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7210_signal_fabric_measure"
BUCKET = "justhodl-dashboard-live"
BOUND = 16 * 1024 * 1024


class Caught:
    def __init__(self, real):
        self.real, self.writes, self.reads = real, {}, {}

    def get_object(self, **kw):
        got = self.real.get_object(**kw)
        self.reads[kw.get("Key")] = got.get("ContentLength")
        return got

    def head_object(self, **kw):
        return self.real.head_object(**kw)

    def get_paginator(self, name):
        return self.real.get_paginator(name)

    def list_objects_v2(self, **kw):
        return self.real.list_objects_v2(**kw)

    def put_object(self, **kw):
        self.writes[kw["Key"]] = kw["Body"]
        return {}


def size(v):
    return len(json.dumps(v, separators=(",", ":"), default=str))


def breakdown(r, label, raw):
    doc = json.loads(raw)
    r.log("%s: %s B (%.1f%% of the bound), %d top-level fields" % (label, format(len(raw), ","), 100.0 * len(raw) / BOUND, len(doc)))
    parts = sorted(((size(v), k) for k, v in doc.items()), reverse=True)
    for n, k in parts[:9]:
        v = doc[k]
        extra = ""
        if isinstance(v, (dict, list)) and v:
            m = len(v)
            extra = " | %d entries, %s B each on average" % (m, format(n // m, ","))
            if isinstance(v, dict) and m <= 40:
                inner = sorted(((size(x), kk) for kk, x in v.items()), reverse=True)[:5]
                extra += " | largest inside: " + ", ".join("%s %s" % (kk[:28], format(nn, ",")) for nn, kk in inner)
        r.log("    %-28s %12s B%s" % (k[:28], format(n, ","), extra))
    return doc


def main():
    import boto3
    from ops_report import report
    real = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7210 - the signal fabric's documents against their 16 MiB bound (dry run, nothing written)")
        r.section("A. the last documents it published")
        for key in ("data/signal-fabric.json", "data/feature-bus.json", "data/fabric-events.json"):
            h = real.head_object(Bucket=BUCKET, Key=key)
            r.log("%s: written %s, %s B" % (key, h["LastModified"].isoformat()[:19], format(h["ContentLength"], ",")))

        r.section("B. what it would write today (its own code, bound lifted, writes caught)")
        spec = importlib.util.spec_from_file_location("fabric_now", str(ROOT / "aws/lambdas/justhodl-signal-fabric/source/lambda_function.py"))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        caught = Caught(real)
        mod.s3 = caught
        mod.MAX_BYTES = 1 << 30
        lines = []
        mod.print = lambda *a, **k: lines.append(" ".join(str(x) for x in a))
        t0 = time.time()
        try:
            out = mod.lambda_handler({}, None)
            r.log("ran %.0f s; returned %s" % (time.time() - t0, json.dumps(out)[:200]))
        except Exception as e:  # noqa: BLE001
            r.log("stopped after %.0f s: %s %s" % (time.time() - t0, type(e).__name__, str(e)[:200]))
        for line in lines[-6:]:
            r.log("  engine: " + line[:600])
        over = []
        docs = {}
        for key, raw in caught.writes.items():
            if len(raw) > BOUND:
                over.append(key)
            docs[key] = breakdown(r, key, raw)
        r.log("over the bound: %s" % (over or "none"))
        r.kv(over_the_bound=len(over), **{k.split("/")[-1].replace(".json", "").replace("-", "_")[:24] + "_bytes": len(v) for k, v in caught.writes.items()})

        r.section("C. the sources it read")
        for key, n in sorted(caught.reads.items(), key=lambda t: -(t[1] or 0))[:30]:
            r.log("    %-58s %12s B" % (str(key)[:58], format(n or 0, ",")))
        r.log("%d sources, %s B in all" % (len(caught.reads), format(sum(v or 0 for v in caught.reads.values()), ",")))

        r.section("D. where a ticker row's bytes go")
        fab = docs.get("data/signal-fabric.json") or {}
        bus = docs.get("data/feature-bus.json") or {}
        rows = fab.get("tickers") or []
        if rows:
            row = max(rows, key=size)
            r.log("signal-fabric: %d ticker rows; the largest is %s B; its fields: %s" % (
                len(rows), format(size(row), ","), ", ".join("%s %s" % (k, format(size(v), ",")) for k, v in sorted(row.items(), key=lambda t: -size(t[1]))[:8])))
            r.log("by_ticker repeats each row's engines: %s B (the rows' own engines: %s B)" % (
                format(size(fab.get("by_ticker")), ","), format(sum(size(x.get("engines")) for x in rows), ",")))
        tick = bus.get("tickers") or {}
        if tick:
            name, row = max(tick.items(), key=lambda t: size(t[1]))
            r.log("feature-bus: %d tickers; the largest row is %s B; its fields: %s" % (
                len(tick), format(size(row), ","), ", ".join("%s %s" % (k, format(size(v), ",")) for k, v in sorted(row.items(), key=lambda t: -size(t[1]))[:8])))
            r.log("research_evidence inside the bus rows: %s B in all" % format(sum(size(x.get("research_evidence")) for x in tick.values()), ","))
        shared = [k for k in fab if k in bus and size(fab[k]) > 50000]
        r.log("large fields carried in BOTH documents: %s" % ", ".join("%s %s" % (k, format(size(fab[k]), ",")) for k in shared))
        r.ok("measured")


if __name__ == "__main__":
    main()
