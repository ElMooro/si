#!/usr/bin/env python3
"""ops 7214 - READ ONLY: why four of the signal fabric's sources contribute no stance.

The fabric reads ten engines' documents; today only trend-reversal, AI re-rating and Congress put anything on a
ticker. For each source this op shows what the fabric's adapter expects against what the document really carries:
the collections in the document and their sizes, the collection the adapter picked, the fields of a row, and the
numbers in the field the adapter's rule tests (how many rows have it, its range, how many pass the rule).

The fabric's own code is run in memory (writes caught) to take its counts. Nothing is written; nothing is invoked.
"""
from pathlib import Path
import importlib.util
import io
import json
import statistics
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7214_signal_fabric_adapters"
RULES = {   # engine: (fields the rule reads, what passes)
    "trend-reversal": (("reversal_score",), "score >= 15 and a TOP_FORMING / BOTTOM_FORMING direction"),
    "ai-rerating": (("composite",), "composite >= 55"),
    "magic-formula": (("rank", "magic_rank"), "integer rank <= 30"),
    "opportunities": (("go_score", "score", "composite"), "score >= 60 (0-100)"),
    "insider-clusters": (("insiders", "n_insiders", "cluster_size"), "integer count >= 2"),
    "squeeze-fuel": (("squeeze_score",), "squeeze_score >= 6 (0-100)"),
}


class Caught:
    def __init__(self, real):
        self.real, self.writes, self.raw = real, {}, {}

    def get_object(self, **kw):
        got = self.real.get_object(**kw)
        raw = got["Body"].read()
        self.raw[kw.get("Key")] = raw
        return dict({k: v for k, v in got.items() if k != "Body"}, Body=io.BytesIO(raw))

    def put_object(self, **kw):
        self.writes[kw["Key"]] = kw["Body"]
        return {}


def main():
    import boto3
    from ops_report import report
    real = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7214 - what each of the fabric's sources carries against what its adapter expects (read only)")
        spec = importlib.util.spec_from_file_location("fabric_now", str(ROOT / "aws/lambdas/justhodl-signal-fabric/source/lambda_function.py"))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        db = Caught(real)
        mod.s3 = db
        mod.print = lambda *a, **k: None
        mod.lambda_handler({}, None)
        fab = json.loads(db.writes["data/signal-fabric.json"])
        import fabric_numeric
        by_source = {}
        for key, keys, _fn, engine in mod.ADAPTERS:
            by_source[engine] = (key, keys)
        for engine, ctx in sorted((fab.get("source_context") or {}).items()):
            base = engine.split("/")[0]
            key, keys = by_source.get(base, (ctx.get("source"), ()))
            r.section("%s  <-  %s" % (engine, ctx.get("source")))
            r.log("adapter looks for a collection named %s; picked %r (%s); rows %s; rows that became a stance %s" % (
                list(keys) or "(sub-object)", ctx.get("collection"), ctx.get("status"), ctx.get("selected_count"), ctx.get("candidate_count")))
            try:
                doc = json.loads(db.raw.get(ctx.get("source")) or b"null")
            except Exception:  # noqa: BLE001
                doc = None
            if isinstance(doc, dict):
                cols = sorted(((len(v), k) for k, v in doc.items() if isinstance(v, (list, dict)) and v), reverse=True)[:8]
                r.log("collections in the document: %s" % ", ".join("%s (%s %d)" % (k, "list" if isinstance(doc[k], list) else "object", n) for n, k in cols))
                r.log("document written %s; generated_at %s" % (str((fab["source_context"][engine].get("packet_ref") or {}).get("last_modified"))[:19], str(doc.get("generated_at") or doc.get("generated") or doc.get("as_of"))[:19]))
            rows = [o.get("record") for o in ctx.get("occurrences") or [] if isinstance(o.get("record"), dict)]
            if not rows:
                continue
            names = {}
            for row in rows:
                for k in row:
                    names[k] = names.get(k, 0) + 1
            r.log("fields of a row (in how many rows): %s" % ", ".join("%s %d" % (k, n) for k, n in sorted(names.items(), key=lambda t: -t[1])[:22]))
            fields, rule = RULES.get(base, ((), ""))
            if not fields:
                continue
            for f in fields:
                vals = [row.get(f) for row in rows if f in row]
                nums = [v for v in vals if isinstance(v, (int, float)) and not isinstance(v, bool)]
                if vals:
                    r.log("rule field %-14s present in %d rows; numeric %d; %s" % (f, len(vals), len(nums),
                          ("min %s / median %s / max %s" % (round(min(nums), 3), round(statistics.median(nums), 3), round(max(nums), 3))) if nums else "example %r" % (vals[0],)))
                else:
                    r.log("rule field %-14s present in 0 rows" % f)
            passed = sum(1 for row in rows if fabric_numeric.stance(base, row) is not None)
            ident = sum(1 for row in rows if fabric_numeric.symbol(row) is not None)
            r.log("rule: %s -> %d of %d rows pass; rows with a usable ticker %d" % (rule, passed, len(rows), ident))
            if passed and not ctx.get("candidate_count"):
                r.log("  (rows pass the rule but none became a stance: identity)")
        r.kv(sources=len(fab.get("source_context") or {}), tickers=fab.get("n_tickers"), source_stats=json.dumps(fab.get("source_stats")))
        r.ok("measured")


if __name__ == "__main__":
    main()
