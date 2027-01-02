#!/usr/bin/env python3
"""ops 7211 - DRY RUN of justhodl-signal-fabric 2.3 (sources by reference) against 2.2, on today's real sources.

Both versions of the engine's code are loaded here and run on THE SAME bytes (every source is read from the bucket
once and served to both from memory). Their four writes are caught in memory. 2.2 runs with the size bound lifted, so
what it would have published can be compared; 2.3 runs under the real bound.

Reported: each document's size against the 16 MiB bound; that every field a reader uses - ticker rows, engines,
occurrences, conflicts, counts, the bus rows - is IDENTICAL between the two versions; what the references carry;
and that the readers' own code accepts the new documents.

Nothing is written; no function is invoked. Re-runnable.
"""
from pathlib import Path
import importlib.util
import io
import json
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7211_signal_fabric_dry_run"
BUCKET = "justhodl-dashboard-live"
BOUND = 16 * 1024 * 1024
SOURCE = "aws/lambdas/justhodl-signal-fabric/source/lambda_function.py"
OLD_COMMIT = "aca6ff8f"          # the last commit carrying 2.2


class Shared:
    """Reads the bucket once per key and serves the same bytes to every caller; catches writes."""
    cache = {}

    def __init__(self, real):
        self.real, self.writes = real, {}

    def get_object(self, **kw):
        key = kw.get("Key")
        if key not in Shared.cache:
            try:
                got = self.real.get_object(**kw)
                Shared.cache[key] = ({k: v for k, v in got.items() if k != "Body"}, got["Body"].read())
            except Exception as e:  # noqa: BLE001
                Shared.cache[key] = (e, None)
        meta, raw = Shared.cache[key]
        if isinstance(meta, Exception):
            raise meta
        return dict(meta, Body=io.BytesIO(raw))

    def put_object(self, **kw):
        self.writes[kw["Key"]] = kw["Body"]
        return {}


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def run(mod, real, lift):
    db, lines = Shared(real), []
    mod.s3 = db
    if lift:
        mod.MAX_BYTES = 1 << 30
    mod.print = lambda *a, **k: lines.append(" ".join(str(x) for x in a))
    t0 = time.time()
    try:
        mod.lambda_handler({}, None)
        how = "ran %.0f s" % (time.time() - t0)
    except Exception as e:  # noqa: BLE001
        how = "STOPPED after %.0f s: %s %s" % (time.time() - t0, type(e).__name__, str(e)[:160])
    return db.writes, lines, how


def size(v):
    return len(json.dumps(v, separators=(",", ":"), default=str))


def main():
    import boto3
    from ops_report import report
    real = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7211 - signal fabric 2.3 against 2.2 on today's sources (dry run, nothing written)")
        old_text = subprocess.run(["git", "show", OLD_COMMIT + ":" + SOURCE], cwd=str(ROOT), capture_output=True, text=True, check=True).stdout
        tmp = Path(tempfile.mkdtemp()) / "fabric_22.py"
        tmp.write_text(old_text, encoding="utf-8")
        old, new = load(tmp, "fabric_22"), load(ROOT / SOURCE, "fabric_23")
        r.log("2.2 from commit %s (%d lines); 2.3 from the repository (%d lines, VERSION %s)" % (
            OLD_COMMIT, old_text.count("\n"), (ROOT / SOURCE).read_text(encoding="utf-8").count("\n"), getattr(new, "VERSION", "?")))

        r.section("A. the two runs")
        w_old, l_old, how_old = run(old, real, True)
        w_new, l_new, how_new = run(new, real, False)
        r.log("2.2 (bound lifted): %s; %d writes" % (how_old, len(w_old)))
        r.log("2.3 (real bound):   %s; %d writes" % (how_new, len(w_new)))
        for line in l_new[-2:]:
            r.log("  2.3 says: " + line[:700])
        bad = []
        if len(w_new) != 4:
            bad.append("2.3 did not publish its four documents")

        r.section("B. sizes against the 16 MiB bound")
        for key in sorted(set(w_old) | set(w_new)):
            a, b = len(w_old.get(key, b"")), len(w_new.get(key, b""))
            r.log("%-40s 2.2 %12s B (%5.1f%%)   2.3 %12s B (%5.1f%%)" % (key, format(a, ","), 100.0 * a / BOUND, format(b, ","), 100.0 * b / BOUND))
            if b > 0.6 * BOUND:
                bad.append("%s is past 60%% of the bound" % key)
        docs_old = {k: json.loads(v) for k, v in w_old.items()}
        docs_new = {k: json.loads(v) for k, v in w_new.items()}
        fab_o, fab_n = docs_old.get("data/signal-fabric.json") or {}, docs_new.get("data/signal-fabric.json") or {}
        bus_o, bus_n = docs_old.get("data/feature-bus.json") or {}, docs_new.get("data/feature-bus.json") or {}
        for label, doc in (("signal-fabric 2.3", fab_n), ("feature-bus 2.3", bus_n)):
            parts = sorted(((size(v), k) for k, v in doc.items()), reverse=True)[:6]
            r.log("%s, largest fields: %s" % (label, ", ".join("%s %s" % (k, format(n, ",")) for n, k in parts)))

        r.section("C. what a reader uses is identical between the two versions")
        same = []
        for label, a, b in (
                ("signal-fabric tickers (rows, engines, occurrences)", fab_o.get("tickers"), fab_n.get("tickers")),
                ("signal-fabric by_ticker", fab_o.get("by_ticker"), fab_n.get("by_ticker")),
                ("signal-fabric conflicts", fab_o.get("conflicts"), fab_n.get("conflicts")),
                ("signal-fabric source_stats", fab_o.get("source_stats"), fab_n.get("source_stats")),
                ("signal-fabric n_tickers / n_conflicts", (fab_o.get("n_tickers"), fab_o.get("n_conflicts")), (fab_n.get("n_tickers"), fab_n.get("n_conflicts"))),
                ("signal-fabric weights + their inputs", (fab_o.get("weight_context"), fab_o.get("weight_inputs")), (fab_n.get("weight_context"), fab_n.get("weight_inputs"))),
                ("signal-fabric news / congress / holdings context", [fab_o.get(k) for k in ("news_context", "congress_context", "holdings_context")], [fab_n.get(k) for k in ("news_context", "congress_context", "holdings_context")]),
                ("feature-bus tickers (per-ticker rows)", bus_o.get("tickers"), bus_n.get("tickers")),
                ("feature-bus integration note", bus_o.get("integration"), bus_n.get("integration")),
                ("fabric-events", {k: v for k, v in (docs_old.get("data/fabric-events.json") or {}).items() if k != "generated_at"},
                 {k: v for k, v in (docs_new.get("data/fabric-events.json") or {}).items() if k not in ("generated_at", "source_packets")})):
            ok = a == b and a is not None
            same.append(ok)
            r.log("%-52s %s" % (label, "identical" if ok else "DIFFERENT"))
            if not ok:
                bad.append(label + " differs")
        occ_ok, n_occ = True, 0
        for name, ctx in (fab_o.get("source_context") or {}).items():
            other = (fab_n.get("source_context") or {}).get(name) or {}
            n_occ += len(ctx.get("occurrences") or [])
            keep = [k for k in ctx if k != "packet"]
            if any(ctx.get(k) != other.get(k) for k in keep):
                occ_ok = False
                bad.append("source_context %s differs beyond its packet" % name)
        r.log("%-52s %s (%d sources, %s row occurrences)" % ("every source's occurrences, status, counts", "identical" if occ_ok else "DIFFERENT", len(fab_o.get("source_context") or {}), format(n_occ, ",")))
        co, cn = fab_o.get("compound_context") or {}, fab_n.get("compound_context") or {}
        comp_ok = all(co.get(k) == cn.get(k) for k in co if k not in ("packet", "receipt")) and (co.get("receipt") or {}).get("source_sha256") == (cn.get("receipt") or {}).get("source_sha256")
        r.log("%-52s %s (%d occurrences)" % ("compound context beyond its packet", "identical" if comp_ok else "DIFFERENT", len(cn.get("occurrences") or [])))
        if not comp_ok:
            bad.append("compound context differs")
        flags = ("calls_eligible", "sizing_eligible", "forecast_qualified", "ranking_eligible", "current_vote_eligible", "source_freshness_qualified", "source_replay_performed")
        flag_ok = all(fab_o.get(f) == fab_n.get(f) and bus_o.get(f) == bus_n.get(f) for f in flags)
        r.log("%-52s %s" % ("boundary flags", "identical" if flag_ok else "DIFFERENT"))
        if not flag_ok:
            bad.append("boundary flags differ")
        gone = sorted(k for k in fab_o if k not in fab_n) + sorted(k for k in bus_o if k not in bus_n)
        r.log("top-level fields 2.2 had that 2.3 lacks: %s; new in 2.3: %s" % (gone or "none", sorted(k for k in fab_n if k not in fab_o) or "none"))
        if gone:
            bad.append("a top-level field is gone")

        r.section("D. what the references carry")
        refs = {name: (ctx.get("packet_ref") or {}) for name, ctx in (fab_n.get("source_context") or {}).items()}
        refs["short-interest"] = (fab_n.get("short_interest_context") or {}).get("packet_ref") or {}
        refs["compound"] = cn.get("packet_ref") or {}
        with_version = sum(1 for v in refs.values() if v.get("version_id"))
        received = sum(1 for v in refs.values() if v.get("status") == "received")
        r.log("%d references: %d received, %d carry the stored version, %d carry a SHA-256 of the bytes read" % (
            len(refs), received, with_version, sum(1 for v in refs.values() if isinstance(v.get("sha256"), str) and len(v["sha256"]) == 64)))
        for name, v in sorted(refs.items()):
            raw = Shared.cache.get(v.get("source"), (None, None))[1]
            import hashlib
            match = raw is not None and v.get("sha256") == hashlib.sha256(raw).hexdigest() and v.get("bytes") == len(raw)
            r.log("    %-22s %-34s %12s B  %s  %s" % (name[:22], str(v.get("source"))[:34], format(v.get("bytes") or 0, ","), v.get("status"),
                                                   "matches the bytes read" if match else ("no receipt" if v.get("status") != "received" else "DOES NOT MATCH")))
            if v.get("status") == "received" and not match:
                bad.append("reference %s does not match the bytes read" % name)
        whole = [name for name, ctx in list((fab_n.get("source_context") or {}).items()) + [("short", fab_n.get("short_interest_context") or {}), ("compound", cn)] if "packet" in ctx]
        r.log("whole copies of a source left in 2.3: %s" % (whole or "none"))
        if whole:
            bad.append("a whole copy is still embedded")
        labels = max((size(ctx.get("packet_scalars")) for ctx in (fab_n.get("source_context") or {}).values()), default=0)
        r.log("largest reference label (top-level scalars): %s B" % format(labels, ","))

        r.section("E. the readers' own code on the new documents")
        try:
            import fabric_numeric
            ctx = fabric_numeric.consumer_context(bus_n)
            feat = ctx["packet"].get("tickers") if isinstance(ctx.get("packet"), dict) else None
            r.log("best-setups' reader (fabric_numeric.consumer_context): %d ticker rows; learning_weight_eligible %s" % (len(feat or {}), ctx.get("learning_weight_eligible")))
            if not feat or feat != bus_o.get("tickers"):
                bad.append("best-setups' reader does not get the same rows")
        except Exception as e:  # noqa: BLE001
            bad.append("best-setups' reader failed")
            r.log("best-setups' reader: %s %s" % (type(e).__name__, str(e)[:160]))
        syms_o = [t["ticker"] for t in (fab_o.get("tickers") or [])[:120]]
        syms_n = [t["ticker"] for t in (fab_n.get("tickers") or [])[:120]]
        r.log("tiingo-news / shadow-lab reader (first 120 tickers in order): %s (%d)" % ("identical" if syms_o == syms_n and syms_n else "DIFFERENT", len(syms_n)))
        kinds = sorted({str(e.get("kind", "")).upper() for t in (fab_n.get("tickers") or [])[:50] for e in t.get("engines") or []})
        r.log("methodology-scout reader: %d bus fields on a row, engine kinds %s" % (len(next(iter((bus_n.get("tickers") or {"": {}}).values()))), kinds[:8]))
        if syms_o != syms_n or not syms_n:
            bad.append("ticker order differs")
        for key in ("data/best-setups.json",):
            try:
                h = real.head_object(Bucket=BUCKET, Key=key)
                r.log("%s today: %s B, written %s (it embeds the bus it read; its next run will carry the smaller one)" % (key, format(h["ContentLength"], ","), h["LastModified"].isoformat()[:19]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (key, type(e).__name__))

        r.kv(writes_23=len(w_new), fabric_bytes_22=len(w_old.get("data/signal-fabric.json", b"")), fabric_bytes_23=len(w_new.get("data/signal-fabric.json", b"")),
             bus_bytes_22=len(w_old.get("data/feature-bus.json", b"")), bus_bytes_23=len(w_new.get("data/feature-bus.json", b"")),
             tickers=len(fab_n.get("tickers") or []), references=len(refs), references_with_version=with_version, problems=len(bad))
        if bad:
            for b in bad:
                r.fail(b)
        else:
            r.ok("2.3 publishes all four documents under the bound; everything a reader uses is identical to 2.2")


if __name__ == "__main__":
    main()
