#!/usr/bin/env python3
"""ops 7216 - DRY RUN of justhodl-signal-fabric 2.4 (three adapters read today's documents) against 2.3.

Both versions - the engine's code AND the shared rule module each was written with - are loaded here and run on THE
SAME bytes (every source is read from the bucket once and served to both from memory). Writes are caught in memory;
both run under the real 16 MiB bound.

Reported: what each engine now contributes; that nothing 2.3 published is lost or changed for the engines whose
adapter did not change; how many tickers now carry two or more engines; a sample of rows; the documents' sizes and
where the bytes go; the readers' own code on the new documents.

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
NAME = "ops_7216_signal_fabric_adapters_dry_run"
BUCKET = "justhodl-dashboard-live"
BOUND = 16 * 1024 * 1024
SOURCE = "aws/lambdas/justhodl-signal-fabric/source/lambda_function.py"
OLD_COMMIT = "e844b947"          # the deploy commit carrying 2.3
RULES = "aws/shared/fabric_numeric.py"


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
        r.heading("ops 7216 - signal fabric 2.4 against 2.3 on today's sources (dry run, nothing written)")
        tmp = Path(tempfile.mkdtemp())
        for path, name in ((SOURCE, "fabric_23.py"), (RULES, "fabric_numeric.py")):
            text = subprocess.run(["git", "show", OLD_COMMIT + ":" + path], cwd=str(ROOT), capture_output=True, text=True, check=True).stdout
            (tmp / name).write_text(text, encoding="utf-8")
        sys.path.insert(0, str(tmp))                      # 2.3 runs with the rule module of its own commit
        old = load(tmp / "fabric_23.py", "fabric_23")
        w_old, l_old, how_old = run(old, real, False)
        sys.path.remove(str(tmp))
        for name in ("fabric_numeric",):
            sys.modules.pop(name, None)
        new = load(ROOT / SOURCE, "fabric_24")
        import fabric_numeric
        r.log("2.3 from commit %s with its own rule module; 2.4 from the repository (VERSION %s; rule module has ordinals: %s)" % (
            OLD_COMMIT, getattr(new, "VERSION", "?"), hasattr(fabric_numeric, "ordinals")))

        r.section("A. the two runs")
        w_new, l_new, how_new = run(new, real, False)
        r.log("2.3: %s; %d writes" % (how_old, len(w_old)))
        r.log("2.4: %s; %d writes" % (how_new, len(w_new)))
        for line in l_new[-2:]:
            r.log("  2.4 says: " + line[:900])
        bad = []
        if len(w_new) != 4 or len(w_old) != 4:
            bad.append("a version did not publish its four documents")
            for b in bad:
                r.fail(b)
            return
        fab_o, fab_n = json.loads(w_old["data/signal-fabric.json"]), json.loads(w_new["data/signal-fabric.json"])
        bus_o, bus_n = json.loads(w_old["data/feature-bus.json"]), json.loads(w_new["data/feature-bus.json"])

        r.section("B. what each engine contributes")
        so, sn = fab_o.get("source_stats") or {}, fab_n.get("source_stats") or {}
        for engine in sorted(set(so) | set(sn)):
            ctx = (fab_n.get("source_context") or {}).get(engine) or {}
            r.log("    %-20s 2.3: %4s   2.4: %4s   %s" % (engine, so.get(engine), sn.get(engine),
                  ("reads %r: %s rows, %s became a stance%s" % (ctx.get("collection"), ctx.get("selected_count"), ctx.get("candidate_count"),
                                                                 ("; " + ctx["row_rank_basis"]) if ctx.get("row_rank_basis") else "")) if ctx else ""))
        rows_o = {t["ticker"]: t for t in fab_o.get("tickers") or []}
        rows_n = {t["ticker"]: t for t in fab_n.get("tickers") or []}
        r.log("tickers: 2.3 %d -> 2.4 %d (new %d, gone %d)" % (len(rows_o), len(rows_n), len(set(rows_n) - set(rows_o)), len(set(rows_o) - set(rows_n))))
        if set(rows_o) - set(rows_n):
            bad.append("a ticker 2.3 published is gone")

        def depth(rows):
            out = {}
            for t in rows.values():
                out[t["n_engines"]] = out.get(t["n_engines"], 0) + 1
            return dict(sorted(out.items()))
        r.log("tickers by number of engines: 2.3 %s -> 2.4 %s" % (depth(rows_o), depth(rows_n)))
        r.log("conflicts (engines pulling opposite ways): 2.3 %s -> 2.4 %s" % (fab_o.get("n_conflicts"), fab_n.get("n_conflicts")))

        r.section("C. nothing 2.3 said is changed for the adapters left alone")
        untouched = ("trend-reversal", "ai-rerating", "congress-direct")
        diff = 0

        def said(e):        # a stance without the place its row is kept (2.3: a copy of the row; 2.4: where the row is)
            return dict(e, provenance={k: v for k, v in e["provenance"].items() if k not in ("record", "record_at")})
        occ = {name: ctx.get("occurrences") or [] for name, ctx in (fab_n.get("source_context") or {}).items()}
        rows_kept = True
        for sym, t in rows_o.items():
            a = [said(e) for e in t["engines"] if e["engine"] in untouched]
            b = [said(e) for e in rows_n.get(sym, {}).get("engines", []) if e["engine"] in untouched]
            if a != b:
                diff += 1
            for e_old, e_new in zip([e for e in t["engines"] if e["engine"] in untouched], [e for e in rows_n.get(sym, {}).get("engines", []) if e["engine"] in untouched]):
                name, n = e_new["provenance"]["record_at"][len("source_context/"):].rsplit("/occurrences/", 1)
                if occ.get(name, [{}] * (int(n) + 1))[int(n)].get("record") != e_old["provenance"].get("record"):
                    rows_kept = False
        r.log("stances of trend-reversal, AI re-rating and Congress, ticker by ticker: %s" % ("identical on all %d tickers" % len(rows_o) if not diff else "DIFFERENT on %d" % diff))
        if diff:
            bad.append("an untouched adapter's stance changed")
        r.log("the row behind each of those stances, found where 2.4 says it is kept: %s" % ("the same row 2.3 carried, on every one" if rows_kept else "DIFFERENT"))
        if not rows_kept:
            bad.append("a stance's row is not where it is said to be")
        for name in ("trend-reversal", "ai-rerating", "congress-direct/senate", "congress-direct/house", "squeeze-fuel"):
            a, b = (fab_o.get("source_context") or {}).get(name), (fab_n.get("source_context") or {}).get(name)
            if a != b:
                bad.append("source context of %s changed" % name)
        r.log("their source contexts (references, occurrences, counts): %s" % ("identical" if not any("source context" in x for x in bad) else "DIFFERENT"))
        def steady(doc, k):     # the compound context stamps the second it was read
            v = doc.get(k)
            if k == "compound_context" and isinstance(v, dict):
                v = dict(v, receipt={a: b for a, b in (v.get("receipt") or {}).items() if a != "received_at"})
            return v
        same = all(steady(fab_o, k) == steady(fab_n, k) and steady(bus_o, k) == steady(bus_n, k) for k in (
            "calls_eligible", "sizing_eligible", "forecast_qualified", "ranking_eligible", "current_vote_eligible", "source_freshness_qualified",
            "weight_inputs", "compound_context", "short_interest_context", "congress_context", "news_context", "holdings_context"))
        r.log("boundary flags, weights' inputs and the other contexts: %s" % ("identical" if same else "DIFFERENT"))
        if not same:
            bad.append("a flag or context changed")
        r.log("top-level fields gone: %s; new: %s" % (sorted(k for k in fab_o if k not in fab_n) or "none", sorted(k for k in fab_n if k not in fab_o) or "none"))

        r.section("D. the strongest agreement, and a few new rows")
        top = sorted(rows_n.values(), key=lambda t: (-t["n_engines"], -abs(t.get("fabric_score") or 0), t["ticker"]))[:14]
        for t in top:
            r.log("    %-6s %d engines  %-4s score %-6s agreement %s%%  | %s" % (
                t["ticker"], t["n_engines"], t.get("net_direction"), t.get("fabric_score"), t.get("agreement_pct"),
                "; ".join("%s: %s" % (e["engine"], e["value"]) for e in t["engines"])[:230]))
        mf = sorted((e["value"], t["ticker"]) for t in rows_n.values() for e in t["engines"] if e["engine"] == "magic-formula")
        r.log("magic-formula positions read: %s" % ", ".join("%s %s" % (v, k) for v, k in sorted(mf, key=lambda x: int(x[0].split("#")[1]))[:10]))
        ins = (fab_n.get("source_context") or {}).get("insider-clusters") or {}
        people = [o["record"] for o in ins.get("occurrences") or [] if isinstance(o.get("record"), dict) and isinstance(o["record"].get("insiders"), list)]
        agree = sum(1 for x in people if x.get("n_insiders") == len(x["insiders"]))
        r.log("insider clusters: %d rows list their people; n_insiders equals the list's length on %d of them (the rest list fewer or more people than they count)" % (len(people), agree))

        r.section("E. sizes against the 16 MiB bound")
        for key in sorted(w_new):
            a, b = len(w_old.get(key, b"")), len(w_new.get(key, b""))
            r.log("%-40s 2.3 %12s B (%5.1f%%)   2.4 %12s B (%5.1f%%)" % (key, format(a, ","), 100.0 * a / BOUND, format(b, ","), 100.0 * b / BOUND))
        for label, doc in (("signal-fabric 2.4", fab_n), ("feature-bus 2.4", bus_n)):
            parts = sorted(((size(v), k) for k, v in doc.items()), reverse=True)[:5]
            r.log("%s, largest fields: %s" % (label, ", ".join("%s %s" % (k, format(n, ",")) for n, k in parts)))
        ctxs = sorted(((size(v), k) for k, v in (fab_n.get("source_context") or {}).items()), reverse=True)
        r.log("source_context by source: %s" % ", ".join("%s %s" % (k, format(n, ",")) for n, k in ctxs))
        copies = sum(1 for t in rows_n.values() for e in t["engines"] + (t.get("all_occurrences") or []) if "record" in e.get("provenance", {}))
        r.log("copies of source rows left inside the ticker entries: %d; by_ticker %s B" % (copies, format(size(fab_n.get("by_ticker")), ",")))
        if copies:
            bad.append("a ticker entry still carries a copy of its source row")
        largest = max(len(v) for v in w_new.values())
        if largest > 0.6 * BOUND:
            bad.append("a document is past 60%% of the bound (%.1f%%)" % (100.0 * largest / BOUND))

        r.section("F. the readers' own code on the new documents")
        ctx = fabric_numeric.consumer_context(bus_n)
        feat = ctx["packet"].get("tickers") if isinstance(ctx.get("packet"), dict) else None
        r.log("best-setups' reader: %d ticker rows; ranking multiplier %s; learning_weight_eligible %s" % (len(feat or {}), ctx.get("ranking_multiplier"), ctx.get("learning_weight_eligible")))
        syms = [t["ticker"] for t in (fab_n.get("tickers") or [])[:120]]
        r.log("tiingo-news / shadow-lab reader: first 120 tickers, %d of them also in 2.3's first 120" % len(set(syms) & set(t["ticker"] for t in (fab_o.get("tickers") or [])[:120])))
        kinds = sorted({str(e.get("kind", "")).upper() for t in (fab_n.get("tickers") or [])[:50] for e in t.get("engines") or []})
        r.log("methodology-scout reader: engine kinds %s" % kinds)

        r.kv(tickers_23=len(rows_o), tickers_24=len(rows_n), two_or_more_23=sum(1 for t in rows_o.values() if t["n_engines"] >= 2),
             two_or_more_24=sum(1 for t in rows_n.values() if t["n_engines"] >= 2), fabric_bytes_24=len(w_new["data/signal-fabric.json"]),
             bus_bytes_24=len(w_new["data/feature-bus.json"]), share_of_bound=round(largest / BOUND, 3), problems=len(bad))
        if bad:
            for b in bad:
                r.fail(b)
        else:
            r.ok("2.4 adds the three engines' stances; nothing 2.3 published is lost or changed; documents under 60% of the bound")


if __name__ == "__main__":
    main()
