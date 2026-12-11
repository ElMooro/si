#!/usr/bin/env python3
"""ops 7360 - read-only: summarise the first clean scorecard (data/signal-scorecard.json) built from the grade ledger.
Lists the verdict counts, every signal type with proven or negative alpha, and the types still unscored. Writes nothing."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7360_grading_loop_scores"
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/signal-scorecard.json")["Body"].read())
    with report(NAME) as r:
        r.heading("Grading loop: first clean scores")
        rows = doc.get("signals") or doc.get("scorecard") or []
        if isinstance(rows, dict):
            rows = list(rows.values())
        r.log("top-level keys: %s" % sorted(doc.keys()))
        r.log("generated_at=%s rows=%d" % (doc.get("generated_at"), len(rows)))
        if rows:
            r.log("row keys: %s" % sorted(rows[0].keys()))
        def av(x):
            return {"verdict": x.get("alpha_descriptive_status"), "mean_excess_pct": x.get("alpha_mean_excess_pct"),
                    "t_stat": x.get("alpha_t_stat"), "net": x.get("net_alpha_mean_excess_pct")}
        verdicts = {}
        for x in rows:
            v = av(x).get("verdict") or av(x).get("status") or x.get("alpha_status") or "?"
            verdicts[v] = verdicts.get(v, 0) + 1
        r.log("alpha verdicts: %s" % verdicts)
        r.log("status counts: %s" % {s: sum(1 for x in rows if x.get("status") == s) for s in {x.get("status") for x in rows}})
        for want in ("ALPHA_PROVEN", "ALPHA_NEGATIVE"):
            r.section(want)
            sel = [x for x in rows if (av(x).get("verdict") or av(x).get("status") or x.get("alpha_status")) == want]
            sel.sort(key=lambda x: -(x.get("n_scored") or 0))
            for x in sel:
                a = av(x)
                r.log("%s | n=%s | hit=%s | LB=%s | alpha=%s%% t=%s | avg ret=%s" % (
                    x.get("signal_type"), x.get("n_scored"), x.get("hit_rate"), x.get("wilson_lb"),
                    a.get("mean_excess_pct", a.get("mean_pct", a.get("alpha_pct"))), a.get("t_stat", a.get("t")), x.get("avg_return_pct")))
        r.section("Unresolved (zero move) by type")
        for x in sorted(rows, key=lambda x: -(x.get("n_unresolved") or 0))[:12]:
            if x.get("n_unresolved"):
                r.log("%s unresolved=%s scored=%s" % (x.get("signal_type"), x.get("n_unresolved"), x.get("n_scored")))
        r.section("Sample row")
        if rows:
            r.log("```\n%s\n```" % json.dumps(rows[0], default=str)[:2500])
        r.ok("read only")


if __name__ == "__main__":
    main()
