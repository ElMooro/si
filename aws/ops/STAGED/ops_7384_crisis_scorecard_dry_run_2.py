"""ops 7384 - crisis scorecard dry run, second pass (ten-year percentiles, variants) (read only; nothing published).

Runs the new justhodl-crisis-scorecard engine from the repository on this runner against real history: the FRED copies
in the warehouse resolver, the OFR Financial Stress Index, the CISS warehouse doc, the S&P 500 bank bars and the
canary record.  Reports every engine's record around the 2008-2023 stress episodes and the crisis score it would
publish.  Writes nothing to the public bucket.
"""
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-crisis-scorecard" / "source"))
from ops_report import report  # noqa: E402

NAME = "ops_7384_crisis_scorecard_dry_run_2"


def f(x, nd=2):
    return "-" if x is None else (("%." + str(nd) + "f") % x if isinstance(x, float) else str(x))


def row(e):
    own = e.get("own_line") or {}
    c = e["common_line"]
    return "| %s | %s | %s | %s/%s | %s | %s | %s | %s/%s | %s | %s | %s | %s | %s | %s |" % (
        e["id"], e["start"], e["verdict"], own.get("episodes_hit", "-"), own.get("episodes_covered", "-"),
        f(own.get("median_lead_days")), f(own.get("false_alarms_per_year")), f(own.get("time_in_alarm_pct")), c["episodes_hit"], c["episodes_covered"],
        f(c["median_lead_days"]), f(c["false_alarms_per_year"]), f(c["time_in_alarm_pct"]), f(e["auc_episode"], 3), f(e["auc_early"], 3),
        f((e.get("latest") or {}).get("value")))


with report(NAME) as r:
    import boto3
    import lambda_function as E
    r.heading("Crisis scorecard dry run (nothing published)")
    t0 = time.time()
    s3 = boto3.client("s3")
    S, ofr, ciss, spx, months, errors = E.gather(s3, time.monotonic() + 420)
    r.kv(fred=len(S), ofr=len(ofr), ciss=len(ciss), spx_days=len(spx), canary_months=len(months), gather_s=round(time.time() - t0, 1))
    r.log("input errors: %s" % errors)
    for sid, s in sorted(S.items()):
        r.log("%s %s..%s n=%d last=%s" % (sid, E.iso(s.o[0]), E.iso(s.o[-1]), len(s), s.v[-1]))
    t1 = time.time()
    card, score, hist = E.build(S, ofr, ciss, spx, months)
    r.kv(build_s=round(time.time() - t1, 1))
    head = ("| reading | from | verdict | own hit | own lead d | own FA/yr | own % in alarm | p90 hit | p90 lead d | p90 FA/yr | p90 % in alarm | AUC episode | AUC early | latest |\n"
            "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    r.section("Engines replayed")
    r.log(head)
    for e in card["engines"]:
        r.log(row(e))
    r.section("Official indexes and plain readings")
    r.log(head)
    for e in card["benchmarks"]:
        r.log(row(e))
    r.section("Per episode (own line, else p90 line): hit / lead days / peak percentile")
    keys = [k for k, *_ in E.T.EPISODES]
    r.log("| reading | " + " | ".join(keys) + " |")
    r.log("|---|" + "---|" * len(keys))
    for e in card["engines"] + card["benchmarks"]:
        line = e.get("own_line") or e["common_line"]
        cells = []
        for k in keys:
            p = line["per_event"].get(k, {})
            cells.append("n/a" if not p.get("covered") else ("%s %s p%s" % ("HIT" if p["hit"] else "miss", f(p["lead_days"]), f(p["peak_pct"], 0))))
        r.log("| %s | %s |" % (e["id"], " | ".join(cells)))
    r.section("Crisis score")
    r.kv(score=score["score"], band=score["band"], as_of=score["as_of"], weights=score["weights"])
    for p in score["parts"]:
        r.log("part %s" % p)
    cs = card["crisis_score"]
    r.log(row(dict(cs, verdict=E.T.verdict(dict(cs, pct=None)), latest={"value": score["score"]})))
    for g, x in score["leave_one_out"].items():
        r.log("leave out %s: hit=%s lead=%s peak=%s picks=%s weights=%s" % (g, x["hit"], x["lead_days"], x["peak"], x["picks"], x["weights"]))
    r.section("Crisis score history at the episodes")
    for k, d, n, _ in E.T.EPISODES:
        o = E.ordinal(d)
        win = [(w, v) for w, v in zip(hist["weeks"], hist["crisis_score"]) if o - 120 <= E.ordinal(w) <= o + 30 and v is not None]
        r.log("%s: %s" % (k, ", ".join("%s %.0f" % (w[5:], v) for w, v in win[::2])))
    recent = [(w, v) for w, v in zip(hist["weeks"], hist["crisis_score"]) if v is not None][-26:]
    r.log("last 26 weeks: %s" % ", ".join("%s %.0f" % (w, v) for w, v in recent))
    import cs_replay as RR
    fp = RR.funding_plumbing(E.fridays(E.START, E.date.today().toordinal()), S, fixed=True)
    r.log("funding_plumbing_fixed last 8: %s" % fp["values"][-8:])
    r.ok("dry run complete in %.0f s; nothing written" % (time.time() - t0))
