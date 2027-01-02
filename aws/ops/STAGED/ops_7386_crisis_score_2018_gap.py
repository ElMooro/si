"""ops 7386 - why the crisis score misses late 2018 when that episode is held out (read only; nothing published).

Runs the justhodl-crisis-scorecard code from the repository on this runner against real history (same inputs as the
live engine).  Shows, for the late-2018 window, each channel's pick and percentile with the full fit and with late
2018 held out, then tries four ways of combining the channels, declared before looking at the results:
  mean    - today's weighted mean of the channel percentiles
  power3  - weighted power mean, p = 3 (a channel at its extreme counts for more than one in the middle)
  top3    - plain mean of the three highest channel percentiles each week
  meanmax - half the weighted mean plus half the highest channel percentile
Each is judged the same way: alarm line chosen by the engine's own rule (most episode groups with false alarms at
most 0.5 a year and at most 20% of weeks in alarm), then every episode group held out in turn (picks and weights
refitted without it, line kept).  Writes nothing to any bucket.
"""
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-crisis-scorecard" / "source"))
from ops_report import report  # noqa: E402

NAME = "ops_7386_crisis_score_2018_gap"


def agg_factory(kind):
    def agg(pairs):                      # pairs: [(weight, pct)]
        if not pairs:
            return None
        sw = sum(w for w, _ in pairs)
        mean = sum(w * p for w, p in pairs) / sw
        if kind == "mean":
            return mean
        if kind == "power3":
            return (sum(w * p ** 3 for w, p in pairs) / sw) ** (1 / 3.0)
        if kind == "top3":
            top = sorted((p for _, p in pairs), reverse=True)[:3]
            return sum(top) / len(top)
        if kind == "meanmax":
            return 0.5 * mean + 0.5 * max(p for _, p in pairs)
        raise ValueError(kind)
    return agg


def blend(grid, results, weights, picks, agg, min_weight=0.5):
    out = []
    for i in range(len(grid)):
        pairs = []
        for cid, w in weights.items():
            p = results[picks[cid][0]]["pct"][i]
            if p is not None:
                pairs.append((w, p))
        out.append(round(agg(pairs), 2) if pairs and sum(w for w, _ in pairs) >= min_weight else None)
    return out


with report(NAME) as r:
    import boto3
    import lambda_function as E
    T = E.T
    t0 = time.time()
    S, ofr, ciss, spx, months, errors = E.gather(boto3.client("s3"), time.monotonic() + 420)
    r.kv(fred=len(S), ofr=len(ofr), ciss=len(ciss), spx_days=len(spx), canary_months=len(months), gather_s=round(time.time() - t0, 1), errors=errors)
    today = E.datetime.now(E.timezone.utc).date().toordinal()
    grid = E.fridays(E.START, today)
    replays = E.replay_all(grid, S, ofr, ciss, spx, months)
    falls = T.forward_falls(grid, spx)
    results = {}
    for name, rp in replays.items():
        if rp is None or not any(v is not None for v in rp["values"]):
            continue
        ev = T.evaluate(grid, rp["values"], rp["alarm"], falls)
        ev["_auc_wo"] = T.auc_by_leaving_out(grid, rp["values"])
        last = next(((grid[i], v) for i, v in reversed(list(enumerate(rp["values"]))) if v is not None), (None, None))
        ev["current"] = last[0] is not None and today - last[0] <= 45
        results[name] = ev
    eligible = {c: tuple(n for n in names if n in results and results[n]["current"]) for c, names in E.CHANNELS.items()}
    w_full, p_full = T.choose(results, eligible)
    w_wo, p_wo = T.choose(results, eligible, exclude="late 2018")

    r.section("Picks and weights: full fit vs late 2018 held out")
    for cid in sorted(set(w_full) | set(w_wo)):
        r.log("| %s | %s %s | %s %s |" % (cid, (p_full.get(cid) or ("-",))[0], w_full.get(cid), (p_wo.get(cid) or ("-",))[0], w_wo.get(cid)))

    d18 = E.ordinal("2018-12-24")
    win = [i for i, g in enumerate(grid) if d18 - 120 <= g <= d18 + 30]
    r.section("Late 2018 window: each channel's percentile (full pick / held-out pick) and the scores")
    cids = sorted(set(w_full) | set(w_wo))
    r.log("| week | " + " | ".join(cids) + " | score full | score held out |")
    s_full = blend(grid, results, w_full, p_full, agg_factory("mean"))
    s_wo = blend(grid, results, w_wo, p_wo, agg_factory("mean"))
    for i in win:
        cells = []
        for c in cids:
            a = results[p_full[c][0]]["pct"][i] if c in p_full else None
            b = results[p_wo[c][0]]["pct"][i] if c in p_wo else None
            cells.append("%s / %s" % (a, b))
        r.log("| %s | %s | %s | %s |" % (E.iso(grid[i]), " | ".join(cells), s_full[i], s_wo[i]))
    r.section("Every candidate reading's peak percentile in the late 2018 window")
    for name, ev in sorted(results.items()):
        vals = [ev["pct"][i] for i in win if ev["pct"][i] is not None]
        if vals:
            r.log("%s: peak p%s, skill-held-out AUC %s" % (name, max(vals), T.auc_without(ev, "late 2018")))

    r.section("Combination rules judged the same way")
    r.log("| rule | line | groups hit | median lead d | FA/yr | % in alarm | held-out groups hit | held-out misses | late 2018 held-out peak | AUC episode | AUC early |")
    for kind in ("mean", "power3", "top3", "meanmax"):
        agg = agg_factory(kind)
        sc = blend(grid, results, w_full, p_full, agg)
        lines = [T.line_record(grid, sc, falls, at) for at in T.LINES]
        ch = T.choose_line(lines)
        ev = ch["_ev"]
        hits, misses, p18 = 0, [], None
        for group, keys in T.SCORED_GROUPS.items():
            w2, p2 = T.choose(results, eligible, exclude=group)
            s2 = blend(grid, results, w2, p2, agg)
            e2 = T.evaluate(grid, s2, [None if x is None else x >= ch["at"] for x in s2], falls)
            rows = [e2["own_line"]["per_event"].get(k, {}) for k in keys]
            hit = any(x.get("hit") for x in rows)
            hits += hit
            if not hit:
                misses.append(group)
            if group == "late 2018":
                p18 = max((x["peak"] for x in rows if x.get("peak") is not None), default=None)
        r.log("| %s | %s | %s/%s | %s | %s | %s | %s/7 | %s | %s | %s | %s |" % (
            kind, ch["at"], ch["episodes_hit"], ch["episodes_covered"], ch["median_lead_days"], ch["false_alarms_per_year"],
            ch["time_in_alarm_pct"], hits, misses or "-", p18, ev.get("auc_episode"), ev.get("auc_early")))
        for x in lines:
            r.log("    %s line %s: %s/%s lead %s FA %s alarm %s%%" % (kind, x["at"], x["episodes_hit"], x["episodes_covered"],
                  x["median_lead_days"], x["false_alarms_per_year"], x["time_in_alarm_pct"]))
