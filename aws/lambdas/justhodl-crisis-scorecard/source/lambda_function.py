"""justhodl-crisis-scorecard - every crisis and dollar-shortage engine tested against the stress episodes since 2008,
and one crisis score built from the readings with the best record.

Each engine's own formula is replayed week by week on history (cs_replay), the official stress indexes are read beside
them (OFR, St. Louis, Chicago and Kansas City Fed, ECB CISS), and the event study (cs_study) records for every one:
episodes caught, lead time, false alarms per year and the area under the curve against the episodes and against
S&P 500 falls.  The crisis score takes, in each channel, the reading with the best record and, each week, averages the
three highest of those channel percentiles (1.1.0; 1.0.0 took a record-weighted mean of all six, which missed the late
2018 sell-off when that episode was held out).

Outputs (daily, after the CISS warehouse and the FRED copies have refreshed):
  data/crisis-scorecard.json          the record of every engine and index, the episodes, the method
  data/crisis-score.json              today's crisis score, its parts, the leave-one-out check
  data/crisis-scorecard-history.json  weekly readings of every engine replayed and of the crisis score since 2000
Since 1.3.0 (Khalid, 2026-12-27: "plug them in the corresponding engines to enhance them") today's score has a third of its say
from his watchlists' crash reading while that keeps making it better at seeing falls of 10% (scripts/watch_barometers/plug.py
tests it daily); `without_lists` keeps the score as it was, and the record, the replays and the history stay without them.
Real data only.  A record of what happened, not a forecast or advice.
"""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
from datetime import date, datetime, timezone
import json
import os
import time

import cs_inputs
import cs_replay as R
import cs_study as T
import spx_tail
import watch_plug
from cs_series import fridays, iso, ordinal

VERSION = "1.3.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
CARD, SCORE, HIST = "data/crisis-scorecard.json", "data/crisis-score.json", "data/crisis-scorecard-history.json"
START = date(2000, 1, 7).toordinal()

ENGINES = {   # name -> (engine function, label, how much of it is replayed)
    "systemic_stress": ("justhodl-systemic-stress", "Systemic and sovereign stress (ECB CISS)", "most"),
    "systemic_stress_frag_pct": ("justhodl-systemic-stress", "Systemic stress, fragmentation read as its own percentile", "most"),
    "eurodollar_stress": ("justhodl-eurodollar-stress", "Eurodollar stress", "most"),
    "credit_stress": ("justhodl-credit-stress", "Credit stress regime", "all"),
    "jsi_spine": ("justhodl-stress-index", "JustHodl Stress Index spine (point in time)", "spine"),
    "jsi_spine_as_built": ("justhodl-stress-index", "JustHodl Stress Index spine (as built: full-sample z)", "spine"),
    "global_stress": ("justhodl-global-stress", "Global stress (VIX, credit, rate volatility, S&P 500)", "part"),
    "usd_funding": ("justhodl-usd-funding", "USD funding stress", "most"),
    "funding_plumbing": ("justhodl-funding-plumbing", "Funding plumbing (as coded)", "all"),
    "funding_plumbing_fixed": ("justhodl-funding-plumbing", "Funding plumbing (TGA read in billions)", "all"),
    "bank_stress": ("justhodl-bank-stress", "Bank stress", "all"),
    "bank_stress_emergency": ("justhodl-bank-stress", "Bank stress, emergency lending only", "all"),
    "crisis_composite": ("justhodl-crisis-composite", "Crisis composite (2 of 14 inputs)", "part"),
    "canary_warroom": ("justhodl-canary-warroom", "Canary war room record", "record"),
}
NOT_REPLAYED = {"justhodl-dollar-radar": "publishes no score since its research contract, and its old dollar-pressure "
                "formula is not in the repository; its inputs are tested below as dollar-shortage readings"}
BENCH = {
    "ofr_fsi": "OFR Financial Stress Index", "ofr_credit": "OFR FSI credit part", "ofr_funding": "OFR FSI funding part",
    "ofr_volatility": "OFR FSI volatility part", "stlfsi4": "St. Louis Fed Financial Stress Index",
    "nfci": "Chicago Fed National Financial Conditions Index", "anfci": "Chicago Fed adjusted NFCI",
    "kcfsi": "Kansas City Fed Financial Stress Index", "ea_ciss": "ECB euro-area CISS", "us_ciss": "ECB CISS for the US",
    "vix": "VIX", "hy_oas": "US high-yield spread (ICE BofA)", "swap_lines": "Fed central-bank swap lines drawn",
    "cp_bill": "90-day financial CP minus 3-month bill", "ted": "TED spread (ended Jan 2022)",
    "dollar_13w": "Broad dollar, 13-week change",
    "fed_lending": "Banks' borrowing from the Fed, 13-week rise",
}
CHANNELS = {
    "official conditions": ("ofr_fsi", "stlfsi4", "nfci", "anfci", "kcfsi", "jsi_spine"),
    "credit": ("credit_stress", "hy_oas", "ofr_credit", "crisis_composite"),
    "volatility": ("vix", "global_stress", "ofr_volatility"),
    "funding and dollar": ("eurodollar_stress", "funding_plumbing", "funding_plumbing_fixed", "bank_stress", "bank_stress_emergency", "usd_funding",
                           "ofr_funding", "cp_bill", "swap_lines", "dollar_13w", "fed_lending"),
    "euro area": ("systemic_stress", "systemic_stress_frag_pct", "ea_ciss"),
    "early warning": ("canary_warroom",),
}


def replay_all(grid, S, ofr, ciss, spx, canary_months):
    out = {}
    out["systemic_stress"] = R.systemic_stress(grid, ciss)
    out["systemic_stress_frag_pct"] = R.systemic_stress(grid, ciss, frag_mode="pct")
    out["eurodollar_stress"] = R.eurodollar_stress(grid, S)
    out["credit_stress"] = R.credit_stress(grid, S)
    out["jsi_spine"] = R.jsi_spine(grid, S, weights=JSI_WEIGHTS)
    out["jsi_spine_as_built"] = R.jsi_spine(grid, S, weights=JSI_WEIGHTS, full_sample=True)
    out["global_stress"] = R.global_stress(grid, S, spx)
    out["usd_funding"] = R.usd_funding(grid, S)
    out["funding_plumbing"] = R.funding_plumbing(grid, S)
    out["funding_plumbing_fixed"] = R.funding_plumbing(grid, S, fixed=True)
    out["bank_stress"] = R.bank_stress(grid, S)
    out["bank_stress_emergency"] = R.bank_stress(grid, S, reserves=False)
    out["crisis_composite"] = R.crisis_composite(grid, out["credit_stress"], ciss)
    out["canary_warroom"] = R.canary_record(grid, canary_months)
    lv = R.level
    for k in ("ofr_fsi", "ofr_credit", "ofr_funding", "ofr_volatility"):
        out[k] = lv(grid, ofr.get(k))
    out["stlfsi4"] = lv(grid, S.get("STLFSI4"))
    out["nfci"] = lv(grid, S.get("NFCI"))
    out["anfci"] = lv(grid, S.get("ANFCI"))
    out["kcfsi"] = lv(grid, S.get("KCFSI"), max_age=62)
    out["ea_ciss"] = lv(grid, ciss.get("EA_CISS"))
    out["us_ciss"] = lv(grid, ciss.get("CISS_US"))
    out["vix"] = lv(grid, S.get("VIXCLS"))
    out["hy_oas"] = lv(grid, S.get("BAMLH0A0HYM2"))
    out["swap_lines"] = lv(grid, S.get("SWPT"), alarm_at=10000)
    if S.get("WLCFLL"):
        out["fed_lending"] = R.fed_lending(grid, S)
    if S.get("DCPF3M") and S.get("DTB3"):
        out["cp_bill"] = lv(grid, R.diff_series("cp_bill", S["DCPF3M"], S["DTB3"], 100.0))
    out["ted"] = lv(grid, S.get("TEDRATE"))
    if S.get("DTWEXBGS"):
        dx = S["DTWEXBGS"]
        if S.get("DTWEXB"):   # the older broad index before the current one starts, rescaled at the join
            old, new = S["DTWEXB"], S["DTWEXBGS"]
            j = next((i for i, o in enumerate(old.o) if o >= new.o[0]), None)
            if j is not None:
                f = new.v[0] / old.v[j]
                pts = [(iso(o), v * f) for o, v in zip(old.o, old.v) if o < new.o[0]] + [(iso(o), v) for o, v in zip(new.o, new.v)]
                from cs_series import Series
                dx = Series("broad_dollar", pts, freq="d", lag=3)
        out["dollar_13w"] = R.change_pct(grid, dx)
    return out


# The stress index's own calibrated spine weights (SSM /justhodl/jsi/spine-weights, 2026-09-13), read once by ops 7382.
JSI_WEIGHTS = {"VIXCLS": 0.1931, "NFCI": 0.0879, "KCFSI": 0.3525, "STLFSI4": 0.05, "BAMLH0A0HYM2": 0.05,
               "T10Y2Y": 0.1164, "BAMLC0A0CM": 0.05, "WRESBAL": 0.05, "WALCL": 0.05}


def study(grid, replays, spx, today_o):
    falls = T.forward_falls(grid, spx)
    results = {}
    for name, rp in replays.items():
        if rp is None or not any(v is not None for v in rp["values"]):
            continue
        ev = T.evaluate(grid, rp["values"], rp["alarm"], falls)
        ev["_auc_wo"] = T.auc_by_leaving_out(grid, rp["values"])
        last = next(((grid[i], v) for i, v in reversed(list(enumerate(rp["values"]))) if v is not None), (None, None))
        ev["latest"] = {"week": iso(last[0]) if last[0] else None, "value": last[1],
                        "pct": next((p for p in reversed(ev["pct"]) if p is not None), None)}
        ev["current"] = last[0] is not None and today_o - last[0] <= 45
        ev["verdict"] = T.verdict(ev)
        results[name] = ev
    eligible = {c: tuple(n for n in names if n in results and results[n]["current"]) for c, names in CHANNELS.items()}
    weights, picks = T.choose(results, eligible)
    score = T.blend(grid, results, weights, picks)
    lines = [T.line_record(grid, score, falls, at) for at in T.LINES]
    chosen = T.choose_line(lines)
    score_ev = chosen["_ev"]
    loo = {}
    for group, keys in T.SCORED_GROUPS.items():
        w2, p2 = T.choose(results, eligible, exclude=group)
        s2 = T.blend(grid, results, w2, p2)
        e2 = T.evaluate(grid, s2, [None if x is None else x >= chosen["at"] for x in s2], falls)
        rows = [e2["own_line"]["per_event"].get(k, {}) for k in keys]
        loo[group] = {"weights": w2, "picks": {c: p[0] for c, p in p2.items()},
                      "hit": any(r.get("hit") for r in rows),
                      "lead_days": max((r["lead_days"] for r in rows if r.get("hit") and r.get("lead_days") is not None), default=None),
                      "peak": max((r["peak"] for r in rows if r.get("peak") is not None), default=None)}
    return results, weights, picks, score, score_ev, loo, chosen["at"], [{k: v for k, v in r.items() if k != "_ev"} for r in lines]


def summary(name, ev, label, engine=None, replay=None, note=None):
    keep = {k: v for k, v in ev.items() if k not in ("pct", "_auc_wo")}
    keep.update({"id": name, "label": label})
    if engine:
        keep.update({"engine": engine, "replayed": replay, "note": note})
    return keep


def build(S, ofr, ciss, spx, canary_months, now=None):
    now = now or datetime.now(timezone.utc)
    today = now.date().toordinal()
    grid = fridays(START, today)
    replays = replay_all(grid, S, ofr, ciss, spx, canary_months)
    results, weights, picks, score, score_ev, loo, alarm_at, lines = study(grid, replays, spx, today)
    engines = [summary(n, results[n], ENGINES[n][1], ENGINES[n][0], ENGINES[n][2], replays[n]["note"])
               for n in ENGINES if n in results]
    bench = [summary(n, results[n], BENCH[n]) for n in BENCH if n in results]
    i_now = max(i for i, x in enumerate(score) if x is not None) if any(x is not None for x in score) else None
    parts = []
    for cid, w in sorted(weights.items(), key=lambda kv: -kv[1]):
        name = picks[cid][0]
        ev = results[name]
        parts.append({"channel": cid, "reading": name, "label": ENGINES.get(name, (None, BENCH.get(name)))[1],
                      "record_share": w, "skill": round(picks[cid][1], 3), "auc_episode": ev["auc_episode"], "auc_early": ev["auc_early"],
                      "value": ev["latest"]["value"], "pct": ev["pct"][i_now] if i_now is not None else None,
                      "as_of": ev["latest"]["week"]})
    top = sorted((p["pct"] for p in parts if p["pct"] is not None), reverse=True)[:T.TOP]
    for p in parts:
        p["counts_today"] = p["pct"] is not None and p["pct"] in top
        if p["counts_today"]:
            top.remove(p["pct"])
    parts.sort(key=lambda p: -(p["pct"] if p["pct"] is not None else -1))
    now_score = score[i_now] if i_now is not None else None
    gen = now.isoformat()
    card = {"engine": "justhodl-crisis-scorecard", "version": VERSION, "generated_at": gen,
            "episodes": [{"id": k, "day": d, "name": n, "channels": list(c)} for k, d, n, c in T.EPISODES],
            "context_events": [{"id": k, "day": d, "name": n} for k, d, n in T.CONTEXT],
            "engines": engines, "benchmarks": bench, "not_replayed": NOT_REPLAYED,
            "crisis_score": summary("crisis_score", score_ev, "Crisis score"),
            "method": {"study": T.__doc__.strip(), "replays": R.__doc__.strip(), "lags": "daily 1 day (OFR 2, CISS 3, dollar 3), H.4.1 weekly 2, NFCI 5, STLFSI 6, monthly KCFSI 45, GDP 120 from the quarter's first day",
                       "vintage": "today's vintage of every series; revisions (the Chicago Fed's NFCI above all) are not undone"},
            "note": "A record of what each reading did around past stress, not a forecast."}
    out_score = {"engine": "justhodl-crisis-scorecard", "version": VERSION, "generated_at": gen,
                 "score": now_score, "band": T.band(now_score, alarm_at), "as_of": iso(grid[i_now]) if i_now is not None else None,
                 "alarm_at": alarm_at, "alarm_lines": lines, "bands": [{"from": c, "band": b} for c, b in sorted(T.bands(alarm_at))], "combine": "mean of the %d highest channel percentiles" % T.TOP,
                 "parts": parts, "record_share": weights,
                 "record": {k: score_ev[k] for k in ("auc_episode", "auc_early", "auc_all_weeks", "start")},
                 "own_line": score_ev["own_line"], "leave_one_out": loo,
                 "method": ("In each of six channels (official conditions, credit, volatility, funding and dollar, euro area, early warning) "
                            "the reading with the best record is kept: skill = (2 x AUC against the scored episodes + AUC against S&P 500 falls "
                            "from near a high) / 3, kept only above 0.6 and only if it covers at least five of the seven episodes and is still "
                            "published.  Each kept reading enters as its percentile among its own last ten years of Fridays, and the score each week is "
                            "the mean of the three highest of those channel percentiles (record share = skill minus 0.5, no channel above 35%, "
                            "is published for reference only).  Bands follow the alarm line: STRESSED from the line, CRISIS from ten above, "
                            "ELEVATED from ten below, WATCH from twenty-five below.  The alarm line is the one of 70/75/80/85/90 that flags the most "
                            "episode groups with at most one false alarm in two years and at most a fifth of weeks in alarm.  Leave-one-out: "
                            "each episode judged with channel picks chosen without it."),
                 "history_key": HIST, "scorecard_key": CARD,
                 "note": "A record-based reading of stress today, not a forecast, a probability or advice."}
    hist = {"engine": "justhodl-crisis-scorecard", "version": VERSION, "generated_at": gen, "weeks": [iso(t) for t in grid],
            "crisis_score": score,
            "readings": {n: [None if v is None else round(v, 4) for v in replays[n]["values"]] for n in results}}
    return card, out_score, hist


def with_lists(doc, plug):
    """today's score with his watchlists in it; the score without them stays beside it. No reading of theirs, nothing changes."""
    t = watch_plug.turn(plug, "crisis-score", doc.get("score"))
    if t:
        doc["without_lists"] = {"score": doc["score"], "band": doc["band"]}
        doc["score"], doc["band"], doc["lists"] = t["score"], T.band(t["score"], doc["alarm_at"]), t
        doc["combine"] += ", two thirds; his watchlists' crash reading, one third"
    return doc


def publish(client, card, score, hist):
    for key, doc, cache in ((HIST, hist, "max-age=3600"), (CARD, card, "max-age=900"), (SCORE, score, "max-age=900")):
        client.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(doc, separators=(",", ":"), default=str).encode("utf-8"),
                          ContentType="application/json", CacheControl=cache)


def gather(client, deadline):
    S, errors = cs_inputs.fred(deadline)
    try:
        ofr = cs_inputs.ofr()
    except Exception as exc:  # noqa: BLE001
        ofr, errors["OFR_FSI"] = {}, type(exc).__name__
    docs = {}
    for name, key in (("ciss", "data/ciss-sovereign-history.json"), ("spx", "data/warm/tv-bars/universe/I__SPX.json.gz"),
                      ("spx_now", spx_tail.DOC), ("canary", "data/canary-record.json")):
        try:
            docs[name] = cs_inputs.s3_json(client, BUCKET, key)
        except Exception as exc:  # noqa: BLE001
            docs[name], errors[key] = None, type(exc).__name__
    return S, ofr, cs_inputs.ciss(docs["ciss"]), cs_inputs.spx(spx_tail.carry_on(docs["spx"], docs["spx_now"])), ((docs["canary"] or {}).get("barometer") or {}).get("months") or [], errors


def lambda_handler(event, context):
    import boto3
    t0 = time.time()
    client = boto3.client("s3")
    left = context.get_remaining_time_in_millis() / 1000.0 if context else 600
    S, ofr, ciss, spx, months, errors = gather(client, time.monotonic() + min(300, left - 120))
    if len(S) < 25 or not ciss or len(spx) < 5000:
        print("[crisis-scorecard] not enough inputs: fred=%d ciss=%d spx=%d errors=%s" % (len(S), len(ciss), len(spx), errors))
        return {"ok": False, "fred": len(S), "ciss": len(ciss), "spx": len(spx), "errors": errors}
    card, score, hist = build(S, ofr, ciss, spx, months)
    card["inputs"] = {"fred": sorted(S), "ofr": sorted(ofr), "ciss": len(ciss), "spx_days": len(spx), "canary_months": len(months), "errors": errors}
    with_lists(score, watch_plug.load(client))
    card["duration_s"] = score["duration_s"] = round(time.time() - t0, 1)
    if not (event or {}).get("dry_run"):
        publish(client, card, score, hist)
    print("[crisis-scorecard] %s score=%s %s weights=%s errors=%s in %.0fs" % (VERSION, score["score"], score["band"], score["record_share"], errors, time.time() - t0))
    return {"ok": True, "version": VERSION, "score": score["score"], "band": score["band"], "record_share": score["record_share"],
            "engines": len(card["engines"]), "benchmarks": len(card["benchmarks"]), "errors": errors,
            "without_lists": score.get("without_lists"), "published": not (event or {}).get("dry_run")}
