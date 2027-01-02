"""justhodl-engine-leaderboard v1.0 — the fleet's self-grade, daily.
Scans the DynamoDB justhodl-signals ledger (every engine's logged
calls, graded per-window by the fleet signals loop), aggregates per
engine, and publishes the FULL DISTRIBUTION — because tails without
the middle mislead. Output: data/engine-leaderboard.json."""
import json, re, time
from datetime import datetime, timezone

import boto3

ddb = boto3.resource("dynamodb", region_name="us-east-1")
s3 = boto3.client("s3", region_name="us-east-1")
B = "justhodl-dashboard-live"
OUT = "data/engine-leaderboard.json"
PAGE = {"best-setups": "/best-setups.html",
        "setups": "/best-setups.html", "deal": "/deal-scanner.html",
        "reversal": "/trend-reversal.html",
        "compound": "/convergence-desk.html",
        "alpha": "/convergence-desk.html",
        "congress": "/political-stocks.html",
        "political": "/political-stocks.html",
        "insider": "/insiders.html", "squeeze": "/short-interest.html",
        "boom": "/industry-boom.html", "rotation": "/rotation.html",
        "risk": "/risk-gate.html", "onchain": "/risk-gate.html",
        "quantum": "/quantum-desk.html", "momentum": "/momentum.html",
        "magic": "/magic-formula.html", "rerating": "/ai-rerating.html",
        "opportunit": "/opportunities.html", "13f": "/sectors.html"}


def link_for(e):
    el = str(e).lower()
    for k, v in PAGE.items():
        # a key counts where a word of the name starts with it ("deal" is not part of "dealer")
        if re.search(r"(?:^|[^a-z0-9])" + re.escape(k) + (r"s?(?![a-z0-9])" if k == "deal" else ""), el):
            return "https://justhodl.ai" + v
    return ("https://justhodl-dashboard-live.s3.amazonaws.com/"
            "data/%s.json" % el)


def F(v):
    try:
        return float(v)
    except Exception:
        return None


def eng_of(it):
    st0 = str(it.get("signal_type") or "")
    if st0.startswith("eng:"):
        return st0[4:]
    md = it.get("metadata")
    md = md if isinstance(md, dict) else {}
    return str(md.get("engine") or it.get("engine") or st0 or "?")


def span(k):
    m = re.search(r"(\d+)$", str(k))
    return int(m.group(1)) if m else -1


def outcome(it, wk=None):
    """The result of one check: the one named, or the one this board counts for a call (its own horizon where that is
    graded, else its longest check graded so far)."""
    oc = it.get("outcomes")
    if not isinstance(oc, dict) or not oc:
        return (None, None)
    if not __import__("call_side").side(it.get("predicted_direction"), 0):
        return (None, None)                          # a neutral row is not a call
    wk = wk or counted_window(it)
    w0 = oc.get(wk)
    if not isinstance(w0, dict):
        return (None, None)
    ret = None
    for k, v in w0.items():
        if "return" in str(k).lower():
            ret = F(v)
            break
    hit = w0.get("correct")
    if isinstance(hit, str):
        hit = hit.lower() in ("true", "1")
    if hit is None and ret is not None:
        s = __import__("call_side").side(it.get("predicted_direction"))
        hit = None if not s else ret * s > 0
    return (hit, ret)


def counted_window(it):
    oc = it.get("outcomes") or {}
    prim = str(it.get("horizon_days_primary") or "")
    if "day_" + prim in oc or prim in oc:
        return "day_" + prim if "day_" + prim in oc else prim
    # by number of days: sorted as text, day_7 came after day_30 and day_90 after day_180
    return max(oc, key=span) if oc else None


def lambda_handler(event=None, context=None):
    t0 = time.time()
    # results come from the checked grades (graded_signals), and every call is read: the first 60,000 rows were a third
    tbl = __import__("graded_signals").wrap(ddb.Table("justhodl-signals"))
    items = []
    kw = {"ProjectionExpression": "signal_id, signal_type, #md, #en, outcomes, horizon_days_primary, "
          "predicted_direction, #st, regime_at_log, #sy, logged_at",
          "ExpressionAttributeNames": {"#st": "status", "#md": "metadata", "#sy": "symbol", "#en": "engine"}}
    while True:
        resp = tbl.scan(**kw)
        items += resp.get("Items", [])
        if "LastEvaluatedKey" not in resp:
            break
        kw["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
    stats = {}
    pooled_w = pooled_n = 0
    pooled_rets = []
    for it in items:
        w, mv = outcome(it)
        if w is None:
            continue
        e = eng_of(it)
        s0 = stats.setdefault(e, {"n": 0, "w": 0, "mv": [], "at": {}, "cn": 0, "cw": 0, "days": set()})
        d0 = span(counted_window(it))
        s0["at"][d0] = s0["at"].get(d0, 0) + 1
        s0["days"].add(str(it.get("logged_at") or "")[:10])
        for k in it["outcomes"]:                     # every check of the call, the way the Accuracy page counts
            w1 = outcome(it, k)[0]
            if w1 is not None:
                s0["cn"] += 1
                s0["cw"] += 1 if w1 else 0
        s0["n"] += 1
        s0["w"] += 1 if w else 0
        pooled_n += 1
        pooled_w += 1 if w else 0
        if mv is not None:
            s0["mv"].append(mv)
            pooled_rets.append(mv if w else -abs(mv) * 0
                               + mv)  # raw move
    board = []
    for e, s0 in stats.items():
        if s0["n"] < 5:
            continue
        wr = round(100.0 * s0["w"] / s0["n"], 1)
        avg = (round(sum(s0["mv"]) / len(s0["mv"]), 2)
               if s0["mv"] else None)
        days = sorted(s0["days"] - {""})
        board.append({"engine": e, "n": s0["n"], "win_pct": wr,
                      "avg_move_pct": avg, "link": link_for(e),
                      "checked_after_days": {str(k): v for k, v in sorted(s0["at"].items())},
                      "every_check_n": s0["cn"],
                      "every_check_win_pct": round(100.0 * s0["cw"] / s0["cn"], 1) if s0["cn"] else None,
                      "first_call": days[0] if days else None, "last_call": days[-1] if days else None,
                      "n_call_days": len(days)})
    board.sort(key=lambda x: (-x["win_pct"], -x["n"]))
    wrs = sorted(x["win_pct"] for x in board)
    med = (wrs[len(wrs) // 2] if wrs else None)
    ge55 = sum(1 for x in wrs if x >= 55)
    hist = {"%d-%d" % (b, b + 10):
            sum(1 for x in wrs if b <= x < b + 10 or
                (b == 90 and x == 100))
            for b in range(0, 100, 10)}
    out = {"engine": "justhodl-engine-leaderboard", "version": "1.2",
           "counting_rule": "one result per call: the check at the call's own horizon, or its longest check so far; "
                            "every_check_* counts each check of the call (7, 14, 30 days ...), as data/signal-scorecard.json does",
           "generated_at": datetime.now(timezone.utc).isoformat(),
           "elapsed_s": round(time.time() - t0, 1),
           "source": "dynamodb:justhodl-signals",
           "n_items": len(items), "n_graded": pooled_n,
           "min_n": 5, "n_engines": len(board),
           "distribution": {
               "pooled_win_pct": (round(100.0 * pooled_w
                                        / pooled_n, 1)
                                  if pooled_n else None),
               "median_engine_win_pct": med,
               "engines_ge_55_pct": ge55,
               "engines_ge_55_share": (round(100.0 * ge55
                                             / len(board), 1)
                                       if board else None),
               "histogram": hist},
           "top": board[:20], "bottom": board[-20:][::-1],
           "board": board}
    s3.put_object(Bucket=B, Key=OUT,
                  Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json",
                  CacheControl="no-cache")
    print(json.dumps({"ok": True, "graded": pooled_n,
                      "engines": len(board),
                      "pooled": out["distribution"]
                      ["pooled_win_pct"], "median": med,
                      "ge55": ge55}))
    return {"ok": True}
