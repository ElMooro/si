"""justhodl-alpha-council v1.0 — Khalid's idea, institutionally armored.
Council membership = engines PROVEN by Wilson 95% lower-bound >= 55%
with n >= 10 (luck can't buy a seat). Each member gets a WHY-profile
(regime-sliced win rates, direction bias, expectancy). The council
votes on the ledger's OPEN signals, weighted by wilson_lb and filtered
by current-regime fitness, and LOGS ITS OWN consensus calls back into
justhodl-signals as eng:alpha-council — so the ultimate engine must
earn its row on the same leaderboard that judges everyone else.
Outputs: data/alpha-council.json"""
import json, math, re, time
from datetime import datetime, timezone
from decimal import Decimal

import boto3

try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
ddb = boto3.resource("dynamodb", region_name="us-east-1")
s3 = boto3.client("s3", region_name="us-east-1")
B = "justhodl-dashboard-live"
OUT = "data/alpha-council.json"
Z = 1.96
PAGE = {"best-setups": "/best-setups.html",
        "setups": "/best-setups.html", "deal": "/deal-scanner.html",
        "reversal": "/trend-reversal.html",
        "compound": "/convergence-desk.html",
        "alpha": "/convergence-desk.html",
        "congress": "/political-stocks.html",
        "political": "/political-stocks.html",
        "insider": "/insiders.html",
        "squeeze": "/short-interest.html",
        "boom": "/industry-boom.html", "rotation": "/rotation.html",
        "risk": "/risk-gate.html", "onchain": "/risk-gate.html",
        "crisis": "/risk-gate.html", "macro": "/macro.html",
        "quantum": "/quantum-desk.html",
        "momentum": "/momentum.html", "magic": "/magic-formula.html",
        "rerating": "/ai-rerating.html",
        "opportunit": "/opportunities.html", "13f": "/sectors.html",
        "buyback": "/best-setups.html",
        "dividend": "/best-setups.html", "gf-value": "/why.html",
        "capital-return": "/best-setups.html",
        "attention": "/pump-radar.html",
        "crypto": "/crypto.html", "btc": "/crypto.html"}


def link_for(e):
    el = str(e).lower()
    for k, v in PAGE.items():
        if k in el:
            return "https://justhodl.ai" + v
    return ("https://justhodl-dashboard-live.s3.amazonaws.com/"
            "data/%s.json" % el)

TICK_RX = re.compile(r"^[A-Z][A-Z0-9.\-]{0,6}$")


def F(v):
    try:
        return float(v)
    except Exception:
        return None


def wilson_lb(w, n):
    if not n:
        return 0.0
    p = w / n
    d = 1 + Z * Z / n
    c = p + Z * Z / (2 * n)
    e = Z * math.sqrt(p * (1 - p) / n + Z * Z / (4 * n * n))
    return round(100.0 * (c - e) / d, 1)


def eng_of(it):
    st0 = str(it.get("signal_type") or "")
    if st0.startswith("eng:"):
        return st0[4:]
    md = it.get("metadata")
    md = md if isinstance(md, dict) else {}
    return str(md.get("engine") or it.get("engine") or st0 or "?")


def is_down(pd):
    return any(t in str(pd).upper() for t in
               ("DOWN", "UNDER", "SHORT", "SELL", "BEAR"))


def sym_of(it):
    md = it.get("metadata")
    md = md if isinstance(md, dict) else {}
    # harvested picks name their stock in measure_against; "PICK" as a signal value is the harvester's word for a pick
    # with no score, not the metals fund (which still counts when a row names it as its symbol)
    against = str(it.get("measure_against") or "").upper()
    sv = it.get("signal_value")
    for c in (it.get("symbol"), it.get("ticker"), md.get("symbol"), md.get("ticker"),
              None if against in ("TICKER", "TICKER_VS_BENCHMARK", "BASKET_VS_BENCHMARK", "NONE") else against,
              None if sv == "PICK" else sv):
        cs = str(c or "").upper().strip()
        if cs and TICK_RX.match(cs) and cs not in ("UP", "DOWN",
                                                   "NONE", "TRUE",
                                                   "FALSE"):
            # ops 4342: PICK is a real ticker (iShares Metals &
            # Mining) -- the placeholder blacklist wrongly muted
            # five proven seats' votes.
            return cs
    return None


def outcome(it):
    oc = it.get("outcomes")
    if not isinstance(oc, dict) or not oc:
        return (None, None)
    if not __import__("call_side").side(it.get("predicted_direction"), 0):
        return (None, None)                          # a neutral row is not a call
    prim = str(it.get("horizon_days_primary") or "")
    wkeys = sorted(oc.keys())
    wk = ("day_" + prim if ("day_" + prim) in oc
          else prim if prim in oc else (wkeys[-1] if wkeys else None))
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
        pd = str(it.get("predicted_direction") or "UP").upper()
        hit = (ret < 0) if is_down(pd) else (ret > 0)
    return (hit, ret)


def lambda_handler(event=None, context=None):
    t0 = time.time()
    # results come from the checked grades (graded_signals), and every call is read: the first 60,000 rows were a third
    tbl = __import__("graded_signals").wrap(ddb.Table("justhodl-signals"))
    items = []
    kw = {"ProjectionExpression": "signal_id, signal_type, #md, #en, outcomes, horizon_days_primary, "
          "predicted_direction, #st, regime_at_log, #sy, ticker, signal_value, logged_epoch, logged_at, confidence, "
          "predicted_magnitude_pct, measure_against",
          "ExpressionAttributeNames": {"#st": "status", "#md": "metadata", "#sy": "symbol", "#en": "engine"}}
    while True:
        resp = tbl.scan(**kw)
        items += resp.get("Items", [])
        if "LastEvaluatedKey" not in resp:
            break
        kw["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
    # graded pass: overall + per-regime per engine
    G = {}
    for it in items:
        w, mv = outcome(it)
        if w is None:
            continue
        e = eng_of(it)
        rg = str(it.get("regime_at_log") or "UNKNOWN")
        g0 = G.setdefault(e, {"n": 0, "w": 0, "mv": [],
                              "up": 0, "dn": 0, "reg": {}})
        g0["n"] += 1
        g0["w"] += 1 if w else 0
        if mv is not None:
            g0["mv"].append(mv)
            if w:
                g0.setdefault("wins", []).append(mv)
        if is_down(it.get("predicted_direction")):
            g0["dn"] += 1
        else:
            g0["up"] += 1
        rr = g0["reg"].setdefault(rg, {"n": 0, "w": 0})
        rr["n"] += 1
        rr["w"] += 1 if w else 0
    # current regime
    cur_regime = "UNKNOWN"
    try:
        uc = json.loads(s3.get_object(
            Bucket=B, Key="data/us-cycle.json")["Body"].read())
        cur_regime = str(uc.get("regime") or uc.get("phase")
                         or "UNKNOWN").upper()
    except Exception:
        pass
    posture = None
    try:
        posture = json.loads(s3.get_object(
            Bucket=B, Key="data/risk-gate.json")["Body"].read()
        ).get("posture")
    except Exception:
        pass
    # council selection + WHY profiles
    council = []
    for e, g0 in G.items():
        lb = wilson_lb(g0["w"], g0["n"])
        if g0["n"] >= 10 and lb >= 55.0:
            wr = round(100.0 * g0["w"] / g0["n"], 1)
            allmv = [x for x in g0["mv"] if x is not None]
            avg = (round(sum(allmv) / len(allmv), 2)
                   if allmv else None)
            wmv = g0.get("wins") or []
            avg_win = (round(sum(wmv) / len(wmv), 2)
                       if wmv else None)
            regtab = {k: {"n": v["n"],
                          "win_pct": round(100.0 * v["w"]
                                           / v["n"], 1)}
                      for k, v in g0["reg"].items()
                      if v["n"] >= 3}
            cr = regtab.get(cur_regime, {})
            council.append({
                "engine": e, "link": link_for(e), "n": g0["n"], "win_pct": wr,
                "wilson_lb": lb, "avg_move_pct": avg,
                "direction_bias": ("DOWN" if g0["dn"] > g0["up"]
                                   else "UP"),
                "win_by_regime": regtab,
                "regime_fit_now": cr.get("win_pct"),
                "why": ("proven at wilson-lb %.1f%% over %d calls; "
                        "%s-biased; strongest regime %s"
                        % (lb, g0["n"],
                           "DOWN" if g0["dn"] > g0["up"] else "UP",
                           max(regtab.items(),
                               key=lambda kv:
                               kv[1]["win_pct"])[0]
                           if regtab else "n/a"))})
    council.sort(key=lambda x: -x["wilson_lb"])
    seats = {c["engine"]: c for c in council}
    # latest-any-status call per engine (accountability fallback)
    latest = {}
    for it in items:
        e = eng_of(it)
        if e not in seats:
            continue
        sym = sym_of(it)
        lbl = sym or str(it.get("signal_value")
                         or str(it.get("signal_id")
                                or "?").split("#")[0])[:16].upper()
        if not lbl or lbl in ("NONE", "?"):
            continue
        ep = F(it.get("logged_epoch")) or 0
        cur = latest.get(e)
        if cur is None or ep > cur[0]:
            latest[e] = (ep, it, lbl, bool(sym))
    # open-signal pass: council votes
    now_ep = time.time()
    votes = {}
    for it in items:
        if str(it.get("status")) not in ("pending", "partial"):
            continue
        e = eng_of(it)
        c = seats.get(e)
        if not c:
            continue
        # regime filter: engine must be fit in current regime
        # (>=52% there, or no regime data -> allow with penalty)
        rf = c.get("regime_fit_now")
        if rf is not None and rf < 52.0:
            continue
        sym = sym_of(it)
        if not sym or not __import__("call_side").side(it.get("predicted_direction"), 0):
            continue
        ep = F(it.get("logged_epoch")) or 0
        hz = F(it.get("horizon_days_primary")) or 21
        if now_ep - ep > hz * 86400:
            continue
        pd = "DOWN" if is_down(it.get("predicted_direction")) else "UP"
        conf = F(it.get("confidence")) or 0.0
        mag = F(it.get("predicted_magnitude_pct"))
        cand = {"symbol": sym, "direction": pd,
                "confidence": conf,
                "logged_at": str(it.get("logged_at"))[:16],
                "age_d": round((now_ep - ep) / 86400, 1),
                "horizon_days": int(hz),
                "expected_return_pct": (round(mag, 1)
                                        if mag is not None
                                        else None),
                "expected_basis": ("logged"
                                   if mag is not None
                                   else "engine_avg_win")}
        tc = c.get("_top")
        if (tc is None or conf > tc["confidence"]
                or (conf == tc["confidence"]
                    and cand["age_d"] < tc["age_d"])):
            c["_top"] = cand
        w0 = c["wilson_lb"] / 100.0 * (1.0 if rf is None
                                       else min(1.2, rf / 60.0))
        # ops 4339: ONE vote per engine per symbol -- independence
        # is the whole point; stacked re-logs are not new evidence.
        v0 = votes.setdefault(sym, {"by_eng": {}})
        prev = v0["by_eng"].get(e)
        if prev is None or c["wilson_lb"] > prev["wilson_lb"]:
            v0["by_eng"][e] = {"engine": e,
                               "link": link_for(e),
                               "direction": pd,
                               "wilson_lb": c["wilson_lb"],
                               "regime_fit": rf, "w": w0}
    for c in council:
        tc = c.pop("_top", None)
        if tc:
            tc["state"] = "OPEN"
            tc["tradable"] = True
        else:
            lt = latest.get(c["engine"])
            if lt:
                ep0, it0, sym0, trad0 = lt
                w0h, r0h = outcome(it0)
                pd0 = str(it0.get("predicted_direction")
                          or "UP")
                tc = {"symbol": sym0, "tradable": trad0,
                      "direction": pd0,
                      "state": ("GRADED"
                                if w0h is not None else "OPEN"),
                      "hit": w0h,
                      "realized_return_pct": (round(r0h, 1)
                                              if r0h is not None
                                              else None),
                      "confidence": F(it0.get("confidence")),
                      "logged_at": str(it0.get("logged_at"))[:16],
                      "age_d": round((now_ep - ep0) / 86400, 1),
                      "horizon_days": int(
                          F(it0.get("horizon_days_primary"))
                          or 21),
                      "expected_return_pct": None,
                      "expected_basis": "latest_call"}
        if tc and tc.get("expected_return_pct") is None:
            aw = (c.get("avg_win_move_pct")
                  or c.get("avg_move_pct"))
            if aw is not None:
                tc["expected_return_pct"] = round(
                    abs(aw) * (-1 if is_down(tc["direction"])
                               else 1), 1)
                if tc.get("expected_basis") != "logged":
                    tc["expected_basis"] = "engine_avg"
            else:
                tc["expected_basis"] = "insufficient_history"
        c["top_call"] = tc
    consensus = []
    for sym, v0 in votes.items():
        evs = list(v0["by_eng"].values())
        n_e = len(evs)
        ups = [x for x in evs if x["direction"] != "DOWN"]
        dns = [x for x in evs if x["direction"] == "DOWN"]
        if n_e >= 2 and (not ups or not dns):
            score = sum(x["w"] for x in evs)
            consensus.append({
                "symbol": sym,
                "direction": "UP" if ups else "DOWN",
                "council_n": n_e,
                "weighted_score": round(score, 3),
                "engines": sorted(
                    ({k: x[k] for k in ("engine", "link",
                                        "direction", "wilson_lb",
                                        "regime_fit")}
                     for x in evs),
                    key=lambda x: -x["wilson_lb"]),
                "regime": cur_regime})
    consensus.sort(key=lambda x: (-x["council_n"],
                                  -x["weighted_score"]))
    # self-log consensus into the ledger (the council gets graded)
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    logged = 0
    for c0 in consensus[:12]:
        try:
            tbl.put_item(Item={
                "signal_id": "alpha-council#%s#%s"
                             % (c0["symbol"], today),
                "signal_type": "eng:alpha-council",
                "logged_at": datetime.now(
                    timezone.utc).isoformat(),
                "logged_epoch": Decimal(str(int(now_ep))),
                "status": "pending",
                "predicted_direction": c0["direction"],
                "signal_value": c0["symbol"],
                "horizon_days_primary": Decimal("21"),
                "check_windows": ["7", "14", "21"],
                "regime_at_log": cur_regime,
                "metadata": {"engine": "alpha-council",
                             "council_n": Decimal(
                                 str(c0["council_n"])),
                             "weighted_score": Decimal(
                                 str(c0["weighted_score"]))},
                "ttl": Decimal(str(int(now_ep)
                                   + 180 * 86400))})
            logged += 1
        except Exception as e2:
            print("[council] log fail %s: %s"
                  % (c0["symbol"], e2))
    out = {"engine": "justhodl-alpha-council", "version": "1.1",
           "generated_at": datetime.now(timezone.utc).isoformat(),
           "elapsed_s": round(time.time() - t0, 1),
           "membership_rule": "wilson_lb>=55 & n>=10",
           "current_regime": cur_regime, "risk_posture": posture,
           "n_council": len(council), "council": council,
           "n_consensus": len(consensus),
           "consensus_calls": consensus[:40],
           "self_logged": logged,
           "note": ("the council logs its own calls as "
                    "eng:alpha-council -- it must earn its row "
                    "on the leaderboard like everyone else")}
    from research_network_consumer import attach
    attach(out, s3, B, "alpha-council")
    s3.put_object(Bucket=B, Key=OUT,
                  Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json",
                  CacheControl="no-cache")
    print(json.dumps({"ok": True, "council": len(council),
                      "consensus": len(consensus),
                      "self_logged": logged,
                      "regime": cur_regime}))
    return {"ok": True}
