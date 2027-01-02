"""justhodl-combined-score: today's state of each tested signal, and the changes since the last run. Pure Python, no I/O.

states(...) reads the documents the other engines already publish and returns one row per signal; diff(old, new) gives the
flips. The engine e-mails the flips to the system's notice address (the SNS topic the morning freshness notice uses) and
keeps the last 200 in data/signal-alerts.json for the page."""
from __future__ import annotations

SIGNALS = [
    # id, name, verdict of its test (edge = return edge after 2010; risk = cut risk only; none = neither), where it comes from
    ("score_spx", "Combined score for the S&P 500", "none", "combined score"),
    ("vrp", "Volatility risk premium rule (S&P 500)", "edge", "quant tools"),
    ("blead", "High beta running while leaders go sideways", "edge", "beta vs leaders"),
    ("liq", "Fed net liquidity (4-week change)", "edge", "quant tools"),
    ("cusum", "CUSUM trend break (S&P 500)", "risk", "quant tools"),
    ("credit", "Credit spread trend", "risk", "quant tools"),
    ("vts", "VIX term structure", "risk", "quant tools"),
    ("regime", "Market regime (hidden Markov model)", "risk", "quant tools"),
    ("trend_spx", "S&P 500 against its 10-month average", "risk", "combined score"),
]
TEXT = {
    "score_spx": {"buy": "Buy: the S&P 500 scores in the top 30% of all markets\' 1996-2010 scores", "hold": "Hold: the S&P 500 scores in the middle",
                  "sell": "Sell: the S&P 500 scores in the bottom 30% of all markets\' 1996-2010 scores"},
    "vrp": {True: "Hold the S&P 500 (VIX above the GARCH forecast)", False: "Step out of the S&P 500 (VIX under the GARCH forecast)"},
    "blead": {"ON": "On: high beta is running while leaders go sideways", "OFF": "Off"},
    "liq": {True: "Rising: hold the week after a 4-week rise", False: "Falling"},
    "cusum": {1: "Upward break", 0: "No break", -1: "Downward break: hold half"},
    "credit": {True: "Widening: spreads above their 1-year average", False: "Not widening"},
    "vts": {True: "Backwardation: VIX above the 3-month VIX, cash under the rule", False: "Normal: VIX under the 3-month VIX"},
    "regime": {"calm": "Calm: full exposure under the rule", "stressed": "Stressed: half exposure", "crisis": "Crisis: a quarter"},
    "trend_spx": {True: "Above its 10-month average: hold", False: "Below its 10-month average: bills under the rule"},
}


def _key(v):
    return v if isinstance(v, (str, int)) else bool(v)


def states(board, market, timing, regime, beta, qt, faber_now, spx_verdict=None):
    """one row per signal: {id, n, verdict, state, text, d} (state None when the source is missing). spx_verdict: what the score's
    own test says for the S&P 500, which is not the verdict across all markets."""
    spx = next((b for b in board or [] if b.get("id") == "SPY"), None) or {}
    mn = (market or {}).get("now") or {}
    tn = (timing or {}).get("now") or {}
    rg = (regime or {}).get("now") or {}
    br = (beta or {}).get("reading") or {}
    qrow = next((r for r in (qt or {}).get("board") or [] if r.get("id") == "SPY"), None) or {}
    raw = {
        "score_spx": (spx.get("read"), spx.get("month")),
        "vrp": ((mn.get("vrp") or {}).get("hold"), (mn.get("vrp") or {}).get("d") or (market or {}).get("as_of")),
        "blead": (br.get("signal"), br.get("date")),
        "liq": ((tn.get("liq") or {}).get("rising"), (tn.get("liq") or {}).get("d")),
        "cusum": ((qrow.get("cusum") or {}).get("state"), qrow.get("d")),
        "credit": ((mn.get("credit") or {}).get("widening"), (mn.get("credit") or {}).get("d") or (market or {}).get("as_of")),
        "vts": ((tn.get("vts") or {}).get("backwardation"), (tn.get("vts") or {}).get("d")),
        "regime": (rg.get("state"), rg.get("d")),
        "trend_spx": (((faber_now or {}).get("SPY") or {}).get("up"), None),
    }
    out = []
    for sid, n, verdict, src in SIGNALS:
        v, d = raw.get(sid, (None, None))
        if sid == "score_spx" and spx_verdict:
            verdict = spx_verdict
        if v is None:
            out.append({"id": sid, "n": n, "verdict": verdict, "src": src, "state": None, "text": "not read today", "d": d})
            continue
        k = _key(v)
        out.append({"id": sid, "n": n, "verdict": verdict, "src": src, "state": k,
                    "text": TEXT.get(sid, {}).get(k, str(k)), "d": d})
    return out


def diff(old_rows, new_rows, today):
    """flips between two state lists (a missing state on either side is not a flip)."""
    old = {r["id"]: r for r in old_rows or []}
    ev = []
    for r in new_rows:
        o = old.get(r["id"])
        if not o or o.get("state") is None or r.get("state") is None:
            continue
        if o["state"] != r["state"]:
            ev.append({"date": today, "id": r["id"], "n": r["n"], "verdict": r["verdict"], "from": o["state"],
                       "to": r["state"], "from_text": o.get("text"), "text": r["text"]})
    return ev


def carry_since(old_rows, new_rows, today):
    """each row keeps the day its state began."""
    old = {r["id"]: r for r in old_rows or []}
    for r in new_rows:
        o = old.get(r["id"])
        if o and o.get("state") == r.get("state") and o.get("since"):
            r["since"] = o["since"]
        else:
            r["since"] = today if r.get("state") is not None else None
    return new_rows


def message(events, rows, page):
    """plain text for the notice e-mail."""
    edge = [e for e in events if e["verdict"] == "edge"]
    head = "%d tested signal%s changed" % (len(events), "" if len(events) == 1 else "s")
    lines = [head + ":", ""]
    for e in sorted(events, key=lambda x: x["verdict"] != "edge"):
        tag = {"edge": "showed an edge since 2011", "risk": "cuts risk only"}.get(e["verdict"], "no edge in its test")
        lines.append("- %s (%s): %s" % (e["n"], tag, e["text"]))
        if e.get("from_text"):
            lines.append("  was: %s" % e["from_text"])
    lines += ["", "Where every signal stands now:"]
    for r in rows:
        lines.append("- %s: %s" % (r["n"], r["text"]))
    lines += ["", "Each one's tested record: " + page, "",
              "Research only, from free and already-paid data in JustHodl. Sent by justhodl-combined-score."]
    first = (edge or events)[0]
    short = first["text"].split(" (")[0].split(":")[0]
    subject = "JustHodl alert: %s: %s" % (first["n"], short) + (" (+%d more)" % (len(events) - 1) if len(events) > 1 else "")
    return subject[:100], "\n".join(lines)
