"""justhodl-live-scorecard: price series on one basis, and the two public documents. Pure Python, no I/O."""
from __future__ import annotations

from datetime import date

import ls_core as K
import ls_sources as S

CALL_FIELDS = ["i", "q", "k", "o", "n", "s", "t0", "px", "c", "cd", "e", "ep", "x", "xp", "ret", "ben", "ok", "t1", "st", "tg", "hit", "r0", "r",
               "w7", "w30", "w91", "np", "wait", "h", "g"]
MAX_ROWS = 12000


def total_return(days, closes, factors, divs):
    """(price on the last day's share basis, total-return index) from raw closes, split factors to the last day and cash
    dividends {ex-date: amount per share as paid}."""
    p = [c * f for c, f in zip(closes, factors)]
    tr = [100.0]
    for i in range(1, len(p)):
        cash = 0.0
        for d in divs:
            if days[i - 1] < d <= days[i]:
                cash += divs[d] * factors[i]
        tr.append(tr[-1] * (p[i] + cash) / p[i - 1])
    return p, tr[:len(p)]


def bill_index(cal, dtb3):
    """Treasury bills as an index on the sessions, from FRED DTB3 (discount rate, per cent)."""
    out, rate, j = [100.0], None, 0
    rows = sorted(dtb3)
    for i in range(1, len(cal)):
        while j < len(rows) and rows[j][0] <= cal[i - 1]:
            rate = rows[j][1]
            j += 1
        r = rate if rate is not None else (rows[0][1] if rows else 0.0)
        gap = (date.fromisoformat(cal[i]) - date.fromisoformat(cal[i - 1])).days
        out.append(out[-1] * (1 + r / 100.0 * gap / 360.0))
    return out


def older(summary, k=12):
    """the older signals the grading loop has already graded on real calls, best and worst against the S&P 500."""
    types = (summary or {}).get("by_signal_type") or {}
    rows = []
    for st, g in types.items():
        a = g.get("avg_alpha_vs_spy_pct")
        if a is None or (g.get("signals") or 0) < 20 or (g.get("n_alpha_vs_spy") or 0) < 50:
            continue
        weeks = g.get("weeks")
        if weeks is not None and weeks < 4:
            continue
        rows.append({"id": st, "n": g.get("n"), "signals": g.get("signals"), "right": g.get("hit_rate"), "lead": a, "first": g.get("first"),
                     "last": g.get("last"), "weeks": weeks})
    rows.sort(key=lambda r: -r["lead"])
    beat = sum(1 for r in rows if r["lead"] > 0)
    return {"graded": (summary or {}).get("by_status", {}).get("graded"), "types": len(rows), "beat": beat, "best": rows[:k],
            "worst": rows[-k:][::-1] if len(rows) > k else [], "generated_at": (summary or {}).get("generated_at")}


def words(rows, cal, n_calls, first_after_idx):
    n = max(0, len(cal) - 1 - first_after_idx)
    if first_after_idx >= len(cal):
        return "%s calls logged. The first close after the first log has not printed yet, so nothing has a result." % format(n_calls, ",")
    if n == 0:
        return "%s calls logged and in at the %s close. The first results come with the next close." % (format(n_calls, ","), cal[-1])
    act = [r for r in rows if r.get("lead") is not None and r["kind"] != "macro"]
    up = [r for r in act if r["lead"] > 0]
    head = "Day %d: %d of %d lists are doing better than the S&P 500 so far." % (n, len(up), len(act))
    if n < K.MIN_SESSIONS:
        return head + " Too early to judge: it takes %d sessions, about six months." % K.MIN_SESSIONS
    good = [r for r in act if r["verdict"]["status"] == "works"]
    bad = [r for r in act if r["verdict"]["status"] == "fails"]
    return head + " %d have a steady lead, %d steadily lag." % (len(good), len(bad))


def corrections(state):
    """each fault found after a log entry was written, with what became of the calls it touched."""
    at = {p["id"]: p for p in state["parts"]}
    out = []
    for c in state.get("corrections") or []:
        p = at.get(c.get("part")) or {}
        eps = [e for e in state["eps"] if e["t0"] == p.get("t") and e["q"] in (c.get("lists") or [])]
        out.append({**{k: c.get(k) for k in ("id", "part", "found", "text", "logged_at", "in_part")}, "day": p.get("day"),
                    "lists": [S.META[i]["name"] for i in c.get("lists") or [] if i in S.META], "calls": len(eps),
                    "withdrawn": sum(1 for e in eps if e.get("wd"))})
    return out


def documents(state, readings, conclusion, cal, px, start, log, summary, gen, prices_to, notes):
    last = state["parts"][-1]["t"] if state["parts"] else None      # what the last entry added and dropped, also on a run that logged nothing
    opened, closed = [e for e in state["eps"] if e["t0"] == last], [e for e in state["eps"] if last and e.get("t1") == last]
    known = {e["k"]: e["n"] for e in state["eps"] if e.get("n") and not e.get("wd")}
    for e in state["eps"]:
        if not e.get("n") and known.get(e["k"]):
            e["n"] = known[e["k"]]          # some engines publish a code without its name
    rets = {k: K.daily(v["tr"]) for k, v in px.items() if not v.get("problem")}
    rows, nav = [], {}
    for s in S.SOURCES:
        sid, meta = s[0], S.META[s[0]]
        if meta["kind"] == "macro":
            continue
        fl = K.follow(sid, meta["kind"], state, cal, px, rets, start)
        r = K.score_source(sid, meta, state, cal, fl)
        rd = readings.get(sid) or {}
        r["hist"] = rd.get("hist") or (state.get("hist") or {}).get(sid)
        r["hist_note"] = rd.get("hist_note")
        r["status"] = rd.get("status")
        r["text"] = rd.get("text")
        if meta["kind"] == "timing":
            ch = state["expo"].get(sid) or []
            r["expo"], r["since"], r["changes"] = (ch[-1][1], ch[-1][0][:10], len(ch)) if ch else (None, None, 0)
        if meta["kind"] == "book":
            r["weights"] = (state["weights"].get(sid) or [[None, {}]])[-1][1]
        rows.append(r)
        if fl and fl["nav"] and (r.get("lead") is not None or len(fl["nav"]) < 2):
            nav[sid] = {"from": fl["from"], "v": fl["nav"]}
    order = {s[0]: i for i, s in enumerate(S.SOURCES)}
    rows.sort(key=lambda r: (r.get("lead") is None, -(r.get("lead") or 0), order[r["id"]]))
    i0 = min(start, len(cal))
    dates = cal[i0:]
    spx = px["SPY"]["tr"][i0:]
    bill = px[K.BILLS]["tr"][i0:]
    base = lambda v: [round(x / v[0] * 100, 4) for x in v] if v else []  # noqa: E731
    live = [e for e in state["eps"] if not e.get("wd")]
    lite = lambda e: {k: e[k] for k in ("q", "k", "o", "n", "s", "c", "cd", "px", "r", "t0") if e.get(k) is not None}  # noqa: E731
    narrow = [s[0] for s in S.SOURCES if s[3] in ("buy", "sell")]
    pick = lambda lst: [lite(e) for e in lst if e["q"] in narrow][:400]  # noqa: E731
    doc = {"engine": "justhodl-live-scorecard", "generated_at": gen, "started": state["started"], "as_of": prices_to,
           "first_close": dates[0] if dates else None, "sessions": max(0, len(dates) - 1), "need_sessions": K.MIN_SESSIONS,
           "headline": words(rows, cal, len(live), start),
           "counts": {"calls": len(live), "open": sum(1 for e in live if e.get("t1") is None), "closed": sum(1 for e in live if e.get("t1")),
                      "graded": sum(1 for e in live if e.get("ret") is not None), "right": sum(e.get("ok") or 0 for e in live),
                      "no_price": sum(1 for e in live if e.get("np")), "lists": sum(1 for r in rows if r.get("status") in ("read", "empty"))},
           "bench": {"spx": K._r(spx[-1] / spx[0] - 1) if len(spx) > 1 else None, "bills": K._r(bill[-1] / bill[0] - 1) if len(bill) > 1 else None},
           "conclusion": conclusion, "rows": rows, "dates": dates, "spx": base(spx), "bills": base(bill), "nav": nav,
           "decisions": [lite(e) | {f: e[f] for f in ("ret", "ben", "ok", "e", "g", "ep", "xp") if e.get(f) is not None} for e in state["eps"]
                         if e["q"] in ("best_trades", "dec_buy", "dec_sell", "sec_buy", "sec_sell") and e.get("t1") is None],
           "corrections": corrections(state), "macro": state["macro"][-120:], "opened": pick(opened), "closed": pick(closed), "opened_n": len(opened), "closed_n": len(closed),
           "sources": [{"id": s[0], "name": s[1], "status": (readings.get(s[0]) or {}).get("status"), "written": (readings.get(s[0]) or {}).get("written"),
                        "n": len((readings.get(s[0]) or {}).get("calls") or []), "no_price": [r.get("o") for r in (readings.get(s[0]) or {}).get("no_price") or []][:20],
                        "why": (readings.get(s[0]) or {}).get("error")} for s in S.SOURCES],
           "not_covered": S.NOT_COVERED, "log": log, "older": older(summary), "notes": notes,
           "rules": {"entry": "first US close after the call was logged", "exit": "first US close after its engine dropped it",
                     "against": "S&P 500 (SPY) over the same closes, dividends included; S&P 500 calls against Treasury bills",
                     "windows": list(K.WINDOWS), "verdict": "t-stat of 5-session leads after %d sessions" % K.MIN_SESSIONS}}
    return doc, calls_document(state, gen, prices_to)


def calls_document(state, gen, prices_to):
    kind = {s[0]: s[3] for s in S.SOURCES}
    listed = [e for e in state["eps"] if kind.get(e["q"]) in ("buy", "sell") and not e.get("wd")]
    order = {s[0]: i for i, s in enumerate(S.SOURCES)}
    listed.sort(key=lambda e: (order.get(e["q"], 99), e.get("r0") or 999, e["i"]))
    listed.sort(key=lambda e: e["t0"], reverse=True)         # newest first, then best trades, final decisions and the rest in page order
    rows = []
    for e in listed[:MAX_ROWS]:
        w = e.get("w") or {}
        r = []
        for f in CALL_FIELDS:
            if f in ("w7", "w30", "w91"):
                v = w.get(f[1:])
                r.append([v[1], v[2]] if v else None)
            else:
                r.append(e.get(f))
        rows.append(r)
    wide = {}
    for sid in ("lean_buy", "sell_watch"):
        eps = [e for e in state["eps"] if e["q"] == sid and not e.get("wd") and e.get("ret") is not None]
        eps.sort(key=lambda e: -(e["ret"] - e["ben"]))
        lite = [[e["k"], e.get("n"), e["t0"][:10], e["ret"], e["ben"]] for e in eps]
        wide[sid] = {"n": sum(1 for e in state["eps"] if e["q"] == sid and not e.get("wd")), "graded": len(eps), "best": lite[:15], "worst": lite[-15:][::-1] if len(lite) > 15 else []}
    return {"engine": "justhodl-live-scorecard", "generated_at": gen, "as_of": prices_to, "fields": CALL_FIELDS, "n": len(listed), "shown": len(rows),
            "rows": rows, "wide": wide}
