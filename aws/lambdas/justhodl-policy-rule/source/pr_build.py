"""Pure building blocks of the Fed policy rule monitor: where the Fed's rate stands against the rates that the classic policy rules
(Taylor 1993, the balanced approach, and an inertial rule that moves a little each month) would set from core inflation and the output
gap, every month since 1990, and a test of whether a rate far below or above the rule came before the Fed moving that way. No network."""
from __future__ import annotations

import statistics

R_STAR = 2.0
TARGET = 2.0
START = "1990-01"
SPLIT = "2011-01"
AHEAD = 12
WIDE = 1.0        # percentage points from the rule counted as "far"


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def yoy(idx):
    return {m: 100 * (v / idx[madd(m, -12)] - 1) for m, v in idx.items() if idx.get(madd(m, -12))}


def quarter_of(m):
    return "%s-%02d" % (m[:4], 3 * ((int(m[5:7]) - 1) // 3) + 1)


def gaps(gdp, pot):
    """output gap % by quarter (keys are the quarter's first month, as FRED dates them), only where real GDP is published"""
    return {q: 100 * (gdp[q] / pot[q] - 1) for q in gdp if pot.get(q)}


def rules(ff, core_idx, gdp, pot):
    infl = yoy(core_idx)
    gap = gaps(gdp, pot)
    last_gdp = max(gap) if gap else None
    out, prev_inert = [], None
    for m in sorted(infl):
        if m < START or m not in ff:
            continue
        q = quarter_of(m)
        g = gap.get(q)
        if g is None and last_gdp and q > last_gdp:
            g = gap[last_gdp]          # the newest quarter not published yet: carry the last one
        if g is None:
            continue
        p = infl[m]
        taylor = R_STAR + p + 0.5 * (p - TARGET) + 0.5 * g
        balanced = R_STAR + p + 0.5 * (p - TARGET) + 1.0 * g
        base = prev_inert if prev_inert is not None else ff[m]
        inert = 0.85 * base + 0.15 * taylor
        prev_inert = inert
        out.append([m, round(ff[m], 2), round(taylor, 2), round(balanced, 2), round(inert, 2), round(p, 2), round(g, 2)])
    return out


def rule_test(rows, ff, spx):
    """months the Fed's rate stood 1 point or more below the Taylor rule (loose) or above it (tight) against the rest: how often the rate
    was 0.25 points or more higher (loose) or lower (tight) 12 months on, and the S&P 500 over those 12 months"""
    res = {}
    for kind in ("loose", "tight"):
        per = {"early": {"in": [], "rest": []}, "late": {"in": [], "rest": []}}
        for m, f, t, *_ in rows:
            nxt = ff.get(madd(m, AHEAD))
            if nxt is None:
                continue
            moved = (nxt - f >= 0.25) if kind == "loose" else (f - nxt >= 0.25)
            sp = 100 * (spx[madd(m, AHEAD)] / spx[m] - 1) if spx.get(m) and spx.get(madd(m, AHEAD)) else None
            far = (t - f >= WIDE) if kind == "loose" else (f - t >= WIDE)
            per["late" if m >= SPLIT else "early"]["in" if far else "rest"].append((moved, sp))
        r = {}
        for p, g in per.items():
            if not g["in"] or not g["rest"]:
                continue
            sp_in = [s for _, s in g["in"] if s is not None]
            sp_rest = [s for _, s in g["rest"] if s is not None]
            r[p] = {"n_in": len(g["in"]), "n_rest": len(g["rest"]), "moved_in": round(100 * sum(x for x, _ in g["in"]) / len(g["in"])),
                    "moved_rest": round(100 * sum(x for x, _ in g["rest"]) / len(g["rest"])),
                    "spx_in": round(statistics.fmean(sp_in), 2) if sp_in else None, "spx_rest": round(statistics.fmean(sp_rest), 2) if sp_rest else None}
        e, l = r.get("early"), r.get("late")
        if not e or not l or min(e["n_in"], e["n_rest"], l["n_in"], l["n_rest"]) < 24:
            r["verdict"] = "too few months to judge"
        elif e["moved_in"] >= e["moved_rest"] + 10 and l["moved_in"] >= l["moved_rest"] + 10:
            r["verdict"] = "held up in both periods"
        else:
            r["verdict"] = "no edge"
        res[kind] = r
    res["rule"] = {"wide": WIDE, "ahead": AHEAD, "split": SPLIT, "move": 0.25}
    return res


def read_line(rows):
    if not rows:
        return ""
    m, f, t, b, i, p, g = rows[-1]
    d = f - t
    side = "%.1f points below" % -d if d < 0 else "%.1f points above" % d
    s = "The Fed's rate (%.2f%%) stands %s the Taylor rule (%.2f%%) on core inflation of %.1f%% and an output gap of %+.1f%%; " % (f, side, t, p, g)
    s += "the balanced-approach rule says %.2f%% and the slow-moving rule %.2f%%." % (b, i)
    return s


def build(ff, core_idx, gdp, pot, spx, today):
    rows = rules(ff, core_idx, gdp, pot)
    return {"generated_at": today, "cols": ["month", "fed", "taylor", "balanced", "inertial", "core_pce", "gap"], "rows": rows,
            "now": dict(zip(["month", "fed", "taylor", "balanced", "inertial", "core_pce", "gap"], rows[-1])) if rows else None,
            "test": rule_test(rows, ff, spx), "read": read_line(rows),
            "years": [[y, round(statistics.fmean(r[1] - r[2] for r in rows if r[0][:4] == y), 2)] for y in sorted({r[0][:4] for r in rows})]}
