"""versions - how the market AI improves itself without anyone touching it.

Every day a new version is taught on everything that has matured since. It is used only if it passes an exam: the new version and
the one in use are both sat in front of the newest year of outcomes, each as it was taught before that year began, so neither has
seen the answers. If the new one is not at least as good, the one in use stays. Every version is kept.

A change of recipe (another method, other readings) must clear a much higher bar: clearly better on the whole record AND ahead on
at least 40 of its own published, graded days."""
from __future__ import annotations

import numpy as np

import learn as L
import models as M

EXAM = 364
LIVE_DAYS = 40


def first_recipe(recs):
    """the starting recipe, picked on 2003-2010 alone; web readings come in only if they helped in those years."""
    by = {(r["method"], r["inputs"]): r for r in recs}
    ok = [r for r in recs if r["dev"]]
    if not ok:
        return ["both together", "without the web"]
    b = max(ok, key=lambda r: r["dev"]["skill"])
    twin = by.get((b["method"], "without the web"))
    if b["inputs"] in ("everything", "with his notes"):             # strangers' text and his own ideas wait on trial until they prove themselves
        if twin is None or not twin["dev"] or twin["dev"]["skill"] >= b["dev"]["skill"]:
            b = twin or by["both together", "without the web"]
    return [b["method"], b["inputs"]]


def standing(judged, tries):
    """'firm': clearly beats the usual odds even after counting everything tried; 'weak': ahead, might be luck; 'none'."""
    u = judged
    if not u or u["skill"] <= 0 or u["luck"] is None:
        return "none"
    return "firm" if u["luck"] <= 0.05 / tries + 1e-9 else "weak" if u["luck"] <= 0.05 else "none"


def teach(X, names, t, days, h, fit, raw, last, ov):
    """a version taught on everything known on `last`, and its exam copy, taught on what was known a year and one horizon before."""
    out = {}
    for part, cut in (("live", last + 1), ("exam", last - EXAM - h)):
        tr = np.isfinite(t["train"]) & (days + h < cut)
        cal = L.calibrate(raw, t["y"], days + h < cut, ov)
        if tr.sum() < 200 or np.std(t["train"][tr]) == 0 or cal is None:
            return None
        out[part] = {"cut": int(cut), "lessons": int(tr.sum()), "cal": cal, "model": M.pack(fit(X[tr], t["train"][tr], 0), names)}
    return out


def exam(ver, X, ix, y, days, h, last):
    """average miss (Brier) of the exam copy over the newest year of known outcomes, none of which it has seen."""
    te = np.isfinite(y) & (days >= last - EXAM - h) & (days + h <= last)
    if te.sum() < 20:
        return None, 0
    p = L.to_odds(ver["exam"]["cal"], M.run(ver["exam"]["model"], X[te], ix))
    return float(np.mean((p - y[te]) ** 2)), int(te.sum())


def usual_miss(base, y, days, h, last):
    """the usual odds sat in front of the same exam."""
    te = np.isfinite(y) & np.isfinite(base) & (days >= last - EXAM - h) & (days + h <= last)
    return float(np.mean((base[te] - y[te]) ** 2)) if te.sum() >= 20 else None


def challenge(recs, now, y, days, graded):
    """a recipe that deserves to replace the one in use, or None. graded: {recipe text: (its average live miss, days)}."""
    cur = next((r for r in recs if [r["method"], r["inputs"]] == now), None)
    if cur is None:
        return None
    best = None
    for r in recs:
        k = [r["method"], r["inputs"]]
        g, c = graded.get(" | ".join(k)), graded.get(" | ".join(now))
        if k == now or not g or not c or g[1] < LIVE_DAYS or g[0] >= c[0]:
            continue
        b = L.better(r["p"], cur["p"], y, days, L.FIRST_ODDS, 2100, 26)
        if b and b["luck"] is not None and b["luck"] < 0.05 / len(recs) and b["gain"] > 0 and (best is None or b["gain"] > best[1]):
            best = (k, b["gain"])
    return best[0] if best else None


def challenge_names(tests, live, now):
    """a way of picking that deserves to replace the one in use. tests: {way: how much better it ordered the names in unseen years};
    live: {way: (average order on its graded days, days)}."""
    best = None
    for w, t in tests.items():
        a, b = live.get(w), live.get(now)
        if w == now or not t or t["luck"] is None or t["gain"] <= 0 or t["luck"] >= 0.05 / max(1, len(tests)):
            continue
        if a and b and a[1] >= LIVE_DAYS and a[0] > b[0] and (best is None or t["gain"] > best[1]):
            best = (w, t["gain"])
    return best[0] if best else None
