"""lab: what the videos teach on single charts, written as rules that can be tested. Every rule is known at the close it fires on."""
import json, sys
import numpy as np, lab_tape as T
from lab_tape import rmean, rmax, rmin, rstd, lag
def first(x, gap=20):
    """a rule that stays lit counts once; again only after it has been dark for gap sessions"""
    i = np.nonzero(np.nan_to_num(x).astype(bool))[0]
    if not len(i): return i
    k = [i[0]]
    for a, b in zip(i[:-1], i[1:]):
        if b - a > gap: k.append(b)
    return np.array(k)
def since(x, n):
    """did it happen within the last n sessions, today included"""
    return rmax(x.astype(float), n) > 0
def causal_marks(B):
    """the chart's BOTTOM and ACCUM marks as they stood on the day, without knowing that no lower low would follow"""
    h, l, c, o = B["h"], B["l"], B["c"], B["o"]; n = len(c)
    hi = lag(rmax(h, 252), 1); l252 = lag(rmin(l, 252), 1); l126 = lag(rmin(l, 126), 1)
    L15 = lag(rmin(l, 15), 1); R10 = np.full(n, np.nan); R10[:n - 10] = rmin(l, 10)[10:]
    isl = (l <= L15) & (l <= R10) & (l / hi - 1 <= -.12) & ((l <= l126 * 1.008) | (l <= l252 * 1.008))
    out, acc, last = [], [], None
    for b in np.nonzero(isl)[0]:
        if b < 260 or b + 40 >= n or c[b + 1:b + 13].max() / l[b] - 1 < .04: continue
        if last is not None and b - last <= 100 and l[b] >= l[last]: continue
        last = b; out.append(b + 40); creek = h[b]
        for k in range(1, 51):
            j = b + k
            if j >= n: break
            creek = max(creek, h[j])
            if k >= 8 and h[b:j].max() < h[j] and c[j] > o[j] and c[j] >= l[b] * 1.06 and c[j] >= creek * .998:
                acc.append((j, b)); break
    return {"now_bottom": out, "now_acc_seen": [max(j, b + 40) for j, b in acc if b + 40 < n], "now_acc_bar": [j for j, b in acc if j >= b + 12]}
def rules(B):
    o, h, l, c, v, r = (B[k] for k in ("o", "h", "l", "c", "v", "r")); n = len(c)
    Z = causal_marks(B)
    V50 = lag(rmean(v, 50), 1); rv = v / V50; tr = np.maximum(h, lag(c, 1)) - np.minimum(l, lag(c, 1)); atr = lag(rmean(tr, 20), 1); wide = tr / atr
    clv = (c - l) / np.maximum(h - l, 1e-9); up = c > lag(c, 1); vol = B["vol"]
    hi252, lo252 = lag(rmax(h, 252), 1), lag(rmin(l, 252), 1); ma50, ma200 = rmean(c, 50), rmean(c, 200)
    uv = rmean(np.where(up, v, 0), 40) / rmean(v, 40)
    def box(W):
        """the last W sessions before the last three: a sideways range, and what came before it"""
        RH, RL = lag(rmax(h, W), 3), lag(rmin(l, W), 3); w = RH / RL - 1; s, e = lag(c, W + 2), lag(c, 3)
        side = (np.abs(e / s - 1) < .35 * w) & (w < 9 * vol * np.sqrt(W / 20.)) & (w > .04)
        top, bot = lag(rmax(h, 189), W + 3), lag(rmin(l, 189), W + 3)
        acc = side & (RL / top - 1 <= -.25) & (s / top - 1 <= -.15); dis = side & (RH / bot - 1 >= .40) & (RH >= .97 * np.maximum(top, RH)) & (s / bot - 1 >= .25)
        flat = side & (RH >= .97 * hi252)
        return RH, RL, acc, dis, flat
    for W in (40, 100):
        RH, RL, acc, dis, flat = box(W); w = str(W); mid = (RH + RL) / 2
        brk = since(l < RL * .995, 3)
        sp = acc & brk & (c > RL * 1.005) & up; vb = rmax(np.where(l < RL * .995, rv, 0), 3)
        Z["spring" + w] = first(sp); Z["spring_quiet" + w] = first(sp & (vb < 1)); Z["spring_loud" + w] = first(sp & (vb >= 1.8))
        out = acc & (c > RH * 1.002) & (lag(c, 1) <= RH * 1.01)
        Z["base_break" + w] = first(out); Z["sos" + w] = first(out & (rv >= 1.5) & (wide >= 1.3) & (clv >= .6)); Z["base_break_thin" + w] = first(out & (rv < 1))
        Z["demand" + w] = first(acc & (uv >= .6)); Z["supply_in_base" + w] = first(acc & (uv <= .42))
        q10 = rmean(v, 10) / lag(rmean(v, 50), 10); t10 = rmean(tr, 10) / lag(rmean(tr, 50), 10)
        Z["dry_tight" + w] = first(acc & (q10 < .7) & (t10 < .7) & (c > mid)); Z["dry_tight_high" + w] = first(flat & (q10 < .7) & (t10 < .7) & (c > mid))
        g20 = np.abs(c / lag(c, 20) - 1) < .5 * vol * np.sqrt(20); heavy = rmean(v, 20) / lag(rmean(v, 60), 20) >= 1.4
        Z["absorb_low" + w] = first(acc & g20 & heavy & (c < mid)); Z["churn_high" + w] = first(dis & g20 & heavy & (c > mid))
        a, b_, d_ = rmin(l, 13), lag(rmin(l, 13), 13), lag(rmin(l, 13), 26)
        Z["rising_lows" + w] = first(acc & (a > b_ * 1.01) & (b_ > d_ * 1.01))
        ut = dis & since(h > RH * 1.005, 3) & (c < RH * .995) & ~up; vu = rmax(np.where(h > RH * 1.005, rv, 0), 3)
        Z["upthrust" + w] = first(ut); Z["upthrust_loud" + w] = first(ut & (vu >= 1.8)); Z["upthrust_quiet" + w] = first(ut & (vu < 1))
        sow = dis & (c < RL * .998); Z["range_lost" + w] = first(sow); Z["sow" + w] = first(sow & (rv >= 1.5) & (clv <= .4))
        Z["supply_high" + w] = first(dis & (uv <= .42)); Z["demand_high" + w] = first(dis & (uv >= .6))
        piv = flat & (c > np.maximum(RH, hi252) * 1.001)
        Z["pivot" + w] = first(piv); Z["pivot_loud" + w] = first(piv & (rv >= 1.5) & (clv >= .6)); Z["pivot_thin" + w] = first(piv & (rv < 1))
        ev = np.zeros(n); ev[Z["pivot" + w]] = 1; ev[Z["base_break" + w]] = 1                # what a break does next: right at once, idle, or back in the range
        lev = np.full(n, np.nan); px = np.full(n, np.nan); i = np.nonzero(ev)[0]
        ok = i[i + 10 < n]; p10 = c[ok + 10] / c[ok] - 1; f5 = np.array([c[j + 1:j + 6].min() for j in ok]) < RH[ok] if len(ok) else np.zeros(0, bool)
        Z["works_at_once" + w] = ok[(p10 >= .05)] + 10; Z["idle_10" + w] = ok[np.abs(p10) < .02] + 10; Z["break_fails" + w] = ok[f5] + 5
        pull = []
        for j in i:                                                                              # the first quiet pullback that holds, then an up day
            for k in range(j + 4, min(j + 26, n)):
                if c[k] < mid[j]: break
                if c[k - 1] <= h[j:k].max() * .97 and v[k - 4:k].mean() < .8 * V50[j] and c[k] > c[k - 1] and l[k - 4:k].min() > RH[j] * .97: pull.append(k); break
        Z["back_up" + w] = pull
    # trends: still healthy, or ending
    hh = c >= rmax(c, 252); tr_up = (c > ma50) & (ma50 > ma200) & (c / lo252 - 1 >= .3)
    was = lag(tr_up.astype(float), 3) > 0
    pb = c / rmax(h, 20) - 1; q5 = rmean(v, 5) / V50
    Z["pull_quiet"] = first(was & (pb <= -.05) & (pb >= -.12) & (q5 < .8) & up & (c > ma50), 10); Z["pull_loud"] = first(was & (pb <= -.05) & (pb >= -.12) & (q5 > 1.3) & up & (c > ma50), 10)
    Z["worst_day"] = first(was & (r <= lag(rmin(r, 126), 1)) & (r < -2.5 * vol)); Z["worst_day_loud"] = first(was & (r <= lag(rmin(r, 126), 1)) & (r < -2.5 * vol) & (rv >= 2))
    Z["reversal_bar"] = first((h > hi252) & (c < lag(l, 1)) & (rv >= 1.5)); Z["rejection_high"] = first((h > hi252) & (clv <= .25) & (wide >= 1.8) & (rv >= 1.8))
    run = c / lag(c, 15) - 1; Z["climax_run"] = first(hh & (run >= 6 * vol) & (run >= .25) & (c / lo252 >= 1.6) & since(rv >= 2, 5)); Z["run_from_base"] = first(hh & (run >= 6 * vol) & (run >= .25) & (lag(c, 15) / lo252 < 1.3))
    b50 = (lag(c, 1) >= lag(ma50, 1)) & (c < ma50 * .99) & (lag(rmean((c > ma50).astype(float), 80), 1) >= .9); Z["lost_50"] = first(b50); Z["lost_50_loud"] = first(b50 & (rv >= 1.5))
    b200 = (c < ma200 * .99) & (lag(rmean((c > ma200).astype(float), 150), 1) >= .95); Z["lost_200"] = first(b200)
    ph, pl = rmax(h, 20), lag(rmax(h, 20), 20); wl = rmin(l, 20) < lag(rmin(l, 20), 20)
    Z["lower_high_low"] = first(was & (ph < pl * .99) & wl); Z["higher_high_low"] = first((c < .8 * hi252) & (ph > pl * 1.01) & (rmin(l, 20) > lag(rmin(l, 20), 20) * 1.01) & (lag(rmin(l, 20), 20) <= lo252 * 1.02))
    vt = rmean(v, 20) / lag(rmean(v, 20), 40); Z["high_less_volume"] = first(hh & (vt < .7) & (c / lag(c, 60) > 1.05)); Z["high_more_volume"] = first(hh & (vt > 1.4) & (c / lag(c, 60) > 1.05))
    Z["new_high_first"] = first(hh, 120); Z["ath_first"] = first((c >= np.maximum.accumulate(c)) & (np.arange(n) >= 1000), 250)
    cr = (r <= -3 * vol) & (rv >= 3) & (l <= lag(rmin(l, 60), 1)) & (c / rmax(h, 60) <= .8); Z["panic_day"] = first(cr); i = first(cr); te = []
    for j in i:                                                                                 # the quiet second visit to the panic low
        peak = c[j]
        for k in range(j + 5, min(j + 45, n)):
            peak = max(peak, h[k])
            if l[k] < l[j] * .97: break
            if peak >= c[j] * 1.07 and l[k] <= l[j] * 1.05 and v[k] < .5 * v[j] and c[k] > l[k] + .5 * (h[k] - l[k]): te.append(k); break
    Z["quiet_test"] = te
    return Z
def go():
    F = T.frame(); print("base", [round(x, 4) for x in F["base"]])
    return json.dumps({k: T.judge(F, v) for k, v in T.fire(F, rules).items()})
