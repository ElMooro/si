"""lab: the rules the videos give with a number in them"""
import json
import numpy as np, lab_tape as T, lab_rules as R, lab_stage as S
from lab_tape import rmean, rmax, rmin, lag
ROUND = {}
def rounds():
    if not ROUND:
        try: ROUND.update(json.loads(T.raw(T.ROOT + "round.json")))
        except Exception: ROUND["x"] = []
    return ROUND
def rules(B, g, t):
    o, h, l, c, v, r, vol = (B[k] for k in ("o", "h", "l", "c", "v", "r", "vol")); n = len(c); Z = {}; first = R.first; since = R.since
    sp = S.spy(); m = np.full(n, np.nan); q = np.arange(g, g + n) - sp["g"]; ok = (q >= 0) & (q < len(sp["a"])); m[ok] = sp["a"][q[ok]]; mup = m > rmean(m, 200)
    V50 = lag(rmean(v, 50), 1); rv = v / np.maximum(V50, 1e-9); up = c > lag(c, 1); tr = np.maximum(h, lag(c, 1)) - np.minimum(l, lag(c, 1)); atr = lag(rmean(tr, 20), 1); clv = (c - l) / np.maximum(h - l, 1e-9)
    hi252, lo252 = lag(rmax(h, 252), 1), lag(rmin(l, 252), 1); ma50, ma200 = rmean(c, 50), rmean(c, 200)
    gain = lag(c, 3) - lag(c, 129); Z["half_back_3days"] = first((lag(c, 3) / lag(c, 129) >= 1.2) & (c <= lag(c, 3) - .5 * gain) & (lag(c, 3) >= .9 * lag(hi252, 3)))
    def box(W):
        RH, RL = lag(rmax(h, W), 3), lag(rmin(l, W), 3); w = RH / RL - 1; s, e = lag(c, W + 2), lag(c, 3)
        side = (np.abs(e / s - 1) < .35 * w) & (w < 9 * vol * np.sqrt(W / 20.)) & (w > .04); top = lag(rmax(h, 189), W + 3)
        return RH, RL, side, side & (RL / top - 1 <= -.25) & (s / top - 1 <= -.15), side & (RH >= .97 * hi252)
    RH, RL, side, acc, flat = box(120); pos = (c - RL) / (RH - RL); q20 = lag(rmean(v, 20), 10) / lag(rmean(v, 60), 70)
    Z["coil_to_top"] = first(side & (q20 < .8) & (pos >= .8) & (lag(pos, 10) <= .6) & (rmean(v, 10) >= 1.3 * lag(rmean(v, 50), 10)) & (c < RH))
    RH4, RL4, sd4, ac4, fl4 = box(40)
    m3 = m / lag(m, 3) - 1; Z["holds_in_drop"] = first((m3 <= -.03) & (c / lag(c, 3) - 1 >= -.002) & (v < lag(v, 2)) & (lag(v, 1) < lag(v, 2)))
    mlow = (m <= lag(rmin(m, 40), 1)); Z["higher_low_than_market"] = first(mlow & (rmin(l, 20) > lag(rmin(l, 20), 20) * 1.01) & (c > ma200)); Z["lower_low_than_market"] = first(mlow & (c <= lag(rmin(l, 252), 1)))
    mhigh = (m >= lag(rmax(m, 126), 1)); Z["at_lows_in_bull"] = first(mhigh & (c <= 1.03 * lo252)); Z["leads_in_bull"] = first(mhigh & (c >= hi252))
    br = (sd4 & (ac4 | fl4)) & (c > RH4 * 1.001) & (lag(c, 1) <= RH4 * 1.01); i = first(br)
    ok = i[i + 3 < n]; hold = np.array([c[j + 1:j + 4].min() > RH4[j] for j in ok], bool) if len(ok) else np.zeros(0, bool)
    Z["break_5x"] = first(br & (rv >= 5)); Z["break_3to5x"] = first(br & (rv >= 3) & (rv < 5)); Z["break_by_3pct"] = first(br & (c >= RH4 * 1.03)); Z["break_by_hair"] = first(br & (c < RH4 * 1.01))
    Z["three_steps"] = ok[hold & (c[ok] >= RH4[ok] * 1.03) & (rv[ok] >= 1.5)] + 3; Z["held_3days"] = ok[hold] + 3
    b2 = np.array([c[j + 1:j + 3].min() < RH4[j] * .995 for j in ok], bool) if len(ok) else np.zeros(0, bool); Z["back_in_2days"] = ok[b2] + 2
    hh = lag(rmax(h, 60), 20); Z["old_high_refused"] = first((rmax(h, 5) >= hh * .98) & (rmax(h, 5) <= hh * 1.01) & (rmin(l, 20) <= hh * .92) & (c <= rmax(h, 5) * .95) & (hh >= lag(rmax(h, 190), 20) * .999))
    a = (lag(c, 3) < lag(rmin(l, 20), 4)); d3 = (lag(c, 1) > lag(h, 2)) & (lag(rv, 1) >= 1.3) & (lag(clv, 1) >= .7); Z["four_candles"] = first(a & (lag(l, 2) < lag(l, 3)) & d3 & (c > lag(c, 1)) & (l > lag((h + l) / 2, 1)))
    a = (lag(c, 3) > lag(rmax(h, 20), 4)); d3 = (lag(c, 1) < lag(l, 2)) & (lag(rv, 1) >= 1.3) & (lag(clv, 1) <= .3); Z["four_candles_top"] = first(a & (lag(h, 2) > lag(h, 3)) & d3 & (c < lag(c, 1)) & (h < lag((h + l) / 2, 1)))
    g15, g3 = c / lag(c, 15) - 1, rmax(c / lag(c, 3) - 1, 13); lim = 4.5 * vol; Z["rise_steady"] = first((g15 >= lim) & (g3 <= .45 * g15)); Z["rise_in_3days"] = first((g15 >= lim) & (g3 >= .9 * g15))
    Z["wild_day_at_high"] = first((h >= hi252) & (o / lag(c, 1) - 1 >= 1.2 * vol) & (c / lag(c, 1) - 1 <= -.8 * vol))
    Z["buying_climax"] = first((h >= hi252) & (v >= lag(rmax(v, 252), 1)) & (tr >= lag(rmax(tr, 60), 1)) & (clv <= .5) & (c / lo252 >= 1.5)); Z["record_volume_close_high"] = first((h >= hi252) & (v >= lag(rmax(v, 252), 1)) & (clv >= .8) & (c / lo252 >= 1.5))
    brk = (l < RL4 * .97) & (rv >= 1.3) & sd4; er = []; sc = []
    for j in first(brk):
        for k in range(j + 1, min(j + 30, n)):
            if c[k] > RH4[j]: (er if rv[k] >= 1.5 else sc).append(k); break
    Z["shakeout_then_up"] = er + sc
    uh = ac4 & (rmin(l, 20) >= RL4 + .5 * (RH4 - RL4)) & (c < RH4); Z["upper_half_held"] = first(uh)
    th1, th2, th3 = rmax(h, 20), lag(rmax(h, 20), 20), lag(rmax(h, 20), 40); s1, s2 = th1 / th2 - 1, th2 / th3 - 1; Z["shorter_pushes"] = first((s1 > 0) & (s2 > .03) & (s1 < .35 * s2) & (c >= .97 * th1) & (c / lo252 >= 1.4) & (rmean(v, 20) >= lag(rmean(v, 20), 20)))
    w1 = lag(rmax(h, 20), 15); Z["no_new_high_after_rest"] = first((w1 >= lag(hi252, 15) * .999) & (rmax(h, 14) < w1 * .995) & (rmin(l, 14) <= w1 * .95) & (rmax(h, 5) <= w1 * .97) & (c < ma50) & (c > ma200))
    Z["half_given_back"] = first((lag(rmax(c, 5), 10) >= lag(hi252, 10) * .99) & (c <= .5 * (lag(rmax(c, 5), 10) + lag(rmin(l, 60), 15))) & (rmean(v, 10) < V50) & (c > ma200) & up)
    for x in ("50", "100", "200", "300"):
        e = [int(k) - g for k in (rounds().get(x) or {}).get(t, [])]; Z["round_" + x] = [k for k in e if 0 <= k < n]
    for k in list(Z):
        a = np.asarray(Z[k], int); Z[k + "|up"] = a[mup[a]] if len(a) else a
    return Z
def _run(a):
    out = []
    for t, g, P, se in T.load(a):
        B = T.base(P)
        if len(B["c"]) < 300: continue
        out.append((t, rules(B, g, t)))
    return a, out
def go():
    import multiprocessing as mp
    F = T.frame()
    with mp.Pool(4) as p: res = p.map(_run, F["K"], chunksize=1)
    st = np.concatenate([[0], np.cumsum(np.bincount(F["N"], minlength=len(F["names"])))]); j, Z = 0, {}
    for _, rows in res:
        for t, S_ in rows:
            while F["names"][j][0] != t: j += 1
            ix = F["IX"][st[j]:st[j + 1]]
            for k, v in S_.items():
                v = np.asarray(v, int); q = np.searchsorted(ix, v); ok = q < len(ix); ok[ok] = ix[q[ok]] == v[ok]; Z.setdefault(k, []).append(st[j] + q[ok])
            j += 1
    Z = {k: np.unique(np.concatenate(v)) for k, v in Z.items()}
    return json.dumps({k: T.judge(F, v) for k, v in Z.items() if len(v) > 100})
