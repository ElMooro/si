"""lab: do the signs work better when the market and the group agree (the videos: general conditions first, then the group, then a sister stock)?"""
import json
import numpy as np, lab_tape as T, lab_rules as R, lab_stage as S
from lab_tape import rmean, rmax, lag
KEEP = ["new_high_first", "climax_run", "pivot40", "pivot_loud40", "pivot100", "base_break40", "sos40", "spring40", "spring100", "now_acc_bar", "works_at_once40", "pull_quiet", "worst_day_loud", "lost_50", "upthrust40", "sow40", "lower_high_low", "dry_tight_high40", "high_more_volume", "ath_first", "churn_high40", "lost_200"]
def some(B):
    Z = R.rules(B); Z = {k: Z[k] for k in KEEP}; c = B["c"]
    Z["_h63"] = np.nonzero(c >= rmax(B["h"], 63) * .98)[0]; Z["_l63"] = np.nonzero(c <= -rmax(-B["l"], 63) * 1.02)[0]
    return Z
def go():
    F = T.frame(); tk = json.loads(T.raw("sharadar-bank/tickers.json.gz")); C = {n: i for i, n in enumerate(tk["columns"])}; print([c for c in C])
    ind = {r[C["ticker"]]: r[C["industry"]] for r in tk["rows"] if r[C["table"]] == "SEP"}; names = [n[0] for n in F["names"]]; lab = sorted({ind.get(n) or "-" for n in names}); ii = np.array([lab.index(ind.get(n) or "-") for n in names])
    Z = T.fire(F, some); nd = F["nd"]; K = len(lab); key = F["D"].astype(np.int64) * K + ii[F["N"]]; tot = np.bincount(key, minlength=nd * K); h = np.zeros(len(key)); h[Z["_h63"]] = 1; l = np.zeros(len(key)); l[Z["_l63"]] = 1
    sh = np.bincount(key, h, nd * K); sl = np.bincount(key, l, nd * K); n1 = np.maximum(tot[key] - 1, 1); hs = (sh[key] - h) / n1; ls = (sl[key] - l) / n1; few = tot[key] < 6       # the group without the stock itself
    sp = S.spy(); a = np.full(nd, np.nan); a[sp["g"]:sp["g"] + len(sp["a"])] = sp["a"]; up = (a > rmean(a, 200))[F["D"]]
    day = np.bincount(F["D"], h, nd) / np.maximum(np.bincount(F["D"], minlength=nd), 1); rel = hs - day[F["D"]]
    out = {}
    for k in KEEP:
        r = Z[k]
        for nm, m in (("mkt_up", up[r]), ("mkt_down", ~up[r]), ("group_strong", (rel[r] >= .15) & ~few[r]), ("group_weak", (rel[r] <= -.02) & ~few[r]), ("group_breaking", (ls[r] >= .25) & ~few[r]), ("up_strong", up[r] & (rel[r] >= .15) & ~few[r])):
            if m.sum() > 200: out[k + "|" + nm] = T.judge(F, r[m])
    for nm, m in (("any|group_strong", (rel >= .15) & ~few), ("any|group_weak", (ls >= .25) & ~few)):
        q = np.nonzero(m & (F["D"] % 21 == 0))[0]; out[nm] = T.judge(F, q)
    return json.dumps(out)
