"""Portfolio builder: monthly series, point-in-time views, the walk-forward backtest since 1996 and today's portfolios.

Pure functions only (no network, no AWS); lambda_function.py feeds them and writes the documents."""
from __future__ import annotations

import math

import pb_math as M
import pb_universe as U


# ---------------------------------------------------------------- months and series


def ym(d):
    return d[:7]


def months_between(a, b):
    """'YYYY-MM' list from a to b inclusive."""
    y, m = int(a[:4]), int(a[5:7])
    out = []
    while True:
        k = "%04d-%02d" % (y, m)
        out.append(k)
        if k >= b:
            return out
        m += 1
        if m > 12:
            y, m = y + 1, 1


def prev_month(k):
    y, m = int(k[:4]), int(k[5:7]) - 1
    if m == 0:
        y, m = y - 1, 12
    return "%04d-%02d" % (y, m)


def month_ends(points):
    """{YYYY-MM: last value of the month} from (date, value) points sorted by date."""
    out = {}
    for d, v in points:
        if v is None:
            continue
        out[ym(d)] = v
    return out


def month_means(points):
    acc = {}
    for d, v in points:
        if v is None:
            continue
        acc.setdefault(ym(d), []).append(v)
    return {k: sum(v) / len(v) for k, v in acc.items()}


def returns_from_levels(lv):
    """{month: simple return} from month-end levels (a month needs the month before)."""
    out = {}
    for k in sorted(lv):
        p = prev_month(k)
        if p in lv and lv[p] > 0 and lv[k] > 0:
            out[k] = lv[k] / lv[p] - 1
    return out


def par_bond_return(y0, y1, years):
    """one month total return of a par bond bought at yield y0 (decimal; coupon y0, paid twice a year) and sold a
    month later at yield y1, its maturity one month shorter. The full (dirty) sale price carries the interest
    earned during the month."""
    c = y0 / 2
    n = years * 2 - 1.0 / 6            # half-years left after one month
    i = max(y1 / 2, -0.99)
    flows = int(math.ceil(n - 1e-9))   # coupon dates still ahead
    f = n - (flows - 1)                # half-years to the first of them (0 < f <= 1)
    price = sum(c / (1 + i) ** (f + k) for k in range(flows)) + 1 / (1 + i) ** (f + flows - 1)
    return price - 1


def treasury_returns(yields, years, fee):
    """{month: return} of a constant-maturity Treasury fund built from month-end yields in percent."""
    out = {}
    for k in sorted(yields):
        p = prev_month(k)
        if p in yields:
            out[k] = par_bond_return(yields[p] / 100, yields[k] / 100, years) - fee / 12
    return out


def bill_returns(yields):
    """{month: return} of 3-month bills from monthly average discount yields (percent): one month of the yield
    set at the start of the month."""
    out = {}
    for k in sorted(yields):
        p = prev_month(k)
        if p in yields:
            out[k] = yields[p] / 100 / 12
    return out


def splice(fund, built, fee=0.0):
    """fund returns, with built returns (less a yearly fee) before the fund's first month.
    Returns (returns, first month of the real fund or None)."""
    first = min(fund) if fund else None
    out = {}
    for k, v in built.items():
        if first is None or k < first:
            out[k] = v - fee / 12
    out.update(fund)
    return out, first


# ---------------------------------------------------------------- statistics on months


def window(rets, syms, end_idx, months, n):
    """T x n table of returns for the last n months up to end_idx (inclusive) where every symbol has a value."""
    rows = []
    for k in months[max(0, end_idx - n + 1):end_idx + 1]:
        r = [rets[s].get(k) for s in syms]
        if all(v is not None for v in r):
            rows.append(r)
    return rows


def beta(xs, ys):
    mx, my = M.mean(xs), M.mean(ys)
    vx = sum((x - mx) ** 2 for x in xs)
    if vx <= 0:
        return 0.0
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / vx


def history_len(r, months, end_idx):
    """how many months in a row up to end_idx have a return."""
    n = 0
    i = end_idx
    while i >= 0 and months[i] in r:
        n += 1
        i -= 1
    return n


# ---------------------------------------------------------------- views (point in time)


def signals(rets, cash, months, t, sym):
    """(momentum score, trend flag, monthly vol) for a fund at month index t, or None.

    momentum = 12-1 month excess return over its own yearly volatility (clipped to +/-3);
    trend = +1 when the fund's total return index sits above its 10-month average, else -1."""
    r = rets[sym]
    if history_len(r, months, t) < 13:
        return None
    last = [r[months[j]] for j in range(t - 59 if t >= 59 else 0, t + 1) if months[j] in r]
    sd = math.sqrt(sum((x - M.mean(last)) ** 2 for x in last) / (len(last) - 1)) if len(last) > 2 else 0
    if sd <= 0:
        return None
    g = 1.0
    for j in range(t - 11, t):            # months t-11 .. t-1 (skip the latest month)
        g *= 1 + r[months[j]] - cash.get(months[j], 0.0)
    mom = max(-3.0, min(3.0, (g - 1) / (sd * math.sqrt(12))))
    lv, x = [], 1.0
    for j in range(t - 9, t + 1):
        x *= 1 + r[months[j]]
        lv.append(x)
    trend = 1.0 if lv[-1] > M.mean(lv) else -1.0
    return mom, trend, sd


class ViewModel:
    """pooled regression of next-month vol-scaled excess returns on momentum and trend, refit as time goes on.

    Only months already over are used to fit; the fitted rule then predicts the month ahead. Running sums keep each
    refit cheap."""

    def __init__(self):
        self.xtx = [[0.0] * 3 for _ in range(3)]
        self.xty = [0.0] * 3
        self.yy = 0.0
        self.n = 0
        self.fit = None
        self.record = []             # (month, symbol, predicted monthly excess, realised monthly excess)

    def add(self, sig, nxt_excess):
        mom, trend, sd = sig
        x = (1.0, mom, trend)
        y = nxt_excess / sd
        for a in range(3):
            self.xty[a] += x[a] * y
            for b in range(3):
                self.xtx[a][b] += x[a] * x[b]
        self.yy += y * y
        self.n += 1

    def refit(self):
        n = self.n
        if n < 120:
            self.fit = None
            return
        inv = M.inv(self.xtx)
        if inv is None:
            self.fit = None
            return
        b = M.matvec(inv, self.xty)
        s2 = max((self.yy - M.dot(b, self.xty)) / (n - 3), 1e-12)
        se = [math.sqrt(max(s2 * inv[k][k], 0)) for k in range(3)]
        t = [b[k] / se[k] if se[k] > 0 else 0.0 for k in range(3)]
        self.fit = {"b": b, "t": t, "n": n, "s2": s2}

    def predict(self, sig):
        if not self.fit:
            return None
        mom, trend, sd = sig
        return M.dot(self.fit["b"], (1.0, mom, trend)) * sd    # monthly excess return

    def confidence(self):
        """1.0 when the momentum or trend slope has a t-stat of 2, scaled down to 0.25 when weaker."""
        if not self.fit:
            return 0.0
        tmax = max(abs(self.fit["t"][1]), abs(self.fit["t"][2]))
        return max(0.25, min(1.5, tmax / 2.0))

    def scorecard(self):
        """out-of-sample record of the views: share of months the sign was right, rank correlation per month."""
        rec = self.record
        if not rec:
            return None
        hit = sum(1 for _, _, p, r in rec if (p > 0) == (r > 0)) / len(rec)
        by = {}
        for m, s, p, r in rec:
            by.setdefault(m, []).append((p, r))
        ics = [spearman(v) for v in by.values() if len(v) >= 4]
        ics = [x for x in ics if x is not None]
        top = bot = 0.0
        nb = 0
        for v in by.values():
            if len(v) >= 4:
                v = sorted(v)
                half = len(v) // 2
                bot += M.mean([r for _, r in v[:half]])
                top += M.mean([r for _, r in v[-half:]])
                nb += 1
        return {"views": len(rec), "months": len(by), "hit_rate": hit,
                "ic": M.mean(ics) if ics else None,
                "ic_t": (M.mean(ics) / (math.sqrt(sum((x - M.mean(ics)) ** 2 for x in ics) / (len(ics) - 1))
                         / math.sqrt(len(ics)))) if len(ics) > 2 else None,
                "top_minus_bottom_yearly": ((top - bot) / nb * 12) if nb else None}


class ScoreViewModel:
    """the combined score (data/combined-score/history.json) turned into a fund's expected excess return: a pooled regression
    of next-month vol-scaled excess returns on (score - 50) / 50, fitted on months already over only (same running sums as
    ViewModel). Its confidence follows the slope's t-statistic the same way."""

    def __init__(self):
        self.xtx = [[0.0, 0.0], [0.0, 0.0]]
        self.xty = [0.0, 0.0]
        self.yy = 0.0
        self.n = 0
        self.fit = None

    def add(self, x, sd, nxt_excess):
        y = nxt_excess / sd
        v = (1.0, x)
        for a in range(2):
            self.xty[a] += v[a] * y
            for b in range(2):
                self.xtx[a][b] += v[a] * v[b]
        self.yy += y * y
        self.n += 1

    def refit(self):
        n = self.n
        if n < 120:
            self.fit = None
            return
        inv = M.inv(self.xtx)
        if inv is None:
            self.fit = None
            return
        b = M.matvec(inv, self.xty)
        s2 = max((self.yy - M.dot(b, self.xty)) / (n - 2), 1e-12)
        se = [math.sqrt(max(s2 * inv[k][k], 0)) for k in range(2)]
        self.fit = {"b": b, "t": [b[k] / se[k] if se[k] > 0 else 0.0 for k in range(2)], "n": n}

    def predict(self, x, sd):
        if not self.fit:
            return None
        return (self.fit["b"][0] + self.fit["b"][1] * x) * sd

    def confidence(self):
        if not self.fit or self.fit["b"][1] <= 0:
            return 0.0
        return max(0.25, min(1.5, abs(self.fit["t"][1]) / 2.0))


def score_x(scores, sym, month):
    v = (scores or {}).get(sym, {}).get(month)
    return (v - 50.0) / 50.0 if isinstance(v, (int, float)) else None


def spearman(pairs):
    n = len(pairs)

    def ranks(xs):
        order = sorted(range(n), key=lambda i: xs[i])
        r = [0.0] * n
        for k, i in enumerate(order):
            r[i] = k
        return r
    a = ranks([p for p, _ in pairs])
    b = ranks([r for _, r in pairs])
    ma, mb = M.mean(a), M.mean(b)
    va = sum((x - ma) ** 2 for x in a)
    vb = sum((x - mb) ** 2 for x in b)
    if va <= 0 or vb <= 0:
        return None
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / math.sqrt(va * vb)


# ---------------------------------------------------------------- one rebalance


def eligible(rets, months, t, syms):
    return [s for s in syms if s in rets and history_len(rets[s], months, t) >= U.MIN_MONTHS]


def constraint_rows(syms, betas, caps, beta_cap=U.BETA_CAP, groups=U.GROUPS, cash_max=None):
    """rows for the solver over the risky funds; cash is what is left (sum of risky weights <= 1)."""
    n = len(syms)
    cash_hi = cash_max if cash_max is not None else next(g["hi"] for g in groups if g["id"] == "cash")
    a, lo, hi = [[1.0] * n], [1.0 - cash_hi], [1.0]
    for i in range(n):
        r = [0.0] * n
        r[i] = 1.0
        a.append(r)
        lo.append(0.0)
        hi.append(caps[i])
    for g in groups:
        if g["id"] == "cash":
            continue
        ix = [i for i, s in enumerate(syms) if U.BY[s]["c"] in g["c"]]
        if not ix:
            continue
        r = [0.0] * n
        for i in ix:
            r[i] = 1.0
        a.append(r)
        lo.append(g["lo"])
        hi.append(g["hi"])
    if beta_cap is not None:
        a.append(list(betas))
        lo.append(-10.0)
        hi.append(beta_cap)
    return a, lo, hi


def equilibrium_weights(syms):
    w = [U.BY[s]["eq"] for s in syms]
    t = sum(w)
    if t <= 0:
        return [1.0 / len(syms)] * len(syms)
    return [v / t for v in w]


def rebalance(rets, cash, months, t, vm, beta_cap=U.BETA_CAP, caps_over=None, prev=None, kappa=None, svm=None,
              scores=None):
    """every method's weights for the month after index t, using data up to t only.

    Returns {"syms": risky funds used, "w": {method: [weights]}, "cash": {method: cash weight}, "info": {...}}."""
    risky = [s for s in eligible(rets, months, t, U.SYMS) if s != "CASH"]
    if not risky or "SPY" not in risky:
        return None
    rows = window(rets, risky, t, months, U.WINDOW)
    if len(rows) < U.MIN_MONTHS:
        return None
    # excess returns over bills for the covariance
    ks = [k for k in months[max(0, t - U.WINDOW + 1):t + 1] if all(k in rets[s] for s in risky)]
    ex = [[rets[s][k] - cash.get(k, 0.0) for s in risky] for k in ks]
    s_m, shrink = M.cov_shrunk(ex)
    s_y = [[v * 12 for v in r] for r in s_m]           # yearly
    spy = [rets["SPY"][k] for k in ks]
    betas = [beta(spy, [rets[s][k] for k in ks]) for s in risky]
    caps = [(caps_over or {}).get(s, U.BY[s]["cap"]) for s in risky]
    n = len(risky)

    w_eq_all = equilibrium_weights(risky + ["CASH"])
    w_eq = w_eq_all[:-1]
    pi = M.implied_returns(s_y, w_eq, U.DELTA)           # yearly excess
    views, vinfo = [], []
    conf = vm.confidence()
    for i, s in enumerate(risky):
        sig = signals(rets, cash, months, t, s)
        q = vm.predict(sig) if sig else None
        if q is None or conf <= 0:
            continue
        q_y = q * 12
        omega = U.TAU * s_y[i][i] / conf
        views.append((i, q_y, omega))
        vinfo.append({"s": s, "q": q_y, "mom": sig[0], "trend": sig[1], "omega": omega})
    mu, _ = M.bl_posterior(s_y, pi, views, U.TAU)
    cons = constraint_rows(risky, betas, caps, beta_cap)
    out = {"syms": risky, "w": {}, "info": {"shrink": shrink, "pi": pi, "mu": mu, "views": vinfo, "conf": conf,
                                            "betas": betas, "sigma": s_y, "caps": caps}}
    kappa = U.KAPPA if kappa is None else kappa
    prev = prev or {}

    def held(mid):
        p = prev.get(mid)
        return [p.get(s, 0.0) for s in risky] if p else None
    for lv in U.LEVELS:
        mid = "bl_" + lv["id"]
        w, lam = M.target_vol(mu, s_y, cons, caps, lv["vol"], prev=held(mid), kappa=kappa if held(mid) else 0.0)
        out["w"][mid] = w or [0.0] * n
        out["info"]["lam_" + lv["id"]] = lam
    # Black-Litterman balanced with views from the combined score (JustHodl's blend of its tested tools)
    sviews, sinfo = [], []
    sconf = svm.confidence() if svm else 0.0
    if svm and scores and sconf > 0:
        for i, s in enumerate(risky):
            x = score_x(scores, s, months[t])
            sig = signals(rets, cash, months, t, s) if x is not None else None
            q = svm.predict(x, sig[2]) if sig else None
            if q is None:
                continue
            omega = U.TAU * s_y[i][i] / sconf
            sviews.append((i, q * 12, omega))
            sinfo.append({"s": s, "q": q * 12, "score": scores[s][months[t]], "omega": omega})
    if sviews:
        mu_s, _ = M.bl_posterior(s_y, pi, sviews, U.TAU)
        w, _ = M.target_vol(mu_s, s_y, cons, caps, U.LEVELS[1]["vol"], prev=held("bl_score"),
                            kappa=kappa if held("bl_score") else 0.0)
        out["w"]["bl_score"] = w or [0.0] * n
        out["info"]["mu_score"] = mu_s
    out["info"]["score_views"] = sinfo
    out["info"]["score_conf"] = sconf
    mu_eq = pi
    w, _ = M.target_vol(mu_eq, s_y, cons, caps, U.LEVELS[1]["vol"], prev=held("equilibrium"),
                        kappa=kappa if held("equilibrium") else 0.0)
    out["w"]["equilibrium"] = w or w_eq
    if scores is not None and "bl_score" not in out["w"]:
        out["w"]["bl_score"] = list(out["w"]["equilibrium"])     # no score views fitted yet: market weights
    # risk-based methods stay fully invested in the funds (no cash), coins held to their cap
    rcaps = [min(c, U.BY[s]["cap"]) for s, c in zip(risky, caps)]
    out["w"]["hrp"] = M.hrp(s_y, rcaps)
    out["w"]["invvol"] = M.inverse_vol(s_y, rcaps)
    out["w"]["erc"] = M.erc(s_y, rcaps)
    out["w"]["equal"] = M.cap_and_spread([1.0 / n] * n, rcaps)
    return out


# ---------------------------------------------------------------- simulation


def cost_of(sym):
    return U.COST_COIN if U.BY.get(sym, {}).get("c") == "crypto" else (0.0 if sym == "CASH" else U.COST_FUND)


def full(weights, syms):
    """{sym: weight} over every symbol with cash as the rest."""
    d = {s: w for s, w in zip(syms, weights) if w > 1e-9}
    d["CASH"] = max(0.0, 1.0 - sum(d.values()))
    return d


def drift(hold, rets_k):
    """holdings after a month of returns; returns (new weights, portfolio return)."""
    rp = sum(w * rets_k.get(s, 0.0) for s, w in hold.items())
    if rp <= -1:
        return {s: 0.0 for s in hold}, rp
    return {s: w * (1 + rets_k.get(s, 0.0)) / (1 + rp) for s, w in hold.items()}, rp


def trade_cost(cur, tgt):
    syms = set(cur) | set(tgt)
    turn = sum(abs(tgt.get(s, 0.0) - cur.get(s, 0.0)) for s in syms if s != "CASH")
    cost = sum(abs(tgt.get(s, 0.0) - cur.get(s, 0.0)) * cost_of(s) for s in syms)
    return turn / 2, cost


def band_hit(cur, tgt, abs_b, rel_b):
    for s in set(cur) | set(tgt):
        if s == "CASH":
            continue
        a, b = cur.get(s, 0.0), tgt.get(s, 0.0)
        if abs(a - b) > abs_b or (b > 0.02 and abs(a - b) > rel_b * b):
            return True
    return False


def should_trade(rule, month, cur, tgt, first):
    if first:
        return True
    if rule == "monthly":
        return True
    if rule == "quarterly":
        return month[5:7] in ("03", "06", "09", "12")
    if rule == "yearly":
        return month[5:7] == "12"
    if rule == "band5":
        return band_hit(cur, tgt, 0.05, 0.25)
    if rule == "band10":
        return band_hit(cur, tgt, 0.10, 0.35)
    return True


def simulate(targets, rets, cash, months, rule="monthly"):
    """run target weights {decision month: {sym: weight}} forward. The weights decided at the end of month k earn
    month k+1. Returns rows (month, return after costs, turnover, cost, contributions {sym: points}, weights held)."""
    hold, out, first = None, [], True
    keys = sorted(targets)
    for k in keys:
        i = months.index(k)
        if i + 1 >= len(months):
            break
        nxt = months[i + 1]
        tgt = targets[k]
        turn = cost = 0.0
        if hold is None or should_trade(rule, k, hold, tgt, first):
            turn, cost = trade_cost(hold or {"CASH": 1.0}, tgt)
            hold = dict(tgt)
            first = False
        rk = {s: rets[s].get(nxt, 0.0) for s in hold if s not in ("CASH", "SH")}
        rk["CASH"] = cash.get(nxt, 0.0)
        if "SH" in hold:
            rk["SH"] = -rets["SPY"].get(nxt, 0.0) + cash.get(nxt, 0.0) * 0 - U.HEDGE_FEE
        contrib = {s: w * rk.get(s, 0.0) for s, w in hold.items()}
        held = dict(hold)
        hold, rp = drift(hold, rk)
        out.append({"m": nxt, "r": rp - cost, "turn": turn, "cost": cost, "c": contrib, "w": held})
    return out


def hedge(tgt, betas_by, spy_trend_down, target_beta=0.3):
    """add a 1x inverse S&P 500 fund (SH) so portfolio beta falls to target_beta while the S&P 500 sits below its
    10-month average. Bought with part of the money: weights scale by (1 - h)."""
    if not spy_trend_down:
        return dict(tgt), 0.0
    b = sum(w * betas_by.get(s, 0.0) for s, w in tgt.items())
    if b <= target_beta:
        return dict(tgt), 0.0
    h = (b - target_beta) / (b + 1)
    out = {s: w * (1 - h) for s, w in tgt.items()}
    out["SH"] = h
    return out, h


def spy_below_trend(rets, months, t):
    r = rets["SPY"]
    lv, x = [], 1.0
    for j in range(t - 9, t + 1):
        if months[j] not in r:
            return False
        x *= 1 + r[months[j]]
        lv.append(x)
    return lv[-1] < M.mean(lv)


# ---------------------------------------------------------------- reports


def curve(rows, start=10000.0):
    g, out = start, []
    for x in rows:
        g *= 1 + x["r"]
        out.append(round(g, 2))
    return out


def drawdowns(rows, top=5):
    """the worst falls: start (peak month), bottom, recovery month (None if still under), depth."""
    g, peak, peak_m, cur, out = 1.0, 1.0, None, None, []
    for x in rows:
        g *= 1 + x["r"]
        if g >= peak:
            if cur:
                cur["rec"] = x["m"]
                out.append(cur)
                cur = None
            peak, peak_m = g, x["m"]
        else:
            dd = g / peak - 1
            if cur is None:
                cur = {"peak": peak_m, "bottom": x["m"], "depth": dd, "rec": None}
            elif dd < cur["depth"]:
                cur["depth"], cur["bottom"] = dd, x["m"]
    if cur:
        out.append(cur)
    out.sort(key=lambda d: d["depth"])
    return out[:top]


def years(rows):
    """{year: return} for whole calendar years plus the year so far."""
    acc = {}
    for x in rows:
        acc.setdefault(x["m"][:4], []).append(x["r"])
    out = {}
    for y, rs in acc.items():
        g = 1.0
        for r in rs:
            g *= 1 + r
        out[y] = g - 1
    return out


def attribution(rows, group):
    """{year: {group: points}} from monthly contributions, plus 'costs' and 'compounding' so groups add up to the
    year's return."""
    acc = {}
    for x in rows:
        y = x["m"][:4]
        d = acc.setdefault(y, {"_r": [], "costs": 0.0})
        d["_r"].append(x["r"])
        d["costs"] -= x["cost"]
        for s, c in x["c"].items():
            g = group(s)
            d[g] = d.get(g, 0.0) + c
    out = {}
    for y, d in acc.items():
        g = 1.0
        for r in d.pop("_r"):
            g *= 1 + r
        arith = sum(v for v in d.values())
        d["compounding"] = (g - 1) - arith
        out[y] = d
    return out


def group_of(sym):
    if sym == "SH":
        return "hedge"
    return U.BY.get(sym, {}).get("c", "stocks")


def summarize(rows, cash, half_split="2010-12"):
    rf = [cash.get(x["m"], 0.0) for x in rows]
    st = M.stats([x["r"] for x in rows], rf)
    a = [x for x in rows if x["m"] <= half_split]
    b = [x for x in rows if x["m"] > half_split]
    st["first_half"] = M.stats([x["r"] for x in a], [cash.get(x["m"], 0.0) for x in a]) if len(a) > 12 else None
    st["second_half"] = M.stats([x["r"] for x in b], [cash.get(x["m"], 0.0) for x in b]) if len(b) > 12 else None
    st["turnover"] = sum(x["turn"] for x in rows) / max(1, len(rows) / 12)
    st["costs"] = sum(x["cost"] for x in rows) / max(1, len(rows) / 12)
    yr = years(rows)
    st["worst_year"] = min(yr.values()) if yr else None
    st["best_year"] = max(yr.values()) if yr else None
    return st


def factor_betas(rets, fac, months, t, syms):
    """{sym: {factor: beta}} from separate regressions of month returns on each factor's month move, 60 months."""
    out = {}
    ks = months[max(0, t - U.WINDOW + 1):t + 1]
    for s in syms:
        d = {}
        for f in U.FACTORS:
            fx = fac.get(f["id"]) or {}
            pairs = [(fx[k], rets[s][k]) for k in ks if k in fx and k in rets[s]]
            if len(pairs) >= 24:
                d[f["id"]] = beta([p[0] for p in pairs], [p[1] for p in pairs])
        out[s] = d
    return out


# ---------------------------------------------------------------- the whole run


def r6(x):
    return None if x is None else round(x, 6)


def r4(x):
    return None if x is None else round(x, 4)


def clean_stats(st):
    if st is None:
        return None
    out = {}
    for k, v in st.items():
        if isinstance(v, dict):
            out[k] = clean_stats(v)
        elif isinstance(v, float):
            out[k] = round(v, 5)
        else:
            out[k] = v
    return out


def backtest(rets, cash, months, start_decision="1995-12", rebal_on="bl_balanced", kappa=None, scores=None):
    """walk forward month by month. Returns the per-method rows, target history and the view model.

    rets: {sym: {month: return}} for every fund (CASH excluded); cash: {month: bill return};
    months: sorted list covering all data."""
    vm = ViewModel()
    svm = ScoreViewModel() if scores else None
    targets = {m["id"]: {} for m in U.METHODS}
    info_last = None
    pending = []        # (decision month index, sym, predicted) to score once the next month is known
    for t in range(len(months)):
        k = months[t]
        # 1. score last month's predictions and add last month's signal -> this month's return to the fit
        for ti, s, p in pending:
            if ti == t - 1 and k in rets[s]:
                vm.record.append((k, s, p, rets[s][k] - cash.get(k, 0.0)))
        pending = [x for x in pending if x[0] >= t]
        if t >= 1:
            for s in U.SYMS:
                if s == "CASH" or s not in rets or k not in rets[s]:
                    continue
                sig = signals(rets, cash, months, t - 1, s)
                if sig:
                    vm.add(sig, rets[s][k] - cash.get(k, 0.0))
                    x = score_x(scores, s, months[t - 1]) if svm else None
                    if x is not None:
                        svm.add(x, sig[2], rets[s][k] - cash.get(k, 0.0))
        vm.refit()
        if svm:
            svm.refit()
        if k < start_decision:      # the last month is decided too: that is today's portfolio (simulate stops before it)
            continue
        prev = {mid: tg[max(tg)] for mid, tg in targets.items() if tg}
        rb = rebalance(rets, cash, months, t, vm, prev=prev, kappa=kappa, svm=svm, scores=scores)
        if rb is None:
            continue
        for v in rb["info"]["views"]:
            pending.append((t, v["s"], v["q"] / 12))
        syms = rb["syms"]
        for mid, w in rb["w"].items():
            targets[mid][k] = full(w, syms)
        targets["spx"][k] = {"SPY": 1.0, "CASH": 0.0}
        ief = "IEF" if "IEF" in syms else None
        targets["sixty40"][k] = {"SPY": 0.6, ief: 0.4, "CASH": 0.0} if ief else {"SPY": 0.6, "CASH": 0.4}
        betas_by = dict(zip(syms, rb["info"]["betas"]))
        hedged, h = hedge(targets["bl_growth"][k], betas_by, spy_below_trend(rets, months, t))
        targets["bl_hedged"][k] = hedged
        info_last = (t, rb)
    sims = {mid: simulate(tg, rets, cash, months, "monthly") for mid, tg in targets.items() if tg}
    rebal = {r["id"]: simulate(targets[rebal_on], rets, cash, months, r["id"]) for r in U.REBAL}
    return {"sims": sims, "rebal": rebal, "targets": targets, "vm": vm, "svm": svm, "last": info_last}


def built_check(real, built, months_n=60):
    """how close the built history is to the real fund where both exist (first months after listing)."""
    ks = sorted(k for k in real if k in built)[:months_n]
    if len(ks) < 12:
        return None
    a = [real[k] for k in ks]
    b = [built[k] for k in ks]
    ma, mb = M.mean(a), M.mean(b)
    sa = math.sqrt(sum((x - ma) ** 2 for x in a) / (len(a) - 1))
    sb = math.sqrt(sum((x - mb) ** 2 for x in b) / (len(b) - 1))
    c = sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (len(a) - 1) / (sa * sb) if sa > 0 and sb > 0 else None
    te = math.sqrt(sum((x - y) ** 2 for x, y in zip(a, b)) / len(a)) * math.sqrt(12)
    return {"months": len(ks), "from": ks[0], "to": ks[-1], "corr": r4(c), "tracking_error": r4(te),
            "gap_yearly": r4((ma - mb) * 12)}


def portfolio_view(syms, w, info, fac_b):
    """today's numbers for one set of risky weights (cash is the rest)."""
    s = info["sigma"]
    mu = info["mu"]
    v = M.vol(w, s)
    er = M.dot(mu, w)
    rc = M.risk_contrib(w, s)
    b = M.dot(info["betas"], w)
    mix = {}
    for sym, x in zip(syms, w):
        c = U.BY[sym]["c"]
        mix[c] = mix.get(c, 0.0) + x
    mix["cash"] = mix.get("cash", 0.0) + max(0.0, 1 - sum(w))
    fx = {}
    for f in U.FACTORS:
        fx[f["id"]] = r4(sum(x * (fac_b.get(sym) or {}).get(f["id"], 0.0) for sym, x in zip(syms, w)))
    return {"w": {sym: r4(x) for sym, x in zip(syms, w) if x > 5e-5}, "cash": r4(max(0.0, 1 - sum(w))),
            "excess_return": r4(er), "vol": r4(v), "sharpe": r4(er / v) if v > 0 else None,
            "risk": {sym: r4(x) for sym, x in zip(syms, rc) if w[syms.index(sym)] > 5e-5},
            "beta": r4(b), "mix": {k: r4(x) for k, x in mix.items()}, "factors": fx}


def hedge_now(beta_now, value=100000.0, targets=(0.5, 0.3, 0.0)):
    """dollars of a 1x inverse S&P 500 fund to buy, per $100,000, to bring beta to each target."""
    out = []
    for tb in targets:
        h = max(0.0, (beta_now - tb) / (beta_now + 1)) if beta_now > tb else 0.0
        out.append({"target_beta": tb, "share": r4(h), "dollars": round(h * value)})
    return out
