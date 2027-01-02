"""Pure logic of Beta vs leaders per market (justhodl-beta-leaders 2.x).

Khalid, 2026-12-22: "On the beta versus leaders make sure you are comparing the real betas to the leaders for ex in
crypto you will be comparing bitcoin and ethereum to altcoins".

Every group compares its own leaders with its own high-beta names. No network, no AWS, no clock: functions take daily
closes (and a size measure) and return plain data. Members are picked by rule at every month end, using only what was
known that day, and held through the next month:

  leaders  the group's largest names by size at that date (stocks: average dollar traded over the last 63 sessions,
           a stand-in for size and liquidity; crypto: market value), weighted by size with no name above 40%; or a fixed
           leader where the group has one (gold, silver, the Russell 2000, developed markets, investment-grade bonds).
  betas    from the group's most traded names at that date (leaders left out), the third with the highest one-year beta
           to the leaders' own index, equal weight. Beta = covariance of daily returns over the last year / variance of
           the leaders' returns.
  gap      betas' return over the window (21 sessions; 30 days for crypto) minus the leaders', in points, ranked against
           every reading of that group up to that day (no look-ahead).
  sideways the leaders' own move over the window is small: within half of a normal move for that group (a normal move =
           the leaders' daily volatility over the last three years, scaled to the window). The US market keeps the 3%
           rule it was tested with on Dec 18.
  signal   gap in its top 20% while the leaders are sideways, after a window with no qualifying day; strong = top 10%.

The rule is the same for every group (it was set on the US market's 1996-2010 years). Each group's record is split into
an early part and a later part; a group shows a tested edge only if signals beat an ordinary day at three months in both.
"""
from __future__ import annotations

from array import array
import bisect
import math

VERSION = "2.0.0"
NAN = float("nan")
CLIP = (-0.6, 1.5)
CAP_W = 0.40

BASE = {"window": 21, "pct": 80, "strong": 90, "k_side": 0.5, "side_fixed": None, "gap": 21, "min_history": 504,
        "beta_days": 252, "beta_min_obs": 200, "size_window": 63, "size_min_obs": 40, "n_leaders": 5,
        "pool_n": 40, "top_share": 1 / 3, "min_betas": 4, "vol_days": 756, "vol_min": 252,
        "horizons": [5, 21, 63, 126], "h3m": 63, "train_end": "2010-12-31", "train_start": "1996-01-01"}
CRYPTO = dict(BASE, window=30, gap=30, beta_days=365, beta_min_obs=300, size_window=7, size_min_obs=5, pool_n=40,
              min_betas=5, vol_days=1095, vol_min=365, horizons=[7, 30, 90, 180], h3m=90, train_end="2019-12-31",
              train_start="2015-01-01", min_history=540)

# group id -> definition. kind: us (SPHB vs S&P 500, Dec 18 build), pool (leaders and betas picked from a pool),
# fixed (one leader series, betas picked from a pool), pair (one leader series vs one beta series), crypto
GROUPS = [
    {"id": "us", "name": "US market", "kind": "us", "leaders": "S&P 500",
     "betas": "High-beta S&P 500 stocks (SPHB from June 2012, a replica basket before)", "rule": dict(BASE, side_fixed=3.0)},
    {"id": "crypto", "name": "Crypto", "kind": "crypto", "leaders": "Bitcoin + Ether",
     "betas": "High-beta altcoins (no stablecoins, wrapped, staked or gold coins)", "rule": CRYPTO},
    {"id": "semis", "name": "Chips", "kind": "pool", "industries": ["Semiconductors", "Semiconductor Equipment & Materials"],
     "extra": True, "leaders": "Largest chip companies", "betas": "High-beta chip companies", "rule": BASE},
    {"id": "banks", "name": "Banks", "kind": "pool", "industries": ["Banks - Diversified", "Banks - Regional", "Banks"],
     "extra": True, "leaders": "Largest banks", "betas": "High-beta banks", "rule": BASE},
    {"id": "biotech", "name": "Biotech", "kind": "pool", "industries": ["Biotechnology"], "extra": True,
     "leaders": "Largest biotech companies", "betas": "High-beta biotech companies", "rule": BASE},
    {"id": "tech", "name": "Technology", "kind": "pool", "sectors": ["Technology"], "leaders": "Largest tech companies",
     "betas": "High-beta tech companies", "rule": BASE},
    {"id": "health", "name": "Health care", "kind": "pool", "sectors": ["Healthcare"], "leaders": "Largest health care companies",
     "betas": "High-beta health care companies", "rule": BASE},
    {"id": "financials", "name": "Financials", "kind": "pool", "sectors": ["Financial Services"],
     "leaders": "Largest financial companies", "betas": "High-beta financial companies", "rule": BASE},
    {"id": "discretionary", "name": "Consumer discretionary", "kind": "pool", "sectors": ["Consumer Cyclical"],
     "leaders": "Largest consumer discretionary companies", "betas": "High-beta consumer discretionary companies", "rule": BASE},
    {"id": "staples", "name": "Consumer staples", "kind": "pool", "sectors": ["Consumer Defensive"],
     "leaders": "Largest consumer staples companies", "betas": "High-beta consumer staples companies", "rule": BASE},
    {"id": "industrials", "name": "Industrials", "kind": "pool", "sectors": ["Industrials"], "leaders": "Largest industrial companies",
     "betas": "High-beta industrial companies", "rule": BASE},
    {"id": "energy", "name": "Energy", "kind": "pool", "sectors": ["Energy"], "extra": True, "leaders": "Largest energy companies",
     "betas": "High-beta energy companies", "rule": BASE},
    {"id": "materials", "name": "Materials", "kind": "pool", "sectors": ["Basic Materials"], "leaders": "Largest materials companies",
     "betas": "High-beta materials companies", "rule": BASE},
    {"id": "utilities", "name": "Utilities", "kind": "pool", "sectors": ["Utilities"], "leaders": "Largest utilities",
     "betas": "High-beta utilities", "rule": BASE},
    {"id": "realestate", "name": "Real estate", "kind": "pool", "sectors": ["Real Estate"], "leaders": "Largest real estate companies",
     "betas": "High-beta real estate companies", "rule": BASE},
    {"id": "comms", "name": "Communication services", "kind": "pool", "sectors": ["Communication Services"],
     "leaders": "Largest communication companies", "betas": "High-beta communication companies", "rule": BASE},
    {"id": "gold", "name": "Gold", "kind": "fixed", "leader_sym": "GCUSD", "industries": ["Gold"], "extra_only": True,
     "leaders": "Gold", "betas": "High-beta gold miners", "rule": BASE},
    {"id": "silver", "name": "Silver", "kind": "fixed", "leader_sym": "SIUSD", "industries": ["Silver"],
     "pool_industries": ["Silver", "Gold"], "extra_only": True,
     "leaders": "Silver", "betas": "Precious metal miners with the highest beta to silver", "rule": BASE},
    {"id": "small", "name": "Small caps", "kind": "fixed", "leader_sym": "^RUT", "small": True, "extra_only": True,
     "leaders": "Russell 2000", "betas": "High-beta small companies", "rule": dict(BASE, pool_n=100)},
    {"id": "world", "name": "World stocks", "kind": "pair", "leader_syms": ["EFA", "VTMGX"], "beta_syms": ["EEM", "VEIEX"],
     "leaders": "Developed markets outside the US (EFA)", "betas": "Emerging markets (EEM)", "rule": dict(BASE, train_end="2012-12-31")},
    {"id": "credit", "name": "Bonds and credit", "kind": "pair", "leader_syms": ["BAMLCC0A0CMTRIV"], "beta_syms": ["BAMLHYH0A3CMTRIV"],
     "leaders": "Investment-grade US corporate bonds (ICE BofA index, total return)",
     "betas": "CCC and lower junk bonds (ICE BofA index, total return)", "rule": BASE},
]
GROUP = {g["id"]: g for g in GROUPS}

# funds and futures with an obvious group (stocks are mapped from their own industry and sector)
FUND_MAP = {
    "SPY": "us", "VOO": "us", "IVV": "us", "^GSPC": "us", "^SPX": "us", "QQQ": "us", "^NDX": "us", "DIA": "us", "^DJI": "us",
    "RSP": "us", "SPHB": "us", "ES=F": "us", "NQ=F": "us", "^VIX": "us", "VTI": "us", "SPX": "us",
    "SMH": "semis", "SOXX": "semis", "^SOX": "semis", "SOXL": "semis", "SOXS": "semis", "XSD": "semis", "PSI": "semis",
    "KRE": "banks", "KBE": "banks", "^BKX": "banks", "KBWB": "banks", "IAT": "banks",
    "XBI": "biotech", "IBB": "biotech", "LABU": "biotech", "BBH": "biotech", "^NBI": "biotech",
    "XLK": "tech", "VGT": "tech", "IYW": "tech", "XLV": "health", "VHT": "health", "XLF": "financials", "VFH": "financials",
    "XLY": "discretionary", "VCR": "discretionary", "XLP": "staples", "VDC": "staples", "XLI": "industrials",
    "VIS": "industrials", "XLE": "energy", "VDE": "energy", "XOP": "energy", "OIH": "energy", "CL=F": "energy",
    "USO": "energy", "BZ=F": "energy", "XLB": "materials", "VAW": "materials", "XLU": "utilities", "VPU": "utilities",
    "XLRE": "realestate", "VNQ": "realestate", "IYR": "realestate", "XLC": "comms", "VOX": "comms",
    "GLD": "gold", "IAU": "gold", "GC=F": "gold", "GCUSD": "gold", "XAUUSD": "gold", "GDX": "gold", "GDXJ": "gold",
    "RING": "gold", "NUGT": "gold", "SGOL": "gold", "PHYS": "gold",
    "SLV": "silver", "SI=F": "silver", "SIUSD": "silver", "XAGUSD": "silver", "SIL": "silver", "SILJ": "silver",
    "PSLV": "silver", "PPLT": "silver", "PALL": "silver",
    "IWM": "small", "^RUT": "small", "IJR": "small", "VB": "small", "IWO": "small", "IWN": "small", "TNA": "small",
    "RTY=F": "small", "VTWO": "small",
    "EFA": "world", "EEM": "world", "VWO": "world", "VEA": "world", "IEFA": "world", "IEMG": "world", "ACWI": "world",
    "ACWX": "world", "VXUS": "world", "EWZ": "world", "EWJ": "world", "FXI": "world", "MCHI": "world", "KWEB": "world",
    "INDA": "world", "EWY": "world", "EWT": "world", "EWG": "world", "EWU": "world", "EWC": "world", "EWA": "world",
    "EWW": "world", "EWQ": "world", "EWI": "world", "EWP": "world", "EWL": "world", "EWS": "world", "EWH": "world",
    "EZA": "world", "TUR": "world", "EPOL": "world", "ARGT": "world", "VNM": "world", "EIDO": "world", "EPHE": "world",
    "THD": "world", "EWM": "world", "ECH": "world", "EPU": "world", "GXC": "world", "ASHR": "world", "EZU": "world",
    "VGK": "world", "FEZ": "world", "^N225": "world", "^FTSE": "world", "^GDAXI": "world", "^HSI": "world",
    "TLT": "credit", "IEF": "credit", "SHY": "credit", "HYG": "credit", "JNK": "credit", "LQD": "credit", "AGG": "credit",
    "BND": "credit", "VCIT": "credit", "VCSH": "credit", "USHY": "credit", "SJNK": "credit", "ANGL": "credit",
    "EMB": "credit", "TIP": "credit", "^TNX": "credit", "^TYX": "credit", "^FVX": "credit", "ZN=F": "credit", "ZB=F": "credit",
    "BIL": "credit", "SGOV": "credit", "GOVT": "credit", "BKLN": "credit", "SRLN": "credit",
}

STABLE_NAMES = {"usdt", "usdc", "dai", "busd", "tusd", "pax", "usdp", "gusd", "husd", "frax", "lusd", "usdd", "fdusd",
                "pyusd", "usdk", "susd", "eurc", "eurs", "eurt", "ust", "ustc", "usde", "usds", "crvusd", "gho", "alusd",
                "musd", "dola", "rsr_usd", "usdx", "xsgd", "cusd", "ceur", "usd0", "rlusd", "usdb", "usdj"}
WRAPPED_NAMES = {"wbtc", "weth", "steth", "wsteth", "reth", "cbeth", "renbtc", "hbtc", "tbtc", "sbtc", "btcb", "beth",
                 "frxeth", "sfrxeth", "meth", "ezeth", "weeth", "rseth", "oseth", "ankreth", "seth2", "wbeth", "lseth",
                 "wbnb", "wmatic", "wavax", "wftm", "wtrx", "stsol", "msol", "jitosol", "bnsol", "cbbtc", "lbtc", "solvbtc"}
GOLD_COINS = {"paxg", "xaut", "dgx", "pmgt", "kau", "kag", "xaum"}


# ------------------------------------------------------------------------------------------------ basics
def fin(x):
    return x is not None and x == x and math.isfinite(x)


def nan_array(n):
    return array("d", [NAN]) * n


def on_cal(rows, cal, col=1):
    """[(date, v1, v2...)] -> array of column `col` on the calendar (NaN where missing)."""
    m = {}
    for r in rows or []:
        try:
            v = float(r[col])
        except (TypeError, ValueError, IndexError):
            continue
        if math.isfinite(v):
            m[str(r[0])[:10]] = v
    out = nan_array(len(cal))
    for i, d in enumerate(cal):
        v = m.get(d)
        if v is not None:
            out[i] = v
    return out


def rets(px):
    """Daily returns; NaN where either close is missing or not positive. Clipped to keep a bad print from ruling a basket."""
    out = nan_array(len(px))
    for i in range(1, len(px)):
        a, b = px[i - 1], px[i]
        if fin(a) and fin(b) and a > 0 and b > 0:
            out[i] = min(max(b / a - 1, CLIP[0]), CLIP[1])
    return out


def splice(primary, backup):
    """Returns of `primary` where it has one, else `backup`'s (a fund's older index-fund twin, say)."""
    out = array("d", primary)
    for i, v in enumerate(out):
        if not fin(v) and fin(backup[i]):
            out[i] = backup[i]
    return out


def month_ends(cal):
    return [i for i, d in enumerate(cal) if i + 1 == len(cal) or cal[i + 1][:7] != d[:7]]


def cums(vals):
    """Cumulative count and sum of finite values (index k holds totals through k-1; length n+1)."""
    n = len(vals)
    c, s = array("d", [0.0]) * (n + 1), array("d", [0.0]) * (n + 1)
    cc = ss = 0.0
    for i, v in enumerate(vals):
        if fin(v):
            cc += 1
            ss += v
        c[i + 1], s[i + 1] = cc, ss
    return c, s


def window_mean(c, s, i, w, min_obs):
    """Mean of the finite values in the window ending at index i (inclusive)."""
    a = max(0, i + 1 - w)
    k = c[i + 1] - c[a]
    return (s[i + 1] - s[a]) / k if k >= min_obs else None


class Beta:
    """O(1) beta of y to x over any window, from cumulative sums over days where both have a return."""

    def __init__(self, y, x):
        n = len(x)
        self.N, self.X, self.Y, self.XX, self.XY = (array("d", [0.0]) * (n + 1) for _ in range(5))
        N = X = Y = XX = XY = 0.0
        for i in range(n):
            a, b = y[i], x[i]
            if fin(a) and fin(b):
                N += 1
                X += b
                Y += a
                XX += b * b
                XY += a * b
            self.N[i + 1], self.X[i + 1], self.Y[i + 1], self.XX[i + 1], self.XY[i + 1] = N, X, Y, XX, XY

    def at(self, i, w, min_obs):
        a = max(0, i + 1 - w)
        n = self.N[i + 1] - self.N[a]
        if n < min_obs:
            return None
        sx, sy = self.X[i + 1] - self.X[a], self.Y[i + 1] - self.Y[a]
        sxx, sxy = self.XX[i + 1] - self.XX[a], self.XY[i + 1] - self.XY[a]
        var = sxx - sx * sx / n
        return (sxy - sx * sy / n) / var if var > 1e-12 else None


def capped_weights(sizes, cap=CAP_W):
    """Weights proportional to size, no weight above `cap` (excess shared by the rest in proportion)."""
    tot = sum(sizes.values())
    if tot <= 0:
        return {}
    w = {k: v / tot for k, v in sizes.items()}
    if len(w) * cap < 1:
        return {k: 1 / len(w) for k in w}
    for _ in range(20):
        over = {k for k, v in w.items() if v > cap + 1e-12}
        if not over:
            break
        free = [k for k in w if k not in over]
        spare = sum(w[k] - cap for k in over)
        base = sum(w[k] for k in free)
        for k in over:
            w[k] = cap
        for k in free:
            w[k] += spare * w[k] / base if base > 0 else spare / len(free)
    return w


def basket(cal_n, holds, R):
    """Daily returns of baskets held between month ends. holds: [(start_idx, end_idx, {name: weight})], applied to
    days start+1..end. A name without a return that day drops out of that day's average."""
    out = nan_array(cal_n)
    for i0, i1, w in holds:
        for j in range(i0 + 1, i1 + 1):
            tot = ws = 0.0
            for t, wt in w.items():
                r = R[t][j]
                if fin(r):
                    tot += wt * r
                    ws += wt
            out[j] = tot / ws if ws > 0 else 0.0
    return out


# ------------------------------------------------------------------------------------------------ member picking
def pick(cal, names, rule, eligible=None, leaders_fixed=None, fixed_leader_ret=None, leaders_named=None):
    """Leaders and betas picked at every month end with only what was known that day.

    names: {t: {"r": returns array, "size": size array (dollar traded, or market value), "extra": bool}}
    eligible(t, i) -> bool: in the group at month end i (index membership as of that date); default always.
    fixed_leader_ret: returns of a single fixed leader (gold, Russell 2000); leaders_named: names that lead whenever they
    qualify (bitcoin and ether), weighted by size.
    Returns (leader_ret, beta_ret, months) with months = [(date, [(t, w)], [(t, beta, extra)])]."""
    n = len(cal)
    me = month_ends(cal)
    w_b, m_b, s_w, s_m = rule["beta_days"], rule["beta_min_obs"], rule["size_window"], rule["size_min_obs"]
    sc = {t: cums(v["size"]) for t, v in names.items() if v.get("size") is not None}
    rc = {t: cums(v["r"]) for t, v in names.items()}
    R = {t: v["r"] for t, v in names.items()}

    def ok(t, i):
        if eligible is not None and not eligible(t, i):
            return False
        c, _ = rc[t]
        a = max(0, i + 1 - w_b)
        if c[i + 1] - c[a] < m_b:
            return False
        return fin(R[t][i]) or (i > 0 and fin(R[t][i - 1]))

    def size(t, i):
        if t not in sc:
            return None
        c, s = sc[t]
        return window_mean(c, s, i, s_w, s_m)

    cands_at = {}
    lead_holds, lead_at = [], {}
    for k, i in enumerate(me):
        cands = []
        for t in names:
            if ok(t, i):
                z = size(t, i)
                if z and z > 0:
                    cands.append((z, t))
        cands.sort(reverse=True)
        cands_at[i] = cands
        i1 = me[k + 1] if k + 1 < len(me) else n - 1
        if fixed_leader_ret is not None:
            continue
        if leaders_named is not None:
            sz = {t: z for z, t in cands if t in leaders_named}
        else:
            nl = rule["n_leaders"] if len(cands) >= 15 else 3
            sz = {t: z for z, t in cands[:nl]} if len(cands) >= 6 else {}
        if sz:
            w = capped_weights(sz) if leaders_named is None else {t: v / sum(sz.values()) for t, v in sz.items()}
            lead_holds.append((i, i1, w))
            lead_at[i] = w
    if fixed_leader_ret is not None:
        lr = array("d", fixed_leader_ret)
    else:
        lr = basket(n, lead_holds, R)

    betas = {t: Beta(R[t], lr) for t in names}
    beta_holds, months = [], []
    for k, i in enumerate(me):
        i1 = me[k + 1] if k + 1 < len(me) else n - 1
        lw = lead_at.get(i, {}) if fixed_leader_ret is None else {}
        pool = [t for _, t in cands_at[i] if t not in lw][: rule["pool_n"]]
        bs = []
        for t in pool:
            b = betas[t].at(i, w_b, m_b)
            if b is not None:
                bs.append((b, t))
        bs.sort(reverse=True)
        if len(bs) < max(6, rule["min_betas"]):
            continue
        nb = max(rule["min_betas"], int(round(len(bs) * rule["top_share"])))
        top = bs[:nb]
        beta_holds.append((i, i1, {t: 1.0 / len(top) for _, t in top}))
        months.append((cal[i], sorted(((t, round(w, 3)) for t, w in lw.items()), key=lambda x: -x[1]),
                       [(t, round(b, 2), bool(names[t].get("extra"))) for b, t in top]))
    br = basket(n, beta_holds, R)
    # a leaders' day counts only once there is a betas basket to compare it with
    return lr, br, months


# ------------------------------------------------------------------------------------------------ signal and record
def level(r, start):
    out = nan_array(len(r))
    lv = None
    for i in range(start, len(r)):
        if lv is None:
            lv = 100.0
        elif fin(r[i]):
            lv *= 1 + r[i]
        out[i] = lv
    return out


def change(px, i, n):
    if i - n < 0 or not fin(px[i]) or not fin(px[i - n]) or px[i - n] <= 0:
        return None
    return px[i] / px[i - n] - 1


def expanding_pct(vals, min_history):
    hist, out = [], []
    for v in vals:
        if v is None:
            out.append(None)
            continue
        bisect.insort(hist, v)
        out.append(100.0 * bisect.bisect_right(hist, v) / len(hist) if len(hist) >= min_history else None)
    return out


def signals(pct, side, rule):
    out, last = [], -10 ** 9
    for i, (p, s) in enumerate(zip(pct, side)):
        q = p is not None and s and p >= rule["pct"]
        if q and i - last > rule["gap"]:
            out.append(i)
        if q:
            last = i
    return out


def forward(lv, i, h):
    j = i + h
    if j >= len(lv) or not fin(lv[i]) or not fin(lv[j]):
        return None
    return lv[j] / lv[i] - 1


def worst_dip(lv, i, h):
    if i + h >= len(lv) or not fin(lv[i]):
        return None
    seg = [v for v in lv[i + 1:i + h + 1] if fin(v)]
    return min(0.0, min(seg) / lv[i] - 1) if seg else None


def stats(idx, L, Bv, rule):
    out = {"n": len(idx)}
    for h in rule["horizons"]:
        f = [x for x in (forward(L, i, h) for i in idx) if x is not None]
        g = [a - b for a, b in ((forward(Bv, i, h), forward(L, i, h)) for i in idx) if a is not None and b is not None]
        out["h%d" % h] = {"n": len(f), "avg": round(100 * sum(f) / len(f), 2) if f else None,
                          "median": round(100 * sorted(f)[len(f) // 2], 2) if f else None,
                          "up": round(100 * sum(1 for x in f if x > 0) / len(f), 1) if f else None,
                          "betas_vs_leaders": round(100 * sum(g) / len(g), 2) if g else None}
    d = [x for x in (worst_dip(L, i, rule["h3m"]) for i in idx) if x is not None]
    out["dip"] = round(100 * sum(d) / len(d), 2) if d else None
    return out


def record(cal, L, Bv, pct, sig, rule):
    first = next((i for i, p in enumerate(pct) if p is not None), len(cal))
    t0 = max(rule["train_start"], cal[first] if first < len(cal) else "9999")
    periods = {"train": (t0, rule["train_end"]), "test": (_next_day(rule["train_end"]), "9999-12-31"),
               "all": (t0, "9999-12-31")}
    out = {}
    for name, (a, b) in periods.items():
        days = [i for i in range(first, len(cal)) if a <= cal[i] <= b]
        s = [i for i in sig if a <= cal[i] <= b]
        strong = [i for i in s if pct[i] >= rule["strong"]]
        out[name] = {"from": a, "to": min(b, cal[-1]), "signal": stats(s, L, Bv, rule), "strong": stats(strong, L, Bv, rule),
                     "every_day": stats(days, L, Bv, rule)}
    return out


def _next_day(ds):
    import datetime as _dt
    return (_dt.date.fromisoformat(ds) + _dt.timedelta(days=1)).isoformat()


def beats(rec_part, h3):
    s, b = rec_part["signal"]["h%d" % h3], rec_part["every_day"]["h%d" % h3]
    if not s["n"] or s["avg"] is None or b["avg"] is None:
        return None
    return s["avg"] > b["avg"] and (s["up"] or 0) >= (b["up"] or 0)


def worse(rec_part, h3):
    s, b = rec_part["signal"]["h%d" % h3], rec_part["every_day"]["h%d" % h3]
    if not s["n"] or s["avg"] is None or b["avg"] is None:
        return None
    return s["avg"] < b["avg"] and (s["up"] or 0) <= (b["up"] or 0)


def edge(rec, rule, min_n=5):
    """'tested' (signals beat an ordinary day at 3 months both early and later), 'warning' (did worse than an ordinary day
    in both), 'later_only', 'early_only', 'none', 'few'."""
    h3 = rule["h3m"]
    tr, te = rec["train"], rec["test"]
    ntr, nte = tr["signal"]["h%d" % h3]["n"], te["signal"]["h%d" % h3]["n"]
    a, b = beats(tr, h3), beats(te, h3)
    if ntr < min_n and nte < min_n:
        return "few"
    if ntr >= min_n and nte >= min_n:
        if a and b:
            return "tested"
        if worse(tr, h3) and worse(te, h3):
            return "warning"
        if b:
            return "later_only"
        if a:
            return "early_only"
        return "none"
    if nte >= min_n:
        return "later_only" if b else "none"
    return "early_only" if a else "none"


EDGE_WORDS = {
    "tested": "Tested edge: after signals the leaders did better than on an ordinary day over three months, both in the early "
              "years and in the later years.",
    "warning": "Tested warning: after signals the leaders did worse than on an ordinary day over three months, both in the "
               "early years and in the later years.",
    "later_only": "Beat an ordinary day only in the later years, so not a tested edge.",
    "early_only": "Beat an ordinary day in the early years but not in the later years, so not a tested edge.",
    "none": "No tested edge: signals were not followed by better or worse three months than an ordinary day in a steady way.",
    "few": "Too few signals to test.",
}


def edge_words(rec, rule, e):
    """The class in words plus the numbers behind it, period by period."""
    h3 = "h%d" % rule["h3m"]
    hw = "90 days" if rule["h3m"] == 90 else "three months"
    bits = [EDGE_WORDS[e]]
    for name, label in (("train", "Early years"), ("test", "Later years")):
        p = rec.get(name) or {}
        s, b = (p.get("signal") or {}).get(h3) or {}, (p.get("every_day") or {}).get(h3) or {}
        if s.get("n"):
            bits.append("%s (%s to %s): %d signals, leaders %+.1f%% over %s on average (any day %+.1f%%)." % (
                label, str(p.get("from"))[:4], str(p.get("to"))[:4], s["n"], s["avg"], hw, b.get("avg") or 0))
        else:
            bits.append("%s: no signals." % label)
    return " ".join(bits)


def compact(rec, rule):
    h3 = "h%d" % rule["h3m"]
    out = {}
    for name in ("train", "test", "all"):
        p = rec.get(name) or {}
        sg, ev = p.get("signal") or {}, p.get("every_day") or {}
        a, b = sg.get(h3) or {}, ev.get(h3) or {}
        out[name] = {"from": p.get("from"), "to": p.get("to"), "n": sg.get("n", 0), "sig63": a.get("avg"), "up63": a.get("up"),
                     "base63": b.get("avg"), "baseup63": b.get("up"), "dip": sg.get("dip"), "basedip": ev.get("dip"),
                     "bvl": a.get("betas_vs_leaders")}
    return out


def analyze(cal, lr, br, rule):
    """Levels, gap, percentile, sideways, signals and the record for one group."""
    n = len(cal)
    s = next((i for i in range(n) if fin(lr[i]) and fin(br[i])), n)
    if s >= n - rule["min_history"]:
        return None
    lr2 = array("d", lr)
    br2 = array("d", br)
    for i in range(s):
        lr2[i] = br2[i] = NAN
    L, Bv = level(lr2, s), level(br2, s)
    w = rule["window"]
    l_w = [change(L, i, w) for i in range(n)]
    b_w = [change(Bv, i, w) for i in range(n)]
    run = [None if a is None or b is None else a - b for a, b in zip(b_w, l_w)]
    pct = expanding_pct(run, rule["min_history"])
    vc, vs = cums(lr2)
    sq = array("d", [v * v if fin(v) else NAN for v in lr2])
    qc, qs = cums(sq)
    side, band = [], []
    for i in range(n):
        if l_w[i] is None:
            side.append(False)
            band.append(None)
            continue
        if rule.get("side_fixed"):
            lim = rule["side_fixed"] / 100.0
        else:
            a = max(0, i + 1 - rule["vol_days"])
            k = vc[i + 1] - vc[a]
            if k < rule["vol_min"]:
                side.append(False)
                band.append(None)
                continue
            m = (vs[i + 1] - vs[a]) / k
            var = max(0.0, (qs[i + 1] - qs[a]) / k - m * m)
            lim = rule["k_side"] * math.sqrt(var * w)
        band.append(lim)
        side.append(abs(l_w[i]) <= lim)
    sig = signals(pct, side, rule)
    rec = record(cal, L, Bv, pct, sig, rule)
    return {"start": s, "L": L, "B": Bv, "lw": l_w, "bw": b_w, "run": run, "pct": pct, "side": side, "band": band,
            "sig": sig, "record": rec}


def reading(cal, a, rule):
    i = len(cal) - 1
    while i > 0 and a["pct"][i] is None:
        i -= 1
    p, side, run = a["pct"][i], a["side"][i], a["run"][i]
    lw, bw, band = a["lw"][i], a["bw"][i], a["band"][i]
    last = a["sig"][-1] if a["sig"] else None
    hot = p is not None and p >= rule["pct"]
    word = ("SIGNAL" if last == i else "ON") if (hot and side) else "OFF"
    lead = "sideways" if side else ("rising" if (lw or 0) > 0 else "falling")
    return {"date": cal[i], "pct": _r(p, 1, 1), "gap_pts": _r(run, 100), "leaders_move": _r(lw, 100), "betas_move": _r(bw, 100),
            "sideways_band": _r(band, 100), "leaders": lead, "signal": word, "strong": bool(hot and side and p >= rule["strong"]),
            "fresh_signal": last == i, "last_signal": cal[last] if last is not None else None,
            "days_since_signal": (i - last) if last is not None else None}


def series(cal, a, months, rule):
    s0 = a["start"]
    return {"d": cal[s0:], "L": [_r(v, 1, 3) for v in a["L"][s0:]], "B": [_r(v, 1, 3) for v in a["B"][s0:]],
            "run": [_r(x, 100) for x in a["run"][s0:]], "pct": [_r(p, 1, 1) for p in a["pct"][s0:]],
            "side": [1 if x else 0 for x in a["side"][s0:]],
            "signals": [[cal[k], 1 if a["pct"][k] >= rule["strong"] else 0] for k in a["sig"]],
            "members": [[d, [t for t, _ in lw], [t for t, _, _ in bs]] for d, lw, bs in months]}


def _r(x, mult=1.0, nd=2):
    return None if x is None or not fin(x) else round(x * mult, nd)


# ------------------------------------------------------------------------------------------------ crypto filters
def is_stable(name, px):
    if name in STABLE_NAMES:
        return True
    v = [p for p in px if fin(p)]
    if len(v) < 60:
        return False
    near = sum(1 for p in v if abs(p - 1) < 0.03) / len(v)
    return near > 0.8


def tracks(px, ref, tol):
    pairs = [(a, b) for a, b in zip(px, ref) if fin(a) and fin(b) and b > 0]
    if len(pairs) < 60:
        return False
    near = sum(1 for a, b in pairs if abs(a / b - 1) < tol) / len(pairs)
    return near > 0.8


NOT_COIN_TAGS = {"stablecoin", "usd-stablecoin", "fiat-stablecoin", "algorithmic-stablecoin", "asset-backed-stablecoin",
                 "eur-stablecoin", "tokenized-stock", "tokenized-stocks", "xstocks", "tokenized-gold", "tokenized-commodities",
                 "tokenized-assets", "wrapped-tokens", "liquid-staking-derivatives", "yield-bearing-stablecoin", "rwa-stablecoin"}
NOT_COIN_WORDS = ("tokenized", "xstock", "stablecoin", "wrapped ", "staked ")


def cmc_coin(meta):
    """False when CoinMarketCap tags the token as a stablecoin, tokenized stock or gold, wrapped or staked token. A coin
    CoinMarketCap does not list today (an old or dead coin) counts as a coin."""
    if not meta:
        return True
    tags = {str(t).lower() for t in (meta.get("tags") or [])}
    if tags & NOT_COIN_TAGS:
        return False
    name = str(meta.get("name") or "").lower()
    return not any(w in name for w in NOT_COIN_WORDS)


def crypto_kind(name, px, btc, eth, gold=None):
    """'stable', 'wrapped', 'gold' or 'alt' by rule: a coin that sits near $1, or near bitcoin's or ether's price, or that
    is a gold token, is not an altcoin bet."""
    if name in ("btc", "eth"):
        return "leader"
    if is_stable(name, px):
        return "stable"
    if name in WRAPPED_NAMES or tracks(px, btc, 0.05) or tracks(px, eth, 0.08):
        return "wrapped"
    if name in GOLD_COINS or (gold is not None and tracks(px, gold, 0.10)):
        return "gold"
    return "alt"


# ------------------------------------------------------------------------------------------------ symbol map
def group_for(sector, industry, small=False):
    for g in GROUPS:
        if g["kind"] in ("pool", "fixed") and industry and industry in (g.get("industries") or []):
            return g["id"]
    for g in GROUPS:
        if g["kind"] == "pool" and sector and sector in (g.get("sectors") or []):
            return g["id"]
    return "small" if small else None
