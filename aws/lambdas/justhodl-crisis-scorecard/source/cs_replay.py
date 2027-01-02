"""Each crisis engine's own formula, replayed week by week on history.  Pure; no AWS, no network.

Every function takes the weekly grid (Friday ordinals) and the input series and returns
{"values": [score per week or None], "alarm": [True/False/None per week], "note": text}.
A replay copies the engine's published formula as it stands in the repository (or the legacy formula the engine
published before its research contract), with three honest limits that each replay names in its note:
inputs with no history are left out and the weights renormalise over what remains, values are today's vintage,
and a sidecar written by another engine is used only where that engine is replayed here too.
"""
from bisect import bisect_right
from datetime import date
import math

from cs_series import Series, clamp, mean, sd, pct_le, pct_mid

YEAR = 365


def _derived(sid, o, v, lag=1, freq="d"):
    s = Series(sid, [], freq=freq, lag=lag)
    s.o, s.v = list(o), list(v)
    return s


def diff_series(sid, a, b, scale=1.0):
    """a minus b on the dates both have, times scale."""
    other = dict(zip(b.o, b.v))
    o, v = [], []
    for k, x in zip(a.o, a.v):
        if k in other:
            o.append(k)
            v.append((x - other[k]) * scale)
    return _derived(sid, o, v, lag=max(a.lag, b.lag))


def splice(sid, first, then, switch_o):
    """`first` before switch_o, `then` from it on (IOER before IORB)."""
    o, v = [], []
    for k, x in zip(first.o, first.v):
        if k < switch_o:
            o.append(k)
            v.append(x)
    for k, x in zip(then.o, then.v):
        if k >= switch_o:
            o.append(k)
            v.append(x)
    return _derived(sid, o, v, lag=max(first.lag, then.lag))


def rolling_vol_bp(s, window=60, sample=True, annual=True):
    """Realised volatility of daily changes in bp: SD of the last `window` changes x sqrt(252)."""
    o, v = [], []
    ch = [(s.o[i], (s.v[i] - s.v[i - 1]) * 100.0) for i in range(1, len(s.o))]
    for i in range(window - 1, len(ch)):
        seg = [c for _, c in ch[i - window + 1:i + 1]]
        x = sd(seg, sample=sample)
        if x is not None:
            o.append(ch[i][0])
            v.append(x * (math.sqrt(252) if annual else 1.0))
    return _derived(s.sid + "_rv%d" % window, o, v, lag=s.lag)


def _out(values, alarm, note):
    return {"values": values, "alarm": alarm, "note": note}


# ------------------------------------------------------------------------------------------------- systemic-stress
SYS_CISS = ("US", "GB", "CN", "DE", "FR", "IT", "ES")
SYS_SOV = ("DE", "FR", "IT", "ES", "NL", "BE", "AT", "FI", "IE", "GR", "PT")


def systemic_parts(grid, ciss, window=600, min_n=30):
    """Per week: euro-area CISS percentile, worst country CISS percentile, worst SovCISS percentile, fragmentation."""
    rows = []
    for t in grid:
        def pct(s):
            if s is None:
                return None
            w = s.window(t, count=window)
            return pct_le(w[-1], w) if len(w) >= min_n else None
        ea = pct(ciss.get("EA_CISS"))
        cc = [pct(ciss.get("CISS_" + c)) for c in SYS_CISS]
        cc = [x for x in cc if x is not None]
        sp = [pct(ciss.get("SOV_" + c)) for c in SYS_SOV]
        sp = [x for x in sp if x is not None]
        lv = {c: ciss["SOV_" + c].at(t, max_age=21) for c in SYS_SOV if ciss.get("SOV_" + c) is not None}
        lv = {c: x for c, x in lv.items() if x is not None}
        frag = gap = disp = None
        if lv and lv.get("DE") is not None:
            gap = max(lv.values()) - lv["DE"]
            disp = sd(list(lv.values()))
            frag = clamp(gap / 0.20, 0, 1) * 60 + (clamp(disp / 0.08, 0, 1) * 40 if disp is not None else 0)
        rows.append({"ea": ea, "worst_ciss": max(cc) if cc else None, "worst_sov": max(sp) if sp else None,
                     "frag": frag, "gap": gap, "disp": disp, "n_ciss": len(cc), "n_sov": len(sp)})
    return rows


def systemic_stress(grid, ciss, weights=None, frag_mode="level"):
    """justhodl-systemic-stress composite: 0.30 euro CISS pct, 0.25 worst country CISS pct, 0.25 worst SovCISS pct,
    0.20 fragmentation (the engine's 0.20 eurodollar-plumbing input has no history and is left out).  Alarm: >= 75."""
    w = weights or {"ea": 0.30, "worst_ciss": 0.25, "worst_sov": 0.25, "frag": 0.20}
    rows = systemic_parts(grid, ciss)
    if frag_mode == "pct":
        hist = []
        for r in rows:
            if r["frag"] is not None:
                hist.append(r["frag"])
                r["frag"] = pct_le(r["frag"], hist[-600:]) if len(hist) >= 30 else None
    vals, alarm = [], []
    for r in rows:
        parts = [(r[k], w[k]) for k in w if r.get(k) is not None and w[k] > 0]
        if r["ea"] is None or len(parts) < 2:
            vals.append(None)
            alarm.append(None)
            continue
        x = sum(p * q for p, q in parts) / sum(q for _, q in parts)
        vals.append(round(x, 2))
        alarm.append(x >= 75)
    return _out(vals, alarm, "ECB CISS and SovCISS weekly closes (the warehouse); percentiles against the last 600 weeks "
                "(the engine's ~11 years of daily data); eurodollar-plumbing input left out (no history)")


# ---------------------------------------------------------------------------------------------- eurodollar-stress
def eurodollar_stress(grid, S):
    """Legacy justhodl-eurodollar-stress: mean of percentile ranks (today against the prior six years) of STLFSI4,
    HY OAS, IG OAS, VIX, broad dollar, 3-month bill (inverted), 10-year rate volatility and SOFR minus fed funds.
    The ninth input (synthetic dollar from FX bars) has no history.  Alarm: composite >= 70 (ELEVATED_STRESS)."""
    sigs = [("STLFSI4", 1), ("BAMLH0A0HYM2", 1), ("BAMLC0A0CM", 1), ("VIXCLS", 1), ("DTWEXBGS", 1), ("DTB3", -1)]
    extra = []
    if S.get("DGS10"):
        extra.append((rolling_vol_bp(S["DGS10"], 60), 1))
    if S.get("SOFR") and S.get("DFF"):
        extra.append((diff_series("sofr_dff", S["SOFR"], S["DFF"]), 1))
    series = [(S.get(k), p) for k, p in sigs] + extra
    vals, alarm = [], []
    for t in grid:
        scores = []
        for s, pol in series:
            if s is None:
                continue
            w = s.window(t, days=6 * YEAR)
            if len(w) < 30:
                continue
            x = pct_mid(w[-1], w[:-1])
            scores.append(100 - x if pol < 0 else x)
        if len(scores) < 4:
            vals.append(None)
            alarm.append(None)
            continue
        c = sum(scores) / len(scores)
        vals.append(round(c, 2))
        alarm.append(c >= 70)
    return _out(vals, alarm, "legacy formula (legacy_eurodollar_stress.py); FX-bar input left out; SOFR spread from 2018")


# -------------------------------------------------------------------------------------------------- credit-stress
CREDIT_MAP = (("CRISIS", 92), ("PANIC", 92), ("SEVERE", 85), ("DISTRESS", 82), ("WIDE", 72), ("STRESS", 70),
              ("ELEVATED", 58), ("CAUTION", 56), ("NORMAL", 38), ("CALM", 22), ("TIGHT", 20), ("COMPRESS", 18))


def credit_label(hy, hy_z, bbb_aaa, curve):
    if hy is None:
        return None
    if hy >= 8:
        return "CRISIS_REGIME"
    if hy >= 6:
        return "STRESS_ACUTE"
    if hy >= 4.5 and hy_z is not None and hy_z >= 1.5:
        return "STRESS_BUILDING"
    if hy < 3 and hy_z is not None and hy_z < -1:
        return "MELTUP_PRONE"
    if curve is not None and curve < 0:
        return "NEUTRAL_WATCHING"
    if hy < 3.5 and (bbb_aaa is None or bbb_aaa < 1.0):
        return "BENIGN"
    if hy < 4.5:
        return "CONSTRUCTIVE"
    return "NEUTRAL_WATCHING"


def label_value(label):
    for key, v in CREDIT_MAP:
        if key in (label or ""):
            return v
    return 50


def credit_stress(grid, S):
    """Legacy justhodl-credit-stress composite regime (HY OAS level, its 60-day z, BBB minus AAA, the 2s10s curve),
    turned into a number the way crisis-composite read it (CRISIS 92, STRESS 70, anything else 50).
    Alarm: STRESS_BUILDING, STRESS_ACUTE or CRISIS_REGIME."""
    hy, bbb, aaa, curve = S.get("BAMLH0A0HYM2"), S.get("BAMLC0A4CBBB"), S.get("BAMLC0A1CAAA"), S.get("T10Y2Y")
    vals, alarm, labels = [], [], []
    for t in grid:
        w = hy.window(t, count=60) if hy else []
        if len(w) < 60:
            vals.append(None)
            alarm.append(None)
            labels.append(None)
            continue
        m, s = mean(w), sd(w)
        z = (w[-1] - m) / s if s else 0.0
        ba = (bbb.at(t) - aaa.at(t)) if bbb and aaa and bbb.at(t) is not None and aaa.at(t) is not None else None
        lab = credit_label(w[-1], z, ba, curve.at(t) if curve else None)
        labels.append(lab)
        vals.append(label_value(lab))
        alarm.append(lab in ("STRESS_BUILDING", "STRESS_ACUTE", "CRISIS_REGIME"))
    return dict(_out(vals, alarm, "legacy regime labels (legacy_credit_stress.py) read as crisis-composite read them"), labels=labels)


# --------------------------------------------------------------------------------------------- stress-index (JSI)
JSI_SPINE = (("VIXCLS", 1, "level"), ("NFCI", 1, "level"), ("KCFSI", 1, "level"), ("STLFSI4", 1, "level"),
             ("BAMLH0A0HYM2", 1, "level"), ("T10Y2Y", -1, "level"), ("BAMLC0A0CM", 1, "level"),
             ("WRESBAL", -1, "chg"), ("WALCL", -1, "chg"))
JSI_PRIOR = {"VIXCLS": 0.20, "NFCI": 0.18, "KCFSI": 0.13, "STLFSI4": 0.12, "BAMLH0A0HYM2": 0.14, "T10Y2Y": 0.07,
             "BAMLC0A0CM": 0.06, "WRESBAL": 0.06, "WALCL": 0.04}


def jsi_spine(grid, S, weights=None, full_sample=False, start=date(1990, 1, 1).toordinal()):
    """justhodl-stress-index spine: each input z-scored (level, or its 13-week change for reserves and the Fed's
    assets), signed, squashed with 100/(1+exp(-1.1 z)) and averaged with the engine's weights.  The engine z-scores
    on the full sample (it sees the future); full_sample=False uses only the history public at each week.
    Alarm: >= 60 (STRESS)."""
    w = weights or JSI_PRIOR
    raw = {}
    for sid, pol, mode in JSI_SPINE:
        s = S.get(sid)
        col = []
        for i, t in enumerate(grid):
            x = s.at(t, max_age=62 if s and s.freq == "m" else 21) if s else None
            if x is not None and mode == "chg":
                prev = s.at(grid[i - 13]) if i >= 13 else None
                x = x - prev if prev is not None else None
            col.append(x if t >= start else None)
        raw[sid] = (pol, col)
    stats = {}
    for sid, (pol, col) in raw.items():
        xs = [x for x in col if x is not None]
        stats[sid] = (mean(xs), sd(xs) or 1.0)
    run = {sid: [0, 0.0, 0.0] for sid in raw}           # n, sum, sum of squares to date
    vals, alarm = [], []
    for i, t in enumerate(grid):
        num = den = 0.0
        for sid, (pol, col) in raw.items():
            x = col[i]
            if x is None:
                continue
            r = run[sid]
            r[0] += 1
            r[1] += x
            r[2] += x * x
            if full_sample:
                m, s = stats[sid]
            else:
                if r[0] < 104:
                    continue
                m = r[1] / r[0]
                var = (r[2] - r[0] * m * m) / (r[0] - 1)
                s = math.sqrt(var) if var > 0 else 1.0
            z = pol * (x - m) / (s or 1.0)
            sub = 100.0 / (1.0 + math.exp(-1.1 * z))
            num += w.get(sid, 0) * sub
            den += w.get(sid, 0)
        if den < 0.3:
            vals.append(None)
            alarm.append(None)
            continue
        v = num / den
        vals.append(round(v, 2))
        alarm.append(v >= 60)
    return _out(vals, alarm, ("full-sample z as the engine computed it (uses the future)" if full_sample
                              else "expanding z: only the history public at each week") + "; the 18 live overlay sidecars have no history")


# -------------------------------------------------------------------------------------------- global-stress (part)
GSI_CREDIT = (("BAMLH0A0HYM2", 3, 9), ("BAMLH0A1HYBB", 1.8, 5.5), ("BAMLH0A2HYB", 3, 9), ("BAMLH0A3HYC", 7, 20),
              ("BAMLC0A0CM", 0.8, 2.5), ("BAMLEMCBPIOAS", 1.8, 6.5), ("BAMLEMHBHYCRPIOAS", 4, 13))
GSI_WEIGHTS = {"market": 0.254, "credit": 0.1429, "vix": 0.40, "rate_vol": 0.1032}


def _equity_stress(closes):
    n = len(closes)
    if n < 220:
        return None
    last = closes[-1]
    hi = max(closes[-252:])
    dd = (hi - last) / hi * 100.0 if hi else 0.0
    dd_score = clamp(dd / 22.0 * 100.0)
    vols = []
    seg = closes[-(252 + 21):]
    for k in range(20, len(seg)):
        rets = [seg[j] / seg[j - 1] - 1.0 for j in range(k - 19, k + 1)]
        m = sum(rets) / len(rets)
        vols.append((sum((x - m) ** 2 for x in rets) / len(rets)) ** 0.5 * math.sqrt(252) * 100)
    vol_score = pct_le(vols[-1], vols[-252:]) if vols else 50.0
    sma = sum(closes[-200:]) / 200.0
    gap = (last - sma) / sma * 100.0
    trend = clamp(-gap / 12.0 * 100.0) if gap < 0 else 0.0
    return 0.45 * dd_score + 0.35 * vol_score + 0.20 * trend


def global_stress(grid, S, spx):
    """justhodl-global-stress with the parts that have history: VIX, seven credit spreads, 10-year rate volatility
    and the S&P 500's own stress (the engine's 13 ETFs, contagion and sovereign parts are left out), weighted with
    the engine's calibrated weights and renormalised.  Alarm: >= 55 (STRESSED)."""
    rv = None
    if S.get("DGS10"):
        rv = rolling_vol_bp(S["DGS10"], 20)
    vals, alarm = [], []
    for t in grid:
        parts = {}
        v = S["VIXCLS"].window(t, count=252) if S.get("VIXCLS") else []
        if len(v) >= 60:
            parts["vix"] = 0.5 * clamp((v[-1] - 12) / 28.0 * 100) + 0.5 * pct_le(v[-1], v)
        cs = []
        for sid, calm, acute in GSI_CREDIT:
            s = S.get(sid)
            w = s.window(t, count=252) if s else []
            if len(w) >= 60:
                cs.append(0.5 * clamp((w[-1] - calm) / (acute - calm) * 100) + 0.5 * pct_le(w[-1], w))
        if cs:
            parts["credit"] = sum(cs) / len(cs)
        if rv is not None:
            w = rv.window(t, count=252)
            if len(w) >= 60:
                parts["rate_vol"] = 0.5 * clamp((w[-1] - 60) / 100.0 * 100) + 0.5 * pct_le(w[-1], w)
        if spx is not None:
            c = spx.window(t, count=300)
            e = _equity_stress(c) if len(c) >= 220 else None
            if e is not None:
                parts["market"] = e
        if len(parts) < 3:
            vals.append(None)
            alarm.append(None)
            continue
        x = sum(parts[k] * GSI_WEIGHTS[k] for k in parts) / sum(GSI_WEIGHTS[k] for k in parts)
        vals.append(round(x, 2))
        alarm.append(x >= 55)
    return _out(vals, alarm, "VIX, credit, rate volatility and the S&P 500 only; the engine's ETFs, contagion and sovereign parts left out")


# ------------------------------------------------------------------------------------------------- usd-funding
def usd_funding(grid, S):
    """justhodl-usd-funding stress z: SOFR minus IORB (IOER before 29 July 2021) against its last 750 days, and the
    90-day AA financial CP rate against its last 780 days (population SD, current value included).  The engine's
    other three legs (OBFR, TGCR, BGCR from the NY Fed) are left out; the published sum of five z's is scaled from
    the mean.  Alarm: scaled sum > 5 (STRESSED)."""
    ior = None
    if S.get("IORB") and S.get("IOER"):
        ior = splice("ior", S["IOER"], S["IORB"], date(2021, 7, 29).toordinal())
    legs = []
    if S.get("SOFR") and ior:
        legs.append(("sofr", diff_series("sofr_ior", S["SOFR"], ior, 100.0), 750))
    if S.get("OBFR") and ior:
        legs.append(("obfr", diff_series("obfr_ior", S["OBFR"], ior, 100.0), 750))
    if S.get("DCPF3M"):
        legs.append(("cp", S["DCPF3M"], 780))
    vals, alarm = [], []
    for t in grid:
        zs = []
        for _, s, n in legs:
            w = s.window(t, count=n)
            if len(w) >= 60 and s.at(t, max_age=10) is not None:
                m, d = mean(w), sd(w, sample=False)
                if d:
                    zs.append((w[-1] - m) / d)
        if not zs or not any(k in ("sofr", "obfr") for k, s, _ in legs if s.at(t, max_age=10) is not None):
            vals.append(None)
            alarm.append(None)
            continue
        scaled = 5.0 * sum(zs) / len(zs)
        vals.append(round(scaled, 3))
        alarm.append(scaled > 5)
    return _out(vals, alarm, "SOFR and OBFR against IOER/IORB plus the CP-rate leg; TGCR/BGCR left out; from April 2018 (SOFR)")


# ---------------------------------------------------------------------------------------------- funding-plumbing
def funding_plumbing(grid, S, fixed=False):
    """justhodl-funding-plumbing score, component by component as coded.  fixed=True reads the Treasury General
    Account in millions as FRED gives it (the engine compares the change with +-100 as if it were billions, so the
    TGA part is almost always 65 or 35).  Alarm: >= 72 (STRESS)."""
    g = S.get
    vals, alarm = [], []
    for i, t in enumerate(grid):
        def at(sid, back=0):
            s = g(sid)
            if not s:
                return None
            j = s.index(t) - back
            return s.v[j] if j >= 0 and s.index(t) >= 0 and t - s.lag - s.o[s.index(t)] <= 21 else None
        comps = []
        w0, w8 = at("WALCL"), at("WALCL", 8)
        if w0 is not None and w8 is not None:
            d = w0 - w8
            comps.append((75 if d < -20000 else 20 if d > 20000 else 55, 0.22))
        else:
            comps.append((50, 0.22))
        res = at("WRESBAL")
        comps.append((clamp((1.25 - res * 1e6 / 3.0e12) / 0.30 * 100) if res is not None else 50, 0.24))
        rrp = at("RRPONTSYD")
        comps.append((clamp((300 - rrp) / 300 * 100) if rrp is not None else 50, 0.18))
        sofr, iorb, effr, s99 = at("SOFR"), at("IORB"), at("EFFR"), at("SOFR99")
        comps.append((clamp(50 + 5 * (sofr - iorb) * 100) if sofr is not None and iorb is not None else 50, 0.20))
        comps.append((clamp(50 + 6 * (sofr - effr) * 100) if sofr is not None and effr is not None else 50, 0.08))
        if s99 is not None and sofr is not None:
            comps.append((clamp(40 + 4 * (s99 - sofr) * 100), 0.10))
        if sofr is not None and effr is not None and iorb is not None:
            band = 78 if sofr > effr else 55 if not (iorb >= effr - 0.02 and effr >= sofr - 0.05) else 30
            comps.append((band, 0.12))
        if res is not None and w0:
            comps.append((clamp((35 - 100 * res / w0) / 13 * 100), 0.08))
        g0, g4 = at("WTREGEN"), at("WTREGEN", 4)
        if g0 is not None and g4 is not None:
            d = (g0 - g4) / (1000.0 if fixed else 1.0)
            comps.append((65 if d > 100 else 35 if d < -100 else 50, 0.08))
        else:
            comps.append((50, 0.08))
        x = sum(s * w for s, w in comps) / sum(w for _, w in comps)
        vals.append(round(x, 2))
        alarm.append(x >= 72)
    return _out(vals, alarm, "all nine components as coded; IORB from July 2021 and SOFR from April 2018, so before then "
                "those parts read 50 or drop out" + ("; TGA read in billions" if fixed else "; TGA read as coded (millions compared with +-100)"))


# --------------------------------------------------------------------------------------------------- bank-stress
RES_PER_GDP_UNIT = 1e3     # WRESBAL in millions over GDP in billions; checked against the served values by ops 7384
def bank_stress(grid, S, reserves=True):
    """justhodl-bank-stress: discount-window credit (/150bn), BTFP (/150bn), swap lines (/200bn) and reserves to GDP
    ((14 - %)/6), weights 0.30/0.15/0.20/0.35 renormalised.  Alarm: an emergency draw (discount window >= 15bn or
    up 10bn in four weeks, or swap lines >= 10bn) or a score >= 70 (SCARCE)."""
    vals, alarm, emerg = [], [], []
    for t in grid:
        def at(sid, back=0, age=21):
            s = S.get(sid)
            if not s:
                return None
            j = s.index(t)
            if j < 0 or t - s.lag - s.o[j] > age:
                return None
            j -= back
            return s.v[j] if j >= 0 else None
        dw, dw4, btfp, sw, res = at("WLCFLPCL"), at("WLCFLPCL", 4), at("H41RESPPALDKNWW"), at("SWPT"), at("WRESBAL")
        gdp = at("GDP", age=200)
        comps = []
        if dw is not None:
            comps.append((clamp(dw / 1e3 / 150 * 100), 0.30))
        if btfp is not None:
            comps.append((clamp(btfp / 1e3 / 150 * 100), 0.15))
        if sw is not None:
            comps.append((clamp(sw / 1e3 / 200 * 100), 0.20))
        if reserves and res is not None and gdp:
            comps.append((clamp((14 - res / RES_PER_GDP_UNIT / gdp * 100) / 6 * 100), 0.35))
        if not comps:
            vals.append(None)
            alarm.append(None)
            emerg.append(None)
            continue
        x = sum(s * w for s, w in comps) / sum(w for _, w in comps)
        e = (dw is not None and dw / 1e3 >= 15) or (dw is not None and dw4 is not None and (dw - dw4) / 1e3 >= 10) or (sw is not None and sw / 1e3 >= 10)
        vals.append(round(x, 2))
        emerg.append(bool(e))
        alarm.append(bool(e) or x >= 70)
    note = "all four components" if reserves else "emergency lending only (discount window, BTFP, swap lines); reserve level left out"
    return dict(_out(vals, alarm, note + "; GDP counted 120 days after its quarter starts"), emergency=emerg)


# ------------------------------------------------------------------------------------- banks' borrowing from the Fed
# Khalid, 2026-12-14: total borrowing from the Fed going exponential came with past crises. Same rule as
# justhodl-alarm-board's fed_lending_rise (ab_core.LEND_RULES / LEND_BIG): keep the two in step.
LEND_RULES = (("CRISIS", 8.0, 50.0), ("STRESSED", 4.0, 25.0), ("ELEVATED", 2.0, 10.0), ("WATCH", 1.5, 5.0))
LEND_BIG = (("CRISIS", 1.5, 200.0), ("STRESSED", 1.5, 100.0))
LEND_SCORE = {"WATCH": 88.0, "ELEVATED": 94.0, "STRESSED": 98.0, "CRISIS": 99.8}
LEND_ORDER = ("CALM", "WATCH", "ELEVATED", "STRESSED", "CRISIS")


def lending_band(mult, rise):
    for band, m_at, r_at in LEND_RULES:
        if mult >= m_at and rise >= r_at:
            for b2, m2, r2 in LEND_BIG:
                if LEND_ORDER.index(b2) > LEND_ORDER.index(band) and mult >= m2 and rise >= r2:
                    return b2
            return band
    return "CALM"


def fed_lending(grid, S, weeks=13, floor=5.0):
    """Fed loans (WLCFLL) plus term auction credit (TERAUCT, 2007-2010) in $bn; the 13-week multiple (with $5bn added to
    both ends) and dollar rise banded as above.  Value: the band's score (under 85 while calm).  Alarm: ELEVATED or worse."""
    loans, taf = S.get("WLCFLL"), S.get("TERAUCT")
    vals, alarm = [], []
    for t in grid:
        def bn(back):
            if not loans:
                return None
            j = loans.index(t)
            if j < 0 or t - loans.lag - loans.o[j] > 21:
                return None
            j -= back
            if j < 0:
                return None
            x = loans.v[j]
            if taf:
                k = bisect_right(taf.o, loans.o[j]) - 1
                if k >= 0 and taf.o[k] == loans.o[j]:
                    x += taf.v[k]
            return x / 1e3
        now, before = bn(0), bn(weeks)
        if now is None or before is None:
            vals.append(None)
            alarm.append(None)
            continue
        mult, rise = (now + floor) / (before + floor), now - before
        band = lending_band(mult, rise)
        score = LEND_SCORE.get(band) or round(84.0 * min(max((mult - 1.0) / 0.5, 0.0), max(rise / 5.0, 0.0), 1.0), 2)
        vals.append(score)
        alarm.append(LEND_ORDER.index(band) >= 2)
    return _out(vals, alarm, "Fed loans plus term auction credit; 13-week multiple and dollar rise (WATCH 1.5x and $5bn up to "
                             "CRISIS 8x and $50bn, or $200bn at 1.5x)")


# ------------------------------------------------------------------------------------- crisis-composite (part)
CISS_ANCHORS = ((0, 5), (0.04, 20), (0.1, 40), (0.2, 60), (0.3, 75), (0.45, 92), (0.6, 100))


def ciss_points(x):
    if x is None:
        return None
    for (a, pa), (b, pb) in zip(CISS_ANCHORS, CISS_ANCHORS[1:]):
        if x <= b:
            return pa + (pb - pa) * (max(x, a) - a) / (b - a)
    return 100.0


def crisis_composite(grid, credit, ciss):
    """Legacy justhodl-crisis-composite with the two of its fourteen inputs that have history: the credit regime
    (weight 0.15) and the euro-area CISS mapped to points (0.12).  Alarm: >= 60 (DEFCON 2)."""
    ea = ciss.get("EA_CISS")
    vals, alarm = [], []
    for i, t in enumerate(grid):
        parts = []
        if credit["values"][i] is not None:
            parts.append((credit["values"][i], 0.15))
        c = ciss_points(ea.at(t, max_age=21)) if ea else None
        if c is not None:
            parts.append((c, 0.12))
        if not parts:
            vals.append(None)
            alarm.append(None)
            continue
        x = sum(a * b for a, b in parts) / sum(b for _, b in parts)
        vals.append(round(x, 2))
        alarm.append(x >= 60)
    return _out(vals, alarm, "2 of 14 inputs have history (credit regime, euro-area CISS); the other 12 are live-only sidecars")


# ------------------------------------------------------------------------------------------------ canary record
def canary_record(grid, months, field="pct_earned", fallback="pct_per_mechanism"):
    """justhodl-canary-warroom's own historical record (data/canary-record.json): the month-end barometer, already
    built from what was public at each month-end.  Read on each Friday from the newest month-end before it.
    Alarm: percentile >= 90 (HIGH RISK)."""
    rows = []
    for m in months or []:
        d = str(m.get("day"))
        if len(d) != 8:
            continue
        x = m.get(field)
        if x is None:
            x = m.get(fallback)
        if x is not None:
            rows.append((date(int(d[:4]), int(d[4:6]), int(d[6:])).toordinal(), float(x)))
    rows.sort()
    s = _derived("canary", [r[0] for r in rows], [r[1] for r in rows], lag=0, freq="m")
    vals, alarm = [], []
    for t in grid:
        x = s.at(t, max_age=40)
        vals.append(x)
        alarm.append(None if x is None else x >= 90)
    return _out(vals, alarm, "the war room's month-end record (%s, else %s)" % (field, fallback))


# -------------------------------------------------------------------------------------- plain series as engines
def level(grid, s, alarm_at=None, transform=None, max_age=21):
    vals, alarm = [], []
    for t in grid:
        x = s.at(t, max_age=max_age) if s else None
        if x is not None and transform:
            x = transform(x)
        vals.append(x)
        alarm.append(None if x is None or alarm_at is None else x >= alarm_at)
    return _out(vals, alarm, "")


def change_pct(grid, s, weeks=13):
    vals = []
    for i, t in enumerate(grid):
        x = s.at(t, max_age=14) if s else None
        p = s.at(grid[i - weeks], max_age=14) if s and i >= weeks else None
        vals.append(100.0 * (x / p - 1.0) if x is not None and p else None)
    return _out(vals, [None] * len(grid), "")
