"""bc_tech - the chart's own technical math, ported line for line from jh-chart-dock-tech.js (the Technical tab), so the buy
checklist page (which runs the browser file) and this engine's screener read every stock the same way.

tests/buy-check-parity.test.js runs both over the same real banked bars and fails the suite on any difference.

A bar is a dict {time (unix seconds), open, high, low, close, volume}. Every function is pure.
"""
from __future__ import annotations

import math
from datetime import datetime, timezone


def fin(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def sma(a, n):
    out, s = [None] * len(a), 0.0
    for i, v in enumerate(a):
        s += v
        if i >= n:
            s -= a[i - n]
        if i >= n - 1:
            out[i] = s / n
    return out


def ema(a, n):
    out, k, s = [None] * len(a), 2.0 / (n + 1), 0.0
    for i, v in enumerate(a):
        if i < n - 1:
            s += v
            continue
        if i == n - 1:
            s += v
            out[i] = s / n
            continue
        out[i] = v * k + out[i - 1] * (1 - k)
    return out


def ema_of(a, n):
    start = next((i for i, v in enumerate(a) if v is not None), -1)
    out = [None] * len(a)
    if start < 0:
        return out
    e = ema(a[start:], n)
    for i, v in enumerate(e):
        out[start + i] = v
    return out


def rsi(cl, n=14):
    out, g, l = [None] * len(cl), 0.0, 0.0
    for i in range(1, len(cl)):
        ch = cl[i] - cl[i - 1]
        up = ch if ch > 0 else 0.0
        dn = -ch if ch < 0 else 0.0
        if i <= n:
            g += up
            l += dn
            if i == n:
                g /= n
                l /= n
                out[i] = 100.0 if l == 0 else 100 - 100 / (1 + g / l)
            continue
        g = (g * (n - 1) + up) / n
        l = (l * (n - 1) + dn) / n
        out[i] = 100.0 if l == 0 else 100 - 100 / (1 + g / l)
    return out


def true_range(b, i):
    if not i:
        return b[i]["high"] - b[i]["low"]
    return max(b[i]["high"] - b[i]["low"], abs(b[i]["high"] - b[i - 1]["close"]), abs(b[i]["low"] - b[i - 1]["close"]))


def atr(b, n=14):
    out, s = [None] * len(b), 0.0
    for i in range(len(b)):
        tr = true_range(b, i)
        if i < n:
            s += tr
            if i == n - 1:
                out[i] = s / n
            continue
        out[i] = (out[i - 1] * (n - 1) + tr) / n
    return out


def resample(b, unit):
    """daily bars into weekly (weeks start Monday), monthly ("M") or 3-month ("Q") bars."""
    out, key, cur = [], None, None
    for x in b:
        if unit == "W":
            k = (x["time"] // 86400 + 3) // 7
        else:
            dt = datetime.fromtimestamp(x["time"], tz=timezone.utc)
            k = dt.year * 12 + dt.month - 1 if unit == "M" else dt.year * 4 + (dt.month - 1) // 3
        if k != key:
            key = k
            cur = {"time": x["time"], "open": x["open"], "high": x["high"], "low": x["low"], "close": x["close"],
                   "volume": x.get("volume") or 0, "end": x["time"]}
            out.append(cur)
            continue
        if x["high"] > cur["high"]:
            cur["high"] = x["high"]
        if x["low"] < cur["low"]:
            cur["low"] = x["low"]
        cur["close"] = x["close"]
        cur["volume"] += x.get("volume") or 0
        cur["end"] = x["time"]
    return out


def pivots(b, k, frm=0):
    hi, lo = [], []
    for i in range(max(k, frm or 0), len(b) - k):
        h = l = True
        for j in range(i - k, i + k + 1):
            if j == i:
                continue
            if b[j]["high"] > b[i]["high"] or (j > i and b[j]["high"] == b[i]["high"]):
                h = False
            if b[j]["low"] < b[i]["low"] or (j > i and b[j]["low"] == b[i]["low"]):
                l = False
        if h:
            hi.append({"i": i, "v": b[i]["high"], "time": b[i]["time"]})
        if l:
            lo.append({"i": i, "v": b[i]["low"], "time": b[i]["time"]})
    return {"hi": hi, "lo": lo}


def trend_of(b, n, k=1):
    """ascending, descending or sideways over the last n bars (z of the log move against the bars' own noise, swing structure votes)."""
    if not b or len(b) < 4:
        return None
    s = b[-min(n, len(b)):]
    m = len(s)
    r = [math.log(s[i]["close"] / s[i - 1]["close"]) for i in range(1, m)]
    mu = sum(r) / len(r)
    sd = math.sqrt(sum((v - mu) ** 2 for v in r) / max(1, len(r) - 1)) or 1e-9
    move = math.log(s[m - 1]["close"] / s[0]["close"])
    z = move / (sd * math.sqrt(m - 1))
    p = pivots(s, k or 1)
    if len(p["hi"]) >= 2 and len(p["lo"]) >= 2:
        hh = p["hi"][-1]["v"] > p["hi"][-2]["v"]
        hl = p["lo"][-1]["v"] > p["lo"][-2]["v"]
        struct = "up" if hh and hl else "down" if (not hh and not hl) else "mixed"
    else:
        h = m // 2
        a, c = s[:h], s[h:]
        up2 = max(x["high"] for x in c) > max(x["high"] for x in a) and min(x["low"] for x in c) > min(x["low"] for x in a)
        dn2 = max(x["high"] for x in c) < max(x["high"] for x in a) and min(x["low"] for x in c) < min(x["low"] for x in a)
        struct = "up" if up2 else "down" if dn2 else "mixed"
    if (z >= 0.6 and struct != "down") or (struct == "up" and z > 0.2):
        d = "Ascending"
    elif (z <= -0.6 and struct != "up") or (struct == "down" and z < -0.2):
        d = "Descending"
    else:
        d = "Sideways"
    return {"dir": d, "z": z, "chg": s[m - 1]["close"] / s[0]["close"] - 1, "struct": struct, "n": m, "from": s[0]["time"], "to": s[m - 1]["time"]}


def frames(d):
    """the Technical tab's four trends, big to small: 3M (12 three-month bars), 1M (12 months), 1W (13 weeks), 1D (21 days)."""
    return {"3M": trend_of(resample(d, "Q"), 12, 1), "1M": trend_of(resample(d, "M"), 12, 1),
            "1W": trend_of(resample(d, "W"), 13, 1), "1D": trend_of(d, 21, 2)}


def cluster_levels(pts, tol):
    lv = []
    for p in sorted(pts, key=lambda x: x["v"]):
        g = lv[-1] if lv else None
        if g and abs(p["v"] / g["v"] - 1) <= tol:
            g["pts"].append(p)
            g["v"] = sum(x["v"] for x in g["pts"]) / len(g["pts"])
        else:
            lv.append({"v": p["v"], "pts": [p]})
    return [{"v": g["v"], "touches": len(g["pts"]), "last": max(x["time"] for x in g["pts"])} for g in lv]


def sr_levels(d):
    n = len(d)
    frm = max(0, n - 63)
    c = d[n - 1]["close"]
    p = pivots(d, 3, frm)
    s = d[frm:]
    hi = max(x["high"] for x in s)
    lo = min(x["low"] for x in s)
    t_hi = 0
    for x in s:
        if x["high"] == hi:
            t_hi = x["time"]
    t_lo = 0
    for x in s:
        if x["low"] == lo and not t_lo:
            t_lo = x["time"]
    pts = p["hi"] + p["lo"] + [{"v": hi, "time": t_hi}, {"v": lo, "time": t_lo}]
    lv = cluster_levels(pts, 0.015)
    sup = sorted([l for l in lv if l["v"] < c * 0.997], key=lambda l: -l["v"])
    res = sorted([l for l in lv if l["v"] > c * 1.003], key=lambda l: l["v"])
    near = [l for l in lv if c * 0.997 <= l["v"] <= c * 1.003]
    return {"support": sup[:3], "resistance": res[:3], "at": near, "hi": hi, "lo": lo, "pos": (c - lo) / (hi - lo) if hi > lo else None}


def last(a):
    for v in reversed(a):
        if v is not None:
            return v
    return None


def at(a, back):
    i = len(a) - 1 - back
    return a[i] if i >= 0 else None


def macd(d):
    cl = [x["close"] for x in d]
    e12, e26 = ema(cl, 12), ema(cl, 26)
    line = [e12[i] - e26[i] if e12[i] is not None and e26[i] is not None else None for i in range(len(cl))]
    sig = ema_of(line, 9)
    hist = [v - sig[i] if v is not None and sig[i] is not None else None for i, v in enumerate(line)]
    n, cross = len(d), None
    for i in range(n - 1, 0, -1):
        if hist[i] is None or hist[i - 1] is None:
            break
        if (hist[i] > 0) != (hist[i - 1] > 0):
            cross = {"up": hist[i] > 0, "time": d[i]["time"], "ago": n - 1 - i}
            break
    return {"m": last(line), "s": last(sig), "h": last(hist), "h3": at(hist, 3), "cross": cross}


def rsi_read(d):
    r = rsi([x["close"] for x in d], 14)
    v = last(r)
    zone = None if not fin(v) else "Overbought" if v >= 70 else "Oversold" if v <= 30 else "Bullish range (50 to 70)" if v >= 50 else "Bearish range (30 to 50)"
    return {"v": v, "zone": zone, "v5": at(r, 5)}


def runs(d):
    n = len(d)
    c = d[n - 1]["close"]

    def ext(length):
        s = d[-min(length, n):]
        lo, hi, lt, ht = math.inf, -math.inf, 0, 0
        for x in s:
            if x["low"] < lo:
                lo, lt = x["low"], x["time"]
            if x["high"] > hi:
                hi, ht = x["high"], x["time"]
        return lo, hi, lt, ht
    ylo, yhi, _, _ = ext(252)
    qlo, qhi, _, _ = ext(63)
    _, ahi, _, aht = ext(n)
    return {"fromLow52": c / ylo - 1, "fromHigh52": c / yhi - 1, "fromLow3m": c / qlo - 1, "fromHigh3m": c / qhi - 1,
            "fromAth": c / ahi - 1, "ath": ahi, "athT": aht}


def acc_dist(d):
    n = len(d)
    uv = dv = 0.0
    frm = max(1, n - 63)
    for i in range(frm, n):
        if d[i]["close"] > d[i - 1]["close"]:
            uv += d[i].get("volume") or 0
        elif d[i]["close"] < d[i - 1]["close"]:
            dv += d[i].get("volume") or 0
    ud = uv / dv if dv else None
    mf = vv = 0.0
    for i in range(max(0, n - 20), n):
        r = d[i]["high"] - d[i]["low"]
        if r > 0:
            mf += ((d[i]["close"] - d[i]["low"]) - (d[i]["high"] - d[i]["close"])) / r * (d[i].get("volume") or 0)
        vv += d[i].get("volume") or 0
    cmf = mf / vv if vv else None
    acc = dist = 0
    for i in range(max(1, n - 25), n):
        ch = d[i]["close"] / d[i - 1]["close"] - 1
        hv = (d[i].get("volume") or 0) > (d[i - 1].get("volume") or 0)
        if hv and ch >= 0.002:
            acc += 1
        elif hv and ch <= -0.002:
            dist += 1
    obv = [0.0]
    for i in range(1, n):
        sgn = 1 if d[i]["close"] > d[i - 1]["close"] else -1 if d[i]["close"] < d[i - 1]["close"] else 0
        obv.append(obv[i - 1] + sgn * (d[i].get("volume") or 0))
    o63 = obv[n - 1] - obv[n - 64] if n > 63 else None
    vol63 = sum((d[i].get("volume") or 0) for i in range(frm, n))
    obv_trend = o63 / vol63 if fin(o63) and vol63 else None
    score = (0 if not fin(ud) else 1 if ud > 1.25 else -1 if ud < 0.8 else 0) + \
            (0 if not fin(cmf) else 1 if cmf > 0.05 else -1 if cmf < -0.05 else 0) + \
            (1 if acc - dist >= 2 else -1 if dist - acc >= 2 else 0) + \
            (0 if not fin(obv_trend) else 1 if obv_trend > 0.1 else -1 if obv_trend < -0.1 else 0)
    word = "Accumulation" if score >= 2 else "Distribution" if score <= -2 else "Sideways (neither side in control)"
    return {"ud": ud, "cmf": cmf, "acc": acc, "dist": dist, "obvTrend": obv_trend, "score": score, "word": word}


def patterns(d, length, k, sep, depth):
    n = len(d)
    frm = max(0, n - length)
    p = pivots(d, k, frm)
    c = d[n - 1]["close"]
    out = []

    def low_between(a, b):
        m, t = math.inf, 0
        for i in range(a, b + 1):
            if d[i]["low"] < m:
                m, t = d[i]["low"], d[i]["time"]
        return m, t

    def high_between(a, b):
        m, t = -math.inf, 0
        for i in range(a, b + 1):
            if d[i]["high"] > m:
                m, t = d[i]["high"], d[i]["time"]
        return m, t

    def max_after(i0):
        return max((d[i]["high"] for i in range(i0 + 1, n)), default=-math.inf)

    def min_after(i0):
        return min((d[i]["low"] for i in range(i0 + 1, n)), default=math.inf)
    H, L = p["hi"], p["lo"]
    if len(H) >= 2:
        a, b = H[-2], H[-1]
        top = max(a["v"], b["v"])
        tr, _ = low_between(a["i"], b["i"])
        if abs(b["v"] / a["v"] - 1) <= 0.03 and b["i"] - a["i"] >= sep and tr <= min(a["v"], b["v"]) * (1 - depth) and max_after(b["i"]) <= top * 1.01:
            out.append({"name": "Double top", "bear": True, "confirmed": c < tr, "neck": tr, "target": tr - (top - tr), "t1": a["time"], "t2": b["time"]})
    if len(L) >= 2:
        e, f = L[-2], L[-1]
        bot = min(e["v"], f["v"])
        pk, _ = high_between(e["i"], f["i"])
        if abs(f["v"] / e["v"] - 1) <= 0.03 and f["i"] - e["i"] >= sep and pk >= max(e["v"], f["v"]) * (1 + depth) and min_after(f["i"]) >= bot * 0.99:
            out.append({"name": "Double bottom", "bear": False, "confirmed": c > pk, "neck": pk, "target": pk + (pk - bot), "t1": e["time"], "t2": f["time"]})
    if len(H) >= 3:
        ls, hd, rs_ = H[-3], H[-2], H[-1]
        if hd["v"] > max(ls["v"], rs_["v"]) * 1.03 and abs(rs_["v"] / ls["v"] - 1) <= 0.06 and max_after(rs_["i"]) <= hd["v"]:
            n1, _ = low_between(ls["i"], hd["i"])
            n2, _ = low_between(hd["i"], rs_["i"])
            neck = (n1 + n2) / 2
            out.append({"name": "Head and shoulders", "bear": True, "confirmed": c < neck, "neck": neck, "target": neck - (hd["v"] - neck), "t1": ls["time"], "t2": rs_["time"]})
    if len(L) >= 3:
        ls2, hd2, rs2 = L[-3], L[-2], L[-1]
        if hd2["v"] < min(ls2["v"], rs2["v"]) * 0.97 and abs(rs2["v"] / ls2["v"] - 1) <= 0.06 and min_after(rs2["i"]) >= hd2["v"]:
            m1, _ = high_between(ls2["i"], hd2["i"])
            m2, _ = high_between(hd2["i"], rs2["i"])
            neck2 = (m1 + m2) / 2
            out.append({"name": "Inverse head and shoulders", "bear": False, "confirmed": c > neck2, "neck": neck2, "target": neck2 + (neck2 - hd2["v"]), "t1": ls2["time"], "t2": rs2["time"]})
    return out


def all_patterns(d):
    """the Technical tab's two pattern scans: daily (last 250 bars) and weekly (last 156 weeks)."""
    out = [dict(x, tf="Daily") for x in patterns(d, 250, 5, 10, 0.06)]
    out += [dict(x, tf="Weekly") for x in patterns(resample(d, "W"), 156, 3, 4, 0.1)]
    return out


def bollinger(d):
    cl = [x["close"] for x in d]
    n = len(cl)
    mid = sma(cl, 20)
    bw = [None] * n
    pb = None
    for i in range(19, n):
        m = mid[i]
        s = sum((cl[j] - m) ** 2 for j in range(i - 19, i + 1))
        sd = math.sqrt(s / 20)
        bw[i] = 4 * sd / m if m else None
        if i == n - 1:
            pb = (cl[i] - (m - 2 * sd)) / (4 * sd) if sd else None
    hist = [x for x in bw[-min(756, n):] if fin(x)]
    v = last(bw)
    pctl = sum(1 for x in hist if x <= v) / len(hist) if fin(v) and len(hist) > 20 else None
    return {"bw": bw, "v": v, "pctl": pctl, "pb": pb, "squeeze": fin(pctl) and pctl <= 0.1}


def wyckoff_phase(d):
    n = len(d)
    c = d[n - 1]["close"]
    cl = [x["close"] for x in d]
    m200s = sma(cl, 200) if n >= 200 else sma(cl, min(n, 50))
    m200 = last(m200s)
    x, y = last(m200s), at(m200s, 20)
    sl = x / y - 1 if fin(x) and fin(y) and y else None
    s63 = d[-min(63, n):]
    hi = max(b["high"] for b in s63)
    lo = min(b["low"] for b in s63)
    ret63 = c / cl[n - 64] - 1 if n > 63 else None
    prior = cl[n - 64] / cl[n - 127] - 1 if n > 127 else None
    A = last(atr(d, 14))
    atr_pct = A / c if A else 0.02
    ranging = (hi - lo) / lo < max(0.15, 7 * atr_pct) and fin(ret63) and abs(ret63) < 0.1
    if not ranging and fin(ret63) and ret63 > 0.08 and c > m200:
        return "Markup (Phase E of accumulation: price trending up)"
    if not ranging and fin(ret63) and ret63 < -0.08 and c < m200:
        return "Markdown (Phase E of distribution: price trending down)"
    if fin(prior) and prior < -0.15:
        return "Accumulation (a trading range after a decline)"
    if fin(prior) and prior > 0.15:
        return "Distribution (a trading range after an advance)"
    if c > m200 and fin(sl) and sl > 0:
        return "Re-accumulation (a pause inside an uptrend)"
    if c < m200 and fin(sl) and sl < 0:
        return "Redistribution (a pause inside a downtrend)"
    return "Trading range (no clear side yet)" if ranging else "Transition (no clear phase)"
