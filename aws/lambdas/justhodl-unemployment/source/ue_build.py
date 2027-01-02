"""ue_build - turns the raw series into the published readings: US measures, states, every country, the map layers.

Nothing is filled in or modelled except the published rates themselves; a series a source stops answering is listed
as missing. Changes are always within the same series (a month against the same month a year earlier, a quarter
against the same quarter, a year against the year before), so sources with different methods are never mixed in one
change.
"""
VERSION = "1.0.0"
SAHM_ALERT = 0.50     # 3 month average this far above its low of the prior 12 months has marked US recessions
SAHM_WATCH = 0.30


def mi(p):
    return int(p[:4]) * 12 + int(p[5:7]) - 1


def ms(i):
    return "%04d-%02d" % (i // 12, i % 12 + 1)


def rnd(v, n=2):
    return None if v is None else round(v, n)


def freq_of(period):
    p = str(period)
    if len(p) == 4:
        return "A"
    if "Q" in p:
        return "Q"
    if len(p) == 10:
        return "W"
    return "M"


def sahm_gap(pts):
    """Sahm-style gap: latest 3 month average minus the lowest 3 month average of the prior 12 months."""
    m = {mi(p): v for p, v in pts}
    if not m:
        return None
    last = max(m)

    def avg3(i):
        # one missing month in a window (October 2025 was never published in the US) averages the other two
        vals = [m.get(i - k) for k in range(3)]
        vals = [v for v in vals if v is not None]
        return None if len(vals) < 2 else sum(vals) / float(len(vals))
    now = avg3(last)
    prior = [avg3(last - k) for k in range(1, 13)]
    prior = [v for v in prior if v is not None]
    if now is None or len(prior) < 9:
        return None
    return now - min(prior)


def stats(pts):
    """Latest reading and its changes, for any frequency, from one series."""
    if not pts:
        return None
    period, v = pts[-1]
    f = freq_of(period)
    d = dict(pts)
    out = {"period": period, "freq": f, "value": rnd(v, 2), "first": pts[0][0]}
    if f == "M":
        i = mi(period)
        prev, yago = d.get(ms(i - 1)), d.get(ms(i - 12))
        if yago is None and d.get(ms(i - 13)) is not None and d.get(ms(i - 11)) is not None:
            # the year-ago month was never published (US October 2025): compare with the two months either side
            yago = (d[ms(i - 13)] + d[ms(i - 11)]) / 2.0
            out["yago_note"] = "%s was never published; compared with the average of the months either side" % ms(i - 12)
        out["chg_1"] = rnd(v - prev, 2) if prev is not None else None
        out["chg_12m"] = rnd(v - yago, 2) if yago is not None else None
        tail = [d[ms(j)] for j in range(i - 119, i + 1) if ms(j) in d]
        g = sahm_gap(pts)
        out["sahm_gap"] = rnd(g, 2)
    elif f == "Q":
        y, q = int(period[:4]), int(period[-1])
        prev = d.get("%d-Q%d" % (y, q - 1) if q > 1 else "%d-Q4" % (y - 1))
        yago = d.get("%d-Q%d" % (y - 1, q))
        out["chg_1"] = rnd(v - prev, 2) if prev is not None else None
        out["chg_12m"] = rnd(v - yago, 2) if yago is not None else None
        tail = [x for p, x in pts[-40:]]
    else:
        prev = d.get(str(int(period) - 1))
        out["chg_1"] = out["chg_12m"] = rnd(v - prev, 2) if prev is not None else None
        tail = [x for p, x in pts[-10:]]
    if tail:
        out["low_10y"], out["high_10y"] = rnd(min(tail), 2), rnd(max(tail), 2)
    return out


def weekly_stats(pts):
    if not pts:
        return None
    date, v = pts[-1]
    vals = [x for _, x in pts]
    out = {"date": date, "value": rnd(v, 2)}
    if len(vals) >= 4:
        out["avg4"] = rnd(sum(vals[-4:]) / 4.0, 1)
    if len(vals) >= 56:
        a_now = sum(vals[-4:]) / 4.0
        a_then = sum(vals[-56:-52]) / 4.0
        out["yoy_pct"] = rnd((a_now / a_then - 1) * 100, 1) if a_then else None
    year = vals[-52:]
    out["low_52w"], out["high_52w"] = rnd(min(year), 2), rnd(max(year), 2)
    return out


def trend_word(st, good="down"):
    """Plain direction of a rate: rising, falling or steady, judged on the year and the Sahm-style gap."""
    if not st:
        return None
    g, c = st.get("sahm_gap"), st.get("chg_12m")
    if g is not None and g >= SAHM_ALERT:
        return "Rising fast"
    if c is None:
        return None
    if c >= 0.3 or (g is not None and g >= SAHM_WATCH):
        return "Rising"
    if c <= -0.3:
        return "Falling"
    return "Steady"


STALE_MONTHS = 24     # a reading older than this is shown on the map with its date but left out of the rankings


def age_of(period, now_month):
    f = freq_of(period)
    if f == "M":
        return now_month - mi(period)
    if f == "Q":
        y, q = int(period[:4]), int(period[-1])
        return now_month - (y * 12 + q * 3 - 1)
    return now_month - (int(period) * 12 + 11)


def pick_country(iso, cands, now_month):
    """Which source stands for a country. A fresh source (monthly within 6 months, quarterly within 9, yearly within
    24) always beats a stale one; among fresh sources monthly beats quarterly beats yearly, then the newest; with no
    fresh source the newest reading wins whatever its frequency. cands: [(source key, label, pts)] in preference
    order."""
    limit = {"M": 6, "Q": 9, "A": 24}
    best = None
    for order, (src, label, pts) in enumerate(cands):
        if not pts:
            continue
        p = pts[-1][0]
        f = freq_of(p)
        age = age_of(p, now_month)
        fresh = age <= limit[f]
        key = (0, {"M": 0, "Q": 1, "A": 2}[f], age, order) if fresh else (1, age, {"M": 0, "Q": 1, "A": 2}[f], order)
        if best is None or key < best[0]:
            best = (key, src, label, pts, age)
    if best is None:
        return None
    return {"src": best[1], "label": best[2], "pts": best[3], "age_months": best[4],
            "stale": best[4] > STALE_MONTHS}
