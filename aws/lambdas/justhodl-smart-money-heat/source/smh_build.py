"""Pure functions for justhodl-smart-money-heat: which bucket a fund belongs to, flows by bucket, the risk on / risk off
read, crowding (the share of 13F managers holding a security), the buying / selling / accumulating / distributing /
just-starting boards, and the Fed Z.1 flow history by year. No input or output here, so all of it is tested."""
import math
import re

GROUPS = ["Stocks", "Bonds", "Money market", "Crypto", "Gold and metals", "Commodities", "Real estate", "Currencies",
          "Multi-asset"]
SP500_FUNDS = {"SPY", "IVV", "VOO", "SPLG", "SPYM", "RSP", "SPXL", "SSO", "UPRO"}
SECTOR_ORDER = ["Information Technology", "Communication Services", "Consumer Discretionary", "Financials", "Health Care",
                "Industrials", "Energy", "Consumer Staples", "Materials", "Utilities", "Real Estate"]
INTL = re.compile(r"International|Emerging|EAFE|Developed|World|Europe|Japan|China|India|Korea|Taiwan|Brazil|ex[- ]?U\.?S|"
                  r"Global|ACWI|Asia|Pacific|Latin|Germany|Canada|Mexico|Frontier|Foreign", re.I)
CASH = re.compile(r"0-3 Month|0-1|1-3 Month|T-?Bill|Treasury Bill|Money Market|Ultra[- ]?Short|Floating Rate Treasury|"
                  r"Treasury Floating|Short Treasury|Cash|Government Money|3-Month|6 Month|1-3 Month", re.I)
CASH_TICKERS = {"SGOV", "BIL", "USFR", "TFLO", "SHV", "BILS", "XHLF", "TBIL", "CLIP", "GBIL", "IQMM", "MINT", "JPST", "PULS",
                "ICSH", "GSY", "FLOT", "JMST", "VUSB", "BOXX", "USTB", "XBIL", "OBIL", "ZTRE"}
RISK_WINDOWS = (("w1", "1 day"), ("w5", "1 week"), ("w20", "1 month"), ("w60", "3 months"))


def bucket(cls, cat, focus, name, t, lev=None, bear=None):
    """(group, bucket) for a fund, or None for a leveraged or inverse fund (shown elsewhere, never counted as flows)."""
    if lev or bear:
        return None
    cls, cat, focus, name, t = cls or "", cat or "", focus or "", name or "", (t or "").upper()
    if cls == "Equity":
        if cat == "Sector":
            if focus == "Real Estate":
                return ("Real estate", "Real estate")
            return ("Stocks", "Sector: " + (focus or "other"))
        if t in SP500_FUNDS or "S&P 500" in name:
            return ("Stocks", "S&P 500 funds")
        if INTL.search(name) or focus in ("Europe", "Asia-Pacific", "Emerging Markets"):
            return ("Stocks", "International and emerging")
        if focus in ("Small Cap", "Mid Cap", "Small & Mid Caps", "Micro Cap"):
            return ("Stocks", "US mid and small caps")
        if focus in ("High Dividend Yield", "BuyWrite", "Preferred Stock", "PutWrite"):
            return ("Stocks", "Dividend and income")
        if focus == "Theme":
            return ("Stocks", "Themes")
        if focus in ("Large Cap", "Mega Cap", "Large & Mid Caps", "Large, Mid & Small Caps", "Size and Style",
                     "Broad Equity", "Strategy"):
            return ("Stocks", "US large caps and broad market")
        return ("Stocks", "Other stock funds")
    if cls == "Fixed Income":
        if t in CASH_TICKERS or (CASH.search(name) and cat in ("U.S. Government", "Broad Debt", "Strategy", "Corporate")):
            return ("Money market", "T-bill and cash funds")
        if focus == "TIPS":
            return ("Bonds", "Inflation-protected (TIPS)")
        if focus == "Agency MBS" or "Mortgage" in name:
            return ("Bonds", "Mortgage-backed")
        if cat == "Municipals":
            return ("Bonds", "Municipal")
        if focus in ("High Yield", "Loans") or "High Yield" in name or "Senior Loan" in name:
            return ("Bonds", "High yield and loans")
        if cat == "Sovereign" or INTL.search(name):
            return ("Bonds", "International and emerging")
        if cat == "U.S. Government":
            return ("Bonds", "Treasuries")
        if cat == "Corporate":
            return ("Bonds", "Investment-grade corporate")
        return ("Bonds", "Broad bond funds")
    if cls == "Currency":
        if focus == "Cryptocurrency" or "Bitcoin" in name or "Ether" in name or "Crypto" in name:
            if "Bitcoin" in name:
                return ("Crypto", "Bitcoin")
            if "Ether" in name:
                return ("Crypto", "Ether")
            return ("Crypto", "Other crypto")
        return ("Currencies", "Currencies")
    if cls == "Commodities":
        if cat == "Precious Metals":
            if focus == "Gold":
                return ("Gold and metals", "Gold")
            if focus == "Silver":
                return ("Gold and metals", "Silver")
            return ("Gold and metals", "Platinum, palladium and baskets")
        if cat == "Industrial Metals":
            return ("Gold and metals", "Industrial metals")
        if cat == "Energy":
            return ("Commodities", "Oil, gas and energy")
        if cat == "Agriculture":
            return ("Commodities", "Farm goods")
        return ("Commodities", "Broad commodities")
    if cls == "Real Estate":
        return ("Real estate", "Real estate")
    if cls == "Multi Asset":
        if "Bitcoin" in name or focus == "Cryptocurrency":
            return ("Crypto", "Other crypto")
        return ("Multi-asset", "Multi-asset")
    return None


def _num(x):
    try:
        x = float(x)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def flows_by_bucket(etfs):
    """etfs: dicts with t, n, cls, cat, focus, lev, bear, aum, w1, w5, w20, w60. Returns rows in group order, the
    S&P 500 funds first, each with dollars and % of assets per window, and its three largest funds."""
    acc = {}
    for e in etfs:
        b = bucket(e.get("cls"), e.get("cat"), e.get("focus"), e.get("n"), e.get("t"), e.get("lev"), e.get("bear"))
        aum = _num(e.get("aum"))
        if not b or not aum or aum <= 0:
            continue
        a = acc.setdefault(b, {"group": b[0], "bucket": b[1], "aum": 0.0, "n": 0, "funds": [],
                               **{w: 0.0 for w, _ in RISK_WINDOWS}, **{w + "_n": 0 for w, _ in RISK_WINDOWS}})
        a["aum"] += aum
        a["n"] += 1
        a["funds"].append((aum, e.get("t")))
        for w, _ in RISK_WINDOWS:
            v = _num(e.get(w))
            if v is not None:
                a[w] += v
                a[w + "_n"] += 1
    rows = []
    for a in acc.values():
        row = {"group": a["group"], "bucket": a["bucket"], "n": a["n"], "aum": round(a["aum"]),
               "top": [t for _, t in sorted(a["funds"], reverse=True)[:3]]}
        for w, _ in RISK_WINDOWS:
            row[w] = round(a[w]) if a[w + "_n"] else None
            row["p" + w[1:]] = round(100.0 * a[w] / a["aum"], 3) if a[w + "_n"] else None
        rows.append(row)
    return sorted(rows, key=_bucket_key)


def _bucket_key(r):
    g = GROUPS.index(r["group"]) if r["group"] in GROUPS else 99
    b = r["bucket"]
    first = 0 if b == "S&P 500 funds" else (2 if b.startswith("Sector: ") else 1)
    sec = SECTOR_ORDER.index(b[8:]) if b.startswith("Sector: ") and b[8:] in SECTOR_ORDER else 0
    return (g, first, sec, -r["aum"])


def groups_from(rows):
    out = {}
    for r in rows:
        g = out.setdefault(r["group"], {"group": r["group"], "aum": 0, "n": 0, **{w: 0 for w, _ in RISK_WINDOWS}})
        g["aum"] += r["aum"]
        g["n"] += r["n"]
        for w, _ in RISK_WINDOWS:
            g[w] += r[w] or 0
    res = []
    for name in GROUPS:
        if name in out:
            g = out[name]
            for w, _ in RISK_WINDOWS:
                g["p" + w[1:]] = round(100.0 * g[w] / g["aum"], 3) if g["aum"] else None
            res.append(g)
    return res


def risk_read(groups, scale=1.0):
    """Risk on / risk off per window: money moving into stock funds (and high yield, crypto) against money moving into
    money market and T-bill funds, Treasuries and gold, each as % of its own assets. Score -100..100."""
    by = {g["group"]: g for g in groups}
    out = []
    for w, label in RISK_WINDOWS:
        p = "p" + w[1:]
        st = (by.get("Stocks") or {}).get(p)
        mm = (by.get("Money market") or {}).get(p)
        bd = (by.get("Bonds") or {}).get(p)
        if st is None or mm is None:
            out.append({"w": w, "label": label, "score": None, "verdict": "NO DATA"})
            continue
        safe = mm if bd is None else (mm + bd) / 2.0
        k = {"w1": 0.15, "w5": 0.5, "w20": 1.5, "w60": 3.0}[w] * scale
        score = round(100.0 * math.tanh((st - safe) / k), 1)
        verdict = "RISK ON" if score >= 25 else ("RISK OFF" if score <= -25 else "BALANCED")
        dollars = {g: (by.get(g) or {}).get(w) for g in ("Stocks", "Bonds", "Money market", "Crypto", "Gold and metals")}
        out.append({"w": w, "label": label, "score": score, "verdict": verdict, "stocks_pct": st, "bonds_pct": bd,
                     "money_pct": mm, "usd": dollars})
    return out


def pct_holding(h, filers):
    return round(100.0 * h / filers, 2) if h is not None and filers else None


def crowding(rows, filers_now, filers_prev, filers_year, year_holders, is_etf, n=150):
    """rows: institutions stock rows (t, n, sec, etf, h, hb, new, first, val, net). Returns the n most held, each with
    the share of 13F managers holding it now, the change in that share since last quarter and since a year ago (pp),
    new holders and net dollars bought."""
    pick = [r for r in rows if bool(r.get("etf")) == is_etf and (r.get("h") or 0) > 0]
    pick.sort(key=lambda r: -(r.get("h") or 0))
    out = []
    for r in pick[:n]:
        now = pct_holding(r.get("h"), filers_now)
        prev = pct_holding(r.get("hb"), filers_prev)
        yh = year_holders.get(r["t"])
        yr = pct_holding(yh, filers_year) if yh is not None else None
        out.append({"t": r["t"], "n": r.get("n"), "sec": r.get("sec"), "h": r.get("h"), "pct": now,
                    "dq": round(now - prev, 2) if now is not None and prev is not None else None,
                    "dy": round(now - yr, 2) if now is not None and yr is not None else None,
                    "new": r.get("new"), "closed": r.get("closed"), "first": r.get("first"),
                    "net": r.get("net"), "val": r.get("val")})
    return out


def year_back(quarters, period, back=4):
    """The quarter `back` quarters before `period` in a sorted list of quarter-end dates, or None."""
    qs = sorted(quarters)
    if period not in qs:
        return None
    i = qs.index(period) - back
    return qs[i] if i >= 0 else None


def _band(score):
    return "STRONG" if abs(score) >= 50 else ""


def stock_boards(stocks, inst, history, limit=60):
    """stocks: footprints rows (t, n, sec, mcap, score, prev_score, verdict, inst_net, inst_dh, d21, tape).
    inst: ticker -> institutions row. history: ticker -> list of [date, score] (oldest first) kept by this engine.
    Five boards. Accumulating / distributing need the buying or selling to have lasted: the smart money score has
    been on that side over the days this engine has kept (or the day before when it has kept none yet) and 13F
    managers moved the same way over the quarter. Just starting: the score crossed into buying lately, or 13F
    managers opened many new positions while the score turned up."""
    rows = {k: [] for k in ("buying", "selling", "accumulating", "distributing", "starting")}
    for s in stocks:
        sc = _num(s.get("score"))
        if sc is None:
            continue
        past = [v for _, v in history.get(s["t"], [])][-21:-1]
        prev = _num(s.get("prev_score"))
        if not past and prev is not None:
            past = [prev]
        held = (sum(past) / len(past)) if past else None
        i = inst.get(s["t"]) or {}
        net13 = _num(i.get("net"))
        if net13 is None:
            net13 = _num(s.get("inst_net"))
        hb, new = i.get("hb") or 0, i.get("new") or 0
        size = _num(s.get("mcap")) or _num(i.get("val")) or 0
        item = {"t": s["t"], "n": s.get("n"), "sec": s.get("sec"), "score": sc, "held": round(held, 1) if held is not None else None,
                "net13": net13, "new13": new, "size": size, "verdict": s.get("verdict"), "tape": s.get("tape")}
        if sc >= 25:
            rows["buying"].append(item)
        if sc <= -25:
            rows["selling"].append(item)
        if sc >= 25 and held is not None and held >= 20 and (net13 or 0) > 0:
            rows["accumulating"].append(item)
        if sc <= -25 and held is not None and held <= -20 and (net13 or 0) < 0:
            rows["distributing"].append(item)
        crossed = held is not None and held < 10 and sc >= 25
        surge = hb >= 20 and new >= 0.15 * hb and (i.get("h") or 0) > hb and sc > 0
        if crossed or surge:
            item = dict(item, why="score turned to buying" if crossed else "many managers opened new positions")
            rows["starting"].append(item)
    for k in rows:
        sign = -1 if k in ("selling", "distributing") else 1
        rows[k].sort(key=lambda x: (-sign * x["score"], -x["size"]))
        rows[k] = rows[k][:limit]
    return rows


def etf_boards(etfs, inst, limit=60):
    """Fund boards by group from the footprint score and creations / redemptions. Accumulating: buying with money
    coming in over a week, a month and three months; distributing the mirror; just starting: money came in over the
    last week and month after leaving over three months, with the score on the buying side."""
    rows = {k: [] for k in ("buying", "selling", "accumulating", "distributing", "starting")}
    for e in etfs:
        b = bucket(e.get("cls"), e.get("cat"), e.get("focus"), e.get("n"), e.get("t"), e.get("lev"), e.get("bear"))
        sc, aum = _num(e.get("score")), _num(e.get("aum"))
        if not b or sc is None or not aum:
            continue
        w5, w20, w60 = (_num(e.get(k)) for k in ("w5", "w20", "w60"))
        i = inst.get(e["t"]) or {}
        item = {"t": e["t"], "n": e.get("n"), "group": b[0], "bucket": b[1], "score": sc, "size": aum,
                "p20": _num(e.get("p20")), "w20": w20, "net13": _num(i.get("net")), "verdict": e.get("verdict")}
        if sc >= 25:
            rows["buying"].append(item)
        if sc <= -25:
            rows["selling"].append(item)
        if sc >= 25 and all(v is not None and v > 0 for v in (w5, w20, w60)):
            rows["accumulating"].append(item)
        if sc <= -25 and all(v is not None and v < 0 for v in (w5, w20, w60)):
            rows["distributing"].append(item)
        if sc > 0 and w5 is not None and w20 is not None and w60 is not None and w5 > 0 and w20 > 0 and w60 <= 0:
            rows["starting"].append(dict(item, why="money started coming in after three months of leaving"))
    for k in rows:
        sign = -1 if k in ("selling", "distributing") else 1
        rows[k].sort(key=lambda x: (-sign * x["score"], -x["size"]))
        rows[k] = rows[k][:limit]
    return rows


def z1_years(series, start=1996):
    """series: name -> list of (YYYY-MM-DD, value in $ millions at an annual rate, quarterly transactions) or levels.
    Builds yearly net buying (the average of the quarters, since Z.1 flows are seasonally adjusted annual rates) and
    the level at the end of each year, for money market funds, bond funds and stock funds (mutual funds and ETFs).
    Returns rows by class, each a list of {y, flow_b, level_b, pct, yoy_b} from `start`."""
    def by_year(pts, how):
        out = {}
        for d, v in pts or []:
            y = int(d[:4])
            out.setdefault(y, []).append((d, v))
        res = {}
        for y, vals in out.items():
            vals.sort()
            if how == "flow":
                avg = sum(v for _, v in vals) / len(vals)        # annual rates: the year is their average
                res[y] = avg if len(vals) == 4 else ("partial", avg, len(vals))
            else:
                res[y] = vals[-1][1]
        return res

    defs = [("Money market funds", ["mmf_flow"], ["mmf_level"]),
            ("Bond funds", ["mf_bonds_flow", "etf_bonds_flow"], ["mf_bonds_level", "etf_bonds_level"]),
            ("Stock funds", ["mf_stocks_flow", "etf_stocks_flow"], ["mf_stocks_level", "etf_stocks_level"])]
    out = []
    for name, flows, levels in defs:
        fy = [by_year(series.get(k), "flow") for k in flows if series.get(k)]
        ly = [by_year(series.get(k), "level") for k in levels if series.get(k)]
        if not fy:
            continue
        years = sorted(set().union(*[set(f) for f in fy]))
        cells, prev_flow = [], None
        for y in years:
            if y < start - 1:
                continue
            parts, partial = [], None
            for f in fy:
                v = f.get(y)
                if isinstance(v, tuple):
                    partial = v[2]
                    parts.append(v[1])
                elif v is not None:
                    parts.append(v)
            if not parts:
                continue
            flow = sum(parts)
            lev_prev = sum(l.get(y - 1) or 0 for l in ly) if ly else 0
            lev = sum(l.get(y) or 0 for l in ly) if ly else 0
            cell = {"y": y, "flow_b": round(flow / 1000.0, 1), "level_b": round(lev / 1000.0, 1) if lev else None,
                    "pct": round(100.0 * flow / lev_prev, 2) if lev_prev else None,
                    "yoy_b": round((flow - prev_flow) / 1000.0, 1) if prev_flow is not None else None}
            if partial:
                cell["quarters"] = partial
            prev_flow = flow
            if y >= start:
                cells.append(cell)
        out.append({"cls": name, "years": cells})
    tilt = _tilt(out)
    if tilt:
        out.append(tilt)
    return out


def _tilt(rows):
    """Risk tilt by year: stock fund buying minus money market and bond fund buying, as % of all three's assets."""
    by = {r["cls"]: {c["y"]: c for c in r["years"]} for r in rows}
    if not {"Money market funds", "Stock funds"} <= set(by):
        return None
    cells = []
    for y in sorted(by["Stock funds"]):
        s, m, b = by["Stock funds"].get(y), by["Money market funds"].get(y), (by.get("Bond funds") or {}).get(y)
        if not s or not m:
            continue
        tot = sum((c or {}).get("level_b") or 0 for c in (s, m, b))
        diff = s["flow_b"] - m["flow_b"] - ((b or {}).get("flow_b") or 0)
        cells.append({"y": y, "flow_b": round(diff, 1), "pct": round(100.0 * diff / tot, 2) if tot else None,
                      "verdict": "RISK ON" if diff > 0 else "RISK OFF"})
    for i, c in enumerate(cells):
        c["yoy_b"] = round(c["flow_b"] - cells[i - 1]["flow_b"], 1) if i else None
    return {"cls": "Risk tilt (stocks minus cash and bonds)", "years": cells}


def z1_quarters(series, n=16):
    """The last n quarters of net buying ($bn at an annual rate) for the three classes."""
    keys = [("Money market funds", ["mmf_flow"]), ("Bond funds", ["mf_bonds_flow", "etf_bonds_flow"]),
            ("Stock funds", ["mf_stocks_flow", "etf_stocks_flow"])]
    out = []
    for name, ks in keys:
        acc = {}
        for k in ks:
            for d, v in series.get(k) or []:
                acc[d] = acc.get(d, 0.0) + v
        pts = sorted(acc.items())[-n:]
        if pts:
            out.append({"cls": name, "q": [{"d": d, "flow_b": round(v / 1000.0, 1)} for d, v in pts]})
    return out


def monthly_changes(history):
    """N-MFP monthly money fund assets: change per month in $bn and % year over year."""
    rows = sorted(history or [], key=lambda r: r.get("month") or "")
    out = []
    by = {r["month"]: r for r in rows if r.get("month")}
    prev = None
    for r in rows:
        na = _num(r.get("net_assets_ex_feeders") or r.get("net_assets"))
        if na is None:
            continue
        m = r["month"]
        ya = by.get("%04d-%s" % (int(m[:4]) - 1, m[5:]))
        yv = _num((ya or {}).get("net_assets_ex_feeders") or (ya or {}).get("net_assets"))
        out.append({"m": m, "assets_b": round(na / 1e9, 1), "chg_b": round((na - prev) / 1e9, 1) if prev else None,
                    "yoy_pct": round(100.0 * (na / yv - 1), 2) if yv else None})
        prev = na
    return out


def keep_history(hist, day, values, days=400):
    """hist: ticker -> [[date, score]]; adds today's value once per day and keeps the last `days`."""
    for t, v in values.items():
        if v is None:
            continue
        pts = hist.setdefault(t, [])
        if pts and pts[-1][0] == day:
            pts[-1][1] = v
        else:
            pts.append([day, v])
        del pts[:-days]
    return hist
