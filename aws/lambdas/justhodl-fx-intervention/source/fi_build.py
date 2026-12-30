"""Pure building blocks of the yen intervention book: Japan Ministry of Finance intervention records -> days, episodes, what the
dollar-yen rate did after. No network here."""
from __future__ import annotations

import csv
import io
from datetime import date, timedelta

MON = {m: i for i, m in enumerate(["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"], 1)}
GAP_DAYS = 30            # interventions this close together in the same direction make one episode
HORIZONS = (("1w", 7), ("1m", 30), ("3m", 91), ("6m", 182))
SPLIT = "2009-01-01"


def parse(text):
    """MOF CSV text -> [{d, oz: amount in 100 million yen, bn: billion yen, pair, yen: 'bought'|'sold'|None}] in date order"""
    out, y, m = [], None, None
    for row in csv.reader(io.StringIO(text)):
        row = (row + [""] * 10)[:10]
        ys, ms, ds, amt, pair = row[3].strip(), row[4].strip(), row[5].strip(), row[6].strip(), row[8].strip()
        if ys and not ys.isdigit():                 # a quarter's total line
            continue
        if ys.isdigit():
            y = int(ys)
        if ms in MON:
            m = MON[ms]
        if not ds.isdigit() or y is None or m is None or not pair:
            continue
        try:
            a = float(amt.replace(",", ""))
        except ValueError:
            continue
        low = pair.lower()
        yen = "bought" if "japanese yen (bought)" in low else ("sold" if "japanese yen (sold)" in low else None)
        out.append({"d": date(y, m, int(ds)).isoformat(), "amt": a, "bn": round(a / 10.0, 1), "pair": pair, "yen": yen})
    out.sort(key=lambda r: r["d"])
    return out


def episodes(days):
    """group days of the same direction within GAP_DAYS of the last into episodes"""
    eps = []
    for r in days:
        key = r["yen"] or r["pair"]
        if eps and eps[-1]["key"] == key and (date.fromisoformat(r["d"]) - date.fromisoformat(eps[-1]["end"])).days <= GAP_DAYS:
            e = eps[-1]
            e["end"] = r["d"]
            e["days"] += 1
            e["bn"] = round(e["bn"] + r["bn"], 1)
        else:
            eps.append({"key": key, "start": r["d"], "end": r["d"], "days": 1, "bn": r["bn"], "yen": r["yen"], "pair": r["pair"]})
    return eps


def rate_on(rates, d, before=True):
    """dollar-yen on day d, else the nearest earlier (before=True) or later trading day within a week"""
    t = date.fromisoformat(d)
    for k in range(8):
        x = (t - timedelta(days=k) if before else t + timedelta(days=k)).isoformat()
        if x in rates:
            return rates[x]
    return None


def after(rates, e, last_day):
    """the rate the day before the first intervention, and its change (%) after each horizon from the last one"""
    p0 = rate_on(rates, (date.fromisoformat(e["start"]) - timedelta(days=1)).isoformat())
    pe = rate_on(rates, e["end"])
    out = {"before": p0, "on_end": pe}
    for name, n in HORIZONS:
        d = (date.fromisoformat(e["end"]) + timedelta(days=n)).isoformat()
        p = rate_on(rates, d) if d <= last_day else None
        out[name] = round((p / p0 - 1) * 100, 2) if p and p0 else None
    return out


def worked(e):
    """yen bought means pushing dollar-yen down; yen sold, up. True when the rate moved that way over 3 months"""
    x = e.get("chg", {}).get("3m")
    if x is None or e["yen"] is None:
        return None
    return x < 0 if e["yen"] == "bought" else x > 0


def test(eps, rates):
    """share of yen-buying and yen-selling episodes where the rate moved the intended way after 3 months, against any day"""
    days = sorted(rates)
    base = []
    for i in range(0, len(days) - 70, 5):
        p0 = rates[days[i]]
        d3 = (date.fromisoformat(days[i]) + timedelta(days=91)).isoformat()
        p3 = rate_on(rates, d3)
        if p3:
            base.append((days[i], p3 / p0 - 1))
    out = {}
    for side in ("bought", "sold"):
        for name, lo, hi in (("early", "1991-01-01", SPLIT), ("late", SPLIT, "2100-01-01")):
            sel = [e for e in eps if e["yen"] == side and lo <= e["start"] < hi and worked(e) is not None]
            b = [x for d, x in base if lo <= d < hi]
            share_any = round(100.0 * sum(1 for x in b if (x < 0 if side == "bought" else x > 0)) / len(b)) if b else None
            out["%s_%s" % (side, name)] = {"n": len(sel), "worked": sum(1 for e in sel if worked(e)), "share": round(100.0 * sum(1 for e in sel if worked(e)) / len(sel)) if sel else None,
                                           "any_day": share_any}
    return out


def yearly(days):
    by = {}
    for r in days:
        y = int(r["d"][:4])
        row = by.setdefault(y, {"y": y, "bought": 0.0, "sold": 0.0, "other": 0.0, "days": 0})
        row["bought" if r["yen"] == "bought" else "sold" if r["yen"] == "sold" else "other"] += r["bn"]
        row["days"] += 1
    return [dict(v, bought=round(v["bought"], 1), sold=round(v["sold"], 1), other=round(v["other"], 1)) for _, v in sorted(by.items())]


def read_line(last, now_rate, last_rate, today):
    if not last:
        return ""
    s = "Japan last stepped into the currency market on %s, %s yen with %s billion yen." % (
        last["end"], "buying" if last["yen"] == "bought" else "selling", "{:,.0f}".format(last["bn"]))
    if now_rate and last_rate:
        s += " The dollar buys %.2f yen now against %.2f then." % (now_rate, last_rate)
    return s


def build(days, rates, today):
    eps = episodes(days)
    last_day = max(rates) if rates else today.isoformat()
    for e in eps:
        e["chg"] = after(rates, e, last_day)
        e["worked"] = worked(e)
        del e["key"]
    last = eps[-1] if eps else None
    now_rate = rates[last_day] if rates else None
    line = []
    ks = sorted(rates)
    for i, k in enumerate(ks):           # weekly closes since 1990 keep the page light
        if k >= "1990-01-01" and (i == len(ks) - 1 or date.fromisoformat(ks[i + 1]).isocalendar()[1] != date.fromisoformat(k).isocalendar()[1]):
            line.append([k, rates[k]])
    return {"today": today.isoformat(), "rate_day": last_day, "rate": now_rate, "days": days, "episodes": eps, "years": yearly(days),
            "test": test(eps, rates), "last": last, "line": line, "read": read_line(last, now_rate, (last or {}).get("chg", {}).get("on_end"), today),
            "totals": {"days": len(days), "episodes": len(eps), "bought_bn": round(sum(r["bn"] for r in days if r["yen"] == "bought"), 1),
                       "sold_bn": round(sum(r["bn"] for r in days if r["yen"] == "sold"), 1)},
            "rules": {"gap_days": GAP_DAYS, "split": SPLIT}}
