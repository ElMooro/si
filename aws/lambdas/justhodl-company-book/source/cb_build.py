"""cb_build - a company's sales by product line and by country, its management and their pay, and coming listings.

Bloomberg-style segment and management screens (FA SEG / PGEO / MGMT / IPO) built for JustHodl, 2026-12-30, on Khalid's
"Keep adding all the features from Bloomberg that my system dont have yet". Pure functions, no I/O, no clock: the handler
passes in FMP's answers (his paid plan, personal use) and the day.

Inputs per company, as FMP gives them:
  product / geo   [{fiscalYear, period ("FY" or "Q1".."Q4"), date, reportedCurrency, data {line: sales}}]
  execs           [{title, name, yearBorn, active, ...}]
  pay             [{year, nameAndPosition, salary, bonus, stockAward, optionAward, incentivePlanCompensation,
                    allOtherCompensation, total, filingDate, link}]
Figures stay as the company reports them: lines can overlap (a company may give "Americas" and "United States"), so
shares are of the lines it gives, and the page says so.
"""
from __future__ import annotations

import re

YEARS_KEPT = 12
QUARTERS_KEPT = 12

# region buckets for the S&P 500 as a whole; first match wins (order matters: "North America" before "America")
REGIONS = [
    ("china", "Greater China", r"china|hong kong|taiwan|macau|prc\b"),
    ("japan", "Japan", r"japan"),
    ("us", "United States and Canada", r"united states|\bu\.?s\.?a?\b|\bus\b|domestic|north america|canada|americas segment$"),
    ("europe", "Europe, Middle East and Africa", r"europe|emea|united kingdom|\buk\b|germany|france|ital|spain|netherland|switzerland|ireland|nordic|middle east|africa|israel|sweden|belgium|poland"),
    ("asia", "Rest of Asia and Pacific", r"asia|pacific|apac|india|korea|australia|singapore|indonesia|malaysia|thailand|philippine|vietnam|new zealand"),
    ("latam", "Latin America", r"latin|south america|mexico|brazil|argentin|chile|colombia|western hemisphere|caribbean|central america|americas"),
]
OTHER = ("other", "Other or not split")


def num(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v else None


def region_of(name):
    s = str(name or "").strip().lower()
    not_us = re.search(r"non-?\s?u\.?s|outside|excluding u|ex-u\.?s|international|foreign", s) is not None
    for key, label, rx in REGIONS:
        if key == "us" and not_us:
            continue
        if re.search(rx, s):
            return key
    return OTHER[0]


def region_labels():
    return {k: lbl for k, lbl, _ in REGIONS} | {OTHER[0]: OTHER[1]}


def series(rows, period="FY", keep=YEARS_KEPT):
    """[{y, p, date, cur, items {line: sales}, total}] newest last, one per fiscal period (newest filing of a period wins)"""
    by = {}
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        p = str(r.get("period") or "")
        if (period == "FY") != (p == "FY"):
            continue
        items = {}
        for k, v in (r.get("data") or {}).items():
            v = num(v)
            if v is not None and k:
                items[str(k).strip()] = v
        if not items:
            continue
        key = (int(num(r.get("fiscalYear")) or 0), p)
        old = by.get(key)
        if old is None or str(r.get("date") or "") >= old["date"]:
            by[key] = {"y": key[0], "p": p, "date": str(r.get("date") or "")[:10], "cur": r.get("reportedCurrency") or "USD",
                       "items": items, "total": sum(v for v in items.values() if v > 0)}
    out = sorted(by.values(), key=lambda x: (x["date"], x["y"], x["p"]))
    return out[-keep:]


def changes(ser):
    """each line's change against the same period a year before (fiscal years: the year before; quarters: four back)"""
    out = []
    for i, row in enumerate(ser):
        prev = None
        if row["p"] == "FY":
            prev = next((x for x in ser[:i][::-1] if x["y"] == row["y"] - 1), None)
        else:
            prev = next((x for x in ser[:i][::-1] if x["y"] == row["y"] - 1 and x["p"] == row["p"]), None)
        ch = {}
        if prev:
            for k, v in row["items"].items():
                b = prev["items"].get(k)
                if b and b > 0 and v is not None:
                    ch[k] = round((v / b - 1) * 100, 1)
        out.append(ch)
    return out


def latest_shares(ser):
    if not ser:
        return []
    row = ser[-1]
    tot = row["total"] or 0
    return sorted(([k, v, round(100.0 * v / tot, 1) if tot > 0 and v > 0 else None] for k, v in row["items"].items()), key=lambda x: -(x[1] or 0))


def concentration(ser):
    """share of the biggest line in the newest fiscal year (how much rides on one product or one place)"""
    sh = latest_shares(ser)
    return sh[0][2] if sh and sh[0][2] is not None else None


def is_ceo(pos):
    s = str(pos or "").lower()
    return "chief executive" in s or re.search(r"\bceo\b", s) is not None


def pay_rows(pay):
    """the newest year's pay per person (largest total first) and the chief executive's total year by year"""
    rows = [r for r in pay or [] if isinstance(r, dict) and num(r.get("year"))]
    if not rows:
        return {"year": None, "people": [], "ceo": []}
    newest = max(int(num(r["year"])) for r in rows)
    seen, people = set(), []
    for r in sorted((x for x in rows if int(num(x["year"])) == newest), key=lambda x: -(num(x.get("total")) or 0)):
        who = str(r.get("nameAndPosition") or "").strip()
        if not who or who in seen:
            continue
        seen.add(who)
        people.append({"who": who, "salary": num(r.get("salary")), "bonus": num(r.get("bonus")), "stock": num(r.get("stockAward")),
                       "options": num(r.get("optionAward")), "incentive": num(r.get("incentivePlanCompensation")),
                       "other": num(r.get("allOtherCompensation")), "total": num(r.get("total")), "ceo": bool(is_ceo(who)),
                       "filed": str(r.get("filingDate") or "")[:10], "link": r.get("link") if str(r.get("link") or "").startswith("https://www.sec.gov/") else None})
    ceo = {}
    for r in rows:
        if is_ceo(r.get("nameAndPosition")) and num(r.get("total")):
            y = int(num(r["year"]))
            ceo[y] = max(ceo.get(y, 0), num(r["total"]))
    return {"year": newest, "people": people[:12], "ceo": sorted([y, round(v)] for y, v in ceo.items())[-YEARS_KEPT:]}


def exec_rows(execs):
    out = []
    for r in execs or []:
        if not isinstance(r, dict) or not r.get("name"):
            continue
        if r.get("active") is False:
            continue
        out.append({"name": r.get("name"), "title": r.get("title"), "born": r.get("yearBorn"), "since": r.get("titleSince")})
    return out[:20]


def company(t, name, sector, product, geo, execs, pay):
    py, gy = series(product), series(geo)
    pq = series(product, period="Q", keep=QUARTERS_KEPT)
    return {"t": t, "name": name, "sector": sector,
            "product": {"years": py, "yoy": changes(py), "quarters": pq, "qyoy": changes(pq), "now": latest_shares(py), "top_share": concentration(py)},
            "geo": {"years": gy, "yoy": changes(gy), "now": latest_shares(gy), "top_share": concentration(gy),
                    "regions": {row["y"]: regions_of(row) for row in gy}},
            "execs": exec_rows(execs), "pay": pay_rows(pay)}


def regions_of(row):
    out = {}
    for k, v in row["items"].items():
        if v and v > 0:
            r = region_of(k)
            out[r] = out.get(r, 0) + v
    return out


def index_regions(companies, min_share=0.6):
    """the S&P 500's sales by region, fiscal year by fiscal year, summed over today's members that split their sales by place
    (dollar figures as reported; companies reporting in other currencies left out). A year is shown once at least min_share of
    the most companies any year holds have reported it, so a year still being filed doesn't show a false shift. Each row's
    `same` is the change in share on a year among the companies that reported both years (the honest change)."""
    by, count, per = {}, {}, {}
    for c in companies:
        for row in (c.get("geo") or {}).get("years") or []:
            if row.get("cur") not in (None, "USD"):
                continue
            regs = regions_of(row)
            if not regs:
                continue
            y = row["y"]
            count[y] = count.get(y, 0) + 1
            per.setdefault(y, {})[c.get("t") or id(c)] = regs
            b = by.setdefault(y, {})
            for k, v in regs.items():
                b[k] = b.get(k, 0) + v
    if not count:
        return []
    need = max(count.values()) * min_share
    out = []
    for y in sorted(by):
        tot = sum(by[y].values())
        if tot <= 0 or count[y] < need:
            continue
        row = {"y": y, "n": count[y], "total": round(tot), "share": {k: round(100.0 * v / tot, 2) for k, v in sorted(by[y].items())}}
        both = [t for t in per[y] if t in per.get(y - 1, {})]
        if len(both) >= 20:
            a, b = {}, {}
            for t in both:
                for k, v in per[y][t].items():
                    a[k] = a.get(k, 0) + v
                for k, v in per[y - 1][t].items():
                    b[k] = b.get(k, 0) + v
            ta, tb = sum(a.values()), sum(b.values())
            if ta > 0 and tb > 0:
                row["same"] = {"n": len(both), "change": {k: round(100.0 * a.get(k, 0) / ta - 100.0 * b.get(k, 0) / tb, 2) for k in sorted(set(a) | set(b))}}
        out.append(row)
    return out


def ceo_pay_board(companies, n=30):
    rows = []
    for c in companies:
        ppl = (c.get("pay") or {}).get("people") or []
        ceo = next((p for p in ppl if p.get("ceo")), None)
        if ceo and ceo.get("total"):
            hist = (c.get("pay") or {}).get("ceo") or []
            prev = hist[-2][1] if len(hist) >= 2 and hist[-2][0] == (c.get("pay") or {}).get("year", 0) - 1 else None
            prev = prev if prev and prev >= 1e5 else None      # a token salary the year before makes a change meaningless
            rows.append({"t": c["t"], "name": c.get("name"), "who": ceo["who"], "year": (c.get("pay") or {}).get("year"), "total": ceo["total"],
                         "stock_share": round(100.0 * ((ceo.get("stock") or 0) + (ceo.get("options") or 0)) / ceo["total"], 1) if ceo["total"] else None,
                         "change": round((ceo["total"] / prev - 1) * 100, 1) if prev else None})
    rows.sort(key=lambda r: -r["total"])
    return rows[:n]


def ipo_rows(calendar, prospectus, today):
    """coming and recent listings: the calendar's expected and priced deals, joined with the prospectus terms where filed"""
    terms = {}
    for p in prospectus or []:
        s = str(p.get("symbol") or "").upper()
        if s and (s not in terms or str(p.get("filingDate") or "") > str(terms[s].get("filingDate") or "")):
            terms[s] = p
    out = []
    for r in calendar or []:
        s = str(r.get("symbol") or "").upper()
        d = str(r.get("date") or "")[:10]
        if not s or not d:
            continue
        p = terms.get(s) or {}
        out.append({"t": s, "date": d, "name": r.get("company"), "exchange": r.get("exchange"), "state": r.get("actions"),
                    "shares": num(r.get("shares")), "range": r.get("priceRange"), "size": num(r.get("dealSize")) or num(p.get("pricePublicTotal")),
                    "price": num(p.get("pricePublicPerShare")), "fee": num(p.get("discountsAndCommissionsPerShare")), "form": p.get("form"),
                    "link": p.get("url") if str(p.get("url") or "").startswith("https://www.sec.gov/") else None, "ahead": d >= today})
    out.sort(key=lambda x: (not x["ahead"], x["date"] if x["ahead"] else "", x["date"]), reverse=False)
    ahead = sorted([x for x in out if x["ahead"]], key=lambda x: x["date"])
    past = sorted([x for x in out if not x["ahead"]], key=lambda x: x["date"], reverse=True)
    return {"ahead": ahead[:150], "past": past[:150]}
