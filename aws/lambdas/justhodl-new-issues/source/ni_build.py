"""ni_build - new corporate bond issues of S&P 500 companies from their SEC filings (Bloomberg NIM / NI for JustHodl, 2026-12-30,
on Khalid's "Keep adding all the features from Bloomberg that my system dont have yet").

Pure functions, no I/O, no clock.
  Weekly count since 2006: S&P 500 companies outside banks and brokers that filed a free writing prospectus (form FWP, the pricing
  term sheet of a bond deal) or a debt prospectus supplement (424B2), from the SEC's full filing index banked by
  justhodl-edgar-full-index. It counts deals' paperwork, not dollars, and is shown as that.
  Recent deals (last 45 days): each term sheet's own words: amount, coupon, maturity, spread over Treasuries, ratings line.
Banks and brokers are left out because they file thousands of structured notes under the same forms.
"""
from __future__ import annotations

import html
import re
from datetime import date, timedelta

FORMS = {"FWP", "424B2"}
SKIP_SECTORS = {"Financial Services", "Financials"}
SKIP_WORDS = re.compile(r"\b(bank|bancorp|financial|capital markets|securities|holdings? (?:inc|corp)? ?trust|goldman|morgan stanley|jpmorgan|citigroup|wells fargo|charles schwab)\b", re.I)


def norm_cik(c):
    try:
        return str(int(str(c).strip()))
    except (TypeError, ValueError):
        return ""


def idx_rows(text):
    """SEC master index (master.idx, CIK|Company Name|Form Type|Date Filed|Filename), bond-deal forms only"""
    started = False
    for line in (text or "").splitlines():
        if not started:
            if line.startswith("-----"):
                started = True
            continue
        p = line.strip().split("|")
        if len(p) != 5 or p[2].strip() not in FORMS:
            continue
        yield {"cik": norm_cik(p[0]), "company": p[1].strip(), "form": p[2].strip(), "date": p[3].strip(), "path": p[4].strip()}


def json_rows(doc):
    for f in (doc or {}).get("filings") or []:
        if (f.get("form") or "").strip() in FORMS:
            yield {"cik": norm_cik(f.get("cik")), "company": f.get("company") or "", "form": f["form"].strip(),
                   "date": (f.get("date") or "").strip(), "path": (f.get("path") or "").strip()}


def quarter_part(rows, keep_from=None):
    """one quarter's (or one day's) bond-deal filings -> {"w": {cik: {week: n}}, "recent": [FWP rows on or after keep_from], "last": newest date}"""
    w, recent, last = {}, [], ""
    for r in rows:
        c, d = r["cik"], r["date"]
        if not c or len(d) != 10:
            continue
        if d > last:
            last = d
        k = week_of(d)
        cw = w.setdefault(c, {})
        cw[k] = cw.get(k, 0) + 1
        if keep_from and d >= keep_from and r["form"] == "FWP":
            recent.append(r)
    return {"w": w, "recent": recent, "last": last}


def days_after(last, today):
    """weekdays after the newest banked filing date up to today, for SEC's daily index"""
    out = []
    if not last:
        return out
    d = date.fromisoformat(last) + timedelta(days=1)
    while d <= today:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out[-40:]


def merged_weeks(parts, ciks, since="2006-01-02"):
    by, cos = {}, {}
    for p in parts:
        for c, ws in (p.get("w") or {}).items():
            if c not in ciks:
                continue
            for k, n in ws.items():
                if k < since:
                    continue
                by[k] = by.get(k, 0) + n
                cos.setdefault(k, set()).add(c)
    return [[k, by[k], len(cos[k])] for k in sorted(by)]


def sector_weeks(parts, info, weeks_back, today):
    """last weeks_back weeks: {sector: [n per week, oldest first]}, weeks list"""
    start = date.fromisoformat(week_of(today.isoformat())) - timedelta(weeks=weeks_back - 1)
    weeks = [(start + timedelta(weeks=i)).isoformat() for i in range(weeks_back)]
    pos = {k: i for i, k in enumerate(weeks)}
    out = {}
    for p in parts:
        for c, ws in (p.get("w") or {}).items():
            if c not in info:
                continue
            sec = info[c][2] or "Other"
            for k, n in ws.items():
                if k in pos:
                    out.setdefault(sec, [0] * weeks_back)[pos[k]] += n
    return out, weeks


def top_issuers(parts, info, today, days=365):
    cut = week_of((today - timedelta(days=days)).isoformat())
    tot = {}
    for p in parts:
        for c, ws in (p.get("w") or {}).items():
            if c in info:
                n = sum(v for k, v in ws.items() if k >= cut)
                if n:
                    tot[c] = tot.get(c, 0) + n
    rows = [[info[c][0], info[c][1], info[c][2], n] for c, n in tot.items()]
    rows.sort(key=lambda r: (-r[3], r[0] or ""))
    return rows


def week_of(day):
    d = date.fromisoformat(day)
    return (d - timedelta(days=d.weekday())).isoformat()


def yearly(week_rows, today):
    """[year, filings, change on the year before %, partial]; the running year is compared with the same weeks of the year before"""
    by = {}
    for w, n, c in week_rows:
        by.setdefault(int(w[:4]), []).append((w[5:], n))
    out = []
    for y in sorted(by):
        n = sum(v for _, v in by[y])
        part = y == today.year
        if part:
            cut = today.isoformat()[5:]
            prev = sum(v for md, v in by.get(y - 1, []) if md <= cut)
        else:
            prev = sum(v for _, v in by.get(y - 1, []))
        out.append([y, n, round(100.0 * (n / prev - 1), 1) if prev and (y - 1) in by else None, part])
    return out


MONEY = re.compile(r"(?:US)?\$\s?([\d,]{5,}(?:\.\d+)?)\s*(million|billion)?", re.I)
MONEY_WORD = re.compile(r"\$\s?([\d.]+)\s*(million|billion)", re.I)
COUPON = re.compile(r"(\d{1,2}\.\d{2,3})\s?%\s+(?:fixed[- ]rate\s+)?(?:senior\s+|subordinated\s+|secured\s+)*(?:unsecured\s+)?notes", re.I)
DUE = re.compile(r"notes\s+due\s+(\d{4})", re.I)
MATURITY = re.compile(r"maturity(?:\s+date)?\s*[:\-]\s*([A-Z][a-z]+ \d{1,2}, (\d{4}))")
SPREAD = re.compile(r"(?:T\s?\+\s?|\+\s?)(\d{1,3})\s?(?:bps|basis points)", re.I)
SPREAD2 = re.compile(r"(?:re-?offer\s+)?spread to (?:the\s+)?benchmark(?: treasury)?\s*[:\-]?\s*(?:T\s?)?\+\s?(\d{1,3})", re.I)
YIELD = re.compile(r"(?:re-?offer\s+)?yield(?:\s+to\s+maturity)?\s*[:\-]\s*(\d{1,2}\.\d{2,3})\s?%", re.I)
RATINGS = re.compile(r"(?:expected\s+)?ratings?\s*(?:\([^)]{0,40}\))?\s*\**\s*[:\-]\s*([A-Za-z0-9+\-/ ,]{3,40})", re.I)
GRADE = re.compile(r"(?<![A-Za-z])(Aaa|Aa[123]|Baa[123]|Ba[123]|Caa[123]|A[123]|B[123]|AAA|AA[+-]?|BBB[+-]?|BB[+-]?|CCC[+-]?|A[+-]?|B[+-]?)(?![A-Za-z0-9])")


CALL_WORDS = re.compile(r"make[- ]whole|redemption|redeem|call", re.I)


def spread_of(text):
    """the new notes' spread over the benchmark Treasury; a 'T+10 bps' inside a make-whole call clause is not the pricing spread"""
    m = SPREAD2.search(text)
    if m:
        return int(m.group(1))
    for m in SPREAD.finditer(text):
        if not CALL_WORDS.search(text[max(0, m.start() - 45):m.start()]):
            return int(m.group(1))
    return None


def ratings_of(text):
    """the grades on a term sheet's ratings line, e.g. 'A2 / A / A+'; None when the sheet gives none"""
    m = RATINGS.search(text)
    if not m:
        return None
    grades = GRADE.findall(text[m.start(1):m.start(1) + 60])
    return " / ".join(grades[:3]) if grades else None


FLOAT = re.compile(r"floating[- ]rate\s+(?:senior\s+)?notes", re.I)


def amount_of(text):
    best = None
    for m in MONEY_WORD.finditer(text[:20000]):
        v = float(m.group(1)) * (1e9 if m.group(2).lower() == "billion" else 1e6)
        if v >= 5e7 and (best is None or v > best):
            best = v
    if best:
        return best
    for m in MONEY.finditer(text[:20000]):
        try:
            v = float(m.group(1).replace(",", ""))
        except ValueError:
            continue
        if m.group(2):
            v *= 1e9 if m.group(2).lower() == "billion" else 1e6
        if 5e7 <= v <= 5e10 and (best is None or v > best):
            best = v
    return best


def term_sheet(text):
    """the deal in a term sheet's own words; tranches when one sheet holds several notes"""
    t = re.sub(r"<[^>]+>", " ", text or "")
    t = html.unescape(t).replace("\xa0", " ")
    t = re.sub(r"\s+", " ", t)
    if not re.search(r"notes|debentures", t, re.I):
        return None
    head = t[:30000]
    coupons = [(c, d) for c, d in re.findall(r"(\d{1,2}\.\d{2,3})\s?%\s+(?:\w+\s+){0,3}notes\s+due\s+(\d{4})", head, re.I)]
    tranches = []
    seen = set()
    for c, d in coupons:
        if (c, d) in seen:
            continue
        seen.add((c, d))
        tranches.append({"coupon": float(c), "due": int(d)})
    out = {"amount": amount_of(head), "tranches": tranches[:8], "floating": bool(FLOAT.search(head))}
    out["spread_bp"] = spread_of(head)
    m = YIELD.search(head)
    out["yield"] = float(m.group(1)) if m else None
    out["ratings"] = ratings_of(head)
    if not tranches and not out["amount"]:
        return None
    return out


def is_bond_issuer(name, sector):
    if sector in SKIP_SECTORS:
        return False
    return not SKIP_WORDS.search(name or "")


def deal_rows(filings, parsed, info):
    """filings [{cik, form, date, path}] + parsed {path: term sheet} -> rows newest first"""
    out = []
    for f in filings:
        p = parsed.get(f["path"])
        if not p:
            continue
        t, nm, sec = info.get(f["cik"], (None, f.get("company"), None))
        out.append({"date": f["date"], "t": t, "name": nm or f.get("company"), "sector": sec, "form": f["form"],
                    "amount": p.get("amount"), "tranches": p.get("tranches"), "spread_bp": p.get("spread_bp"), "yield": p.get("yield"),
                    "ratings": p.get("ratings"), "floating": p.get("floating"),
                    "link": "https://www.sec.gov/Archives/" + f["path"].lstrip("/") if f.get("path") else None})
    out.sort(key=lambda r: (r["date"], r.get("amount") or 0), reverse=True)
    return out


def summary(deals, week_rows, today):
    d30 = (today - timedelta(days=30)).isoformat()
    recent = [d for d in deals if d["date"] >= d30]
    amt = sum(d["amount"] or 0 for d in recent)
    spreads = sorted(d["spread_bp"] for d in recent if d.get("spread_bp") is not None)
    last = week_rows[-1] if week_rows else None
    same_weeks = [r for r in week_rows if r[0][5:7] == (last[0][5:7] if last else "")]
    return {"deals_30d": len(recent), "amount_30d": round(amt) if amt else None, "median_spread_30d": spreads[len(spreads) // 2] if spreads else None,
            "last_week": last, "weeks": len(week_rows),
            "avg_same_month": round(sum(r[1] for r in same_weeks[:-1]) / max(1, len(same_weeks) - 1), 1) if same_weeks else None}
