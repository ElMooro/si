"""Drug approvals (pure): the FDA's Drugs@FDA file (every approved application of the Center for Drug Evaluation and Research, with
each submission's kind, class and date) turned into new medicines a year since the 1980s, new uses, generics, and the S&P 500 drug
makers' records."""
from __future__ import annotations

from datetime import date, timedelta
import re

FIRST_YEAR = 1985
# sponsors as the FDA writes them, and the S&P 500 company that owns them today (bought companies kept with their buyer)
SPONSORS = [("PFIZER", "PFE"), ("WYETH", "PFE"), ("HOSPIRA", "PFE"), ("PHARMACIA", "PFE"), ("SEAGEN", "PFE"), ("ARENA PHARMS", "PFE"),
            ("LILLY", "LLY"), ("ELI LILLY", "LLY"), ("MERCK KGAA", ""), ("MERCK SHARP", "MRK"), ("MERCK", "MRK"), ("SCHERING AG", ""),
            ("SCHERING", "MRK"),
            ("ABBVIE", "ABBV"), ("ALLERGAN", "ABBV"), ("ABBOTT", "ABT"), ("BRISTOL", "BMY"), ("CELGENE", "BMY"), ("JANSSEN", "JNJ"),
            ("JOHNSON AND JOHNSON", "JNJ"), ("JOHNSON & JOHNSON", "JNJ"), ("MCNEIL", "JNJ"), ("AMGEN", "AMGN"), ("GILEAD", "GILD"),
            ("REGENERON", "REGN"), ("VERTEX", "VRTX"), ("BIOGEN", "BIIB"), ("MODERNA", "MRNA"), ("INCYTE", "INCY"), ("BAXTER", "BAX"),
            ("MYLAN", "VTRS"), ("VIATRIS", "VTRS"), ("UPJOHN", "VTRS"), ("ALEXION", ""), ("ASTRAZENECA", ""), ("NOVARTIS", "")]
NAMES = {"PFE": "Pfizer", "LLY": "Eli Lilly", "MRK": "Merck", "ABBV": "AbbVie", "ABT": "Abbott", "BMY": "Bristol-Myers Squibb",
         "JNJ": "Johnson & Johnson", "AMGN": "Amgen", "GILD": "Gilead", "REGN": "Regeneron", "VRTX": "Vertex", "BIIB": "Biogen",
         "MRNA": "Moderna", "INCY": "Incyte", "BAX": "Baxter", "VTRS": "Viatris"}


def ymd(s):
    s = str(s or "")
    if len(s) != 8 or not s.isdigit():
        return None
    try:
        return date(int(s[:4]), int(s[4:6]), int(s[6:]))
    except ValueError:
        return None


def ticker_of(sponsor, members):
    s = re.sub(r"[^A-Z0-9& ]", " ", str(sponsor or "").upper()).strip()
    for word, tk in SPONSORS:
        if s.startswith(word):
            return tk if tk and (tk in members or len(members) < 400) else ""
    return ""


def kind_of(app_no, sub):
    """novel (a new molecule or a new biologic), new_use (efficacy supplement), generic (first approval of an ANDA), other"""
    t = str(sub.get("submission_type") or "").upper()
    c = str(sub.get("submission_class_code") or "").upper()
    pre = str(app_no or "")[:3].upper()
    if str(sub.get("submission_status") or "").upper() != "AP":
        return None
    if t == "ORIG":
        if pre == "NDA" and c.startswith("TYPE 1"):
            return "novel"
        if pre == "BLA" and c != "BIOSIMILAR":
            return "novel"
        if pre == "BLA":
            return "biosimilar"
        if pre == "AND":
            return "generic"
        return "other"
    if t == "SUPPL" and c == "EFFICACY":
        return "new_use"
    return None


def base_name(ingredient):
    """the molecule a product carries, without a biologic's four-letter suffix or an added hyaluronidase ("denosumab-bcfi" -> "denosumab")"""
    s = str(ingredient or "").lower().split(",")[0]
    s = re.sub(r"\s+and\s+hyaluronidase.*$", "", s).strip()
    s = re.sub(r"-[a-z]{4}$", "", s)
    s = re.sub(r"\s+(hydrochloride|hcl|sodium|potassium|calcium|mesylate|maleate|malate|tartrate|fumarate|succinate|citrate|sulfate|phosphate|acetate|besylate|tosylate|bromide|chloride)$", "", s)
    return s.strip()


def first_seen(apps):
    """{molecule: (first approval date, sponsor)} over every original approval of a new drug or biologic application"""
    out = {}
    for a in apps:
        if str(a.get("application_number") or "")[:3].upper() not in ("NDA", "BLA"):
            continue
        prods = a.get("products") or []
        names = [i.get("name") for p in prods for i in (p.get("active_ingredients") or []) if i.get("name")] or (a.get("openfda") or {}).get("generic_name") or []
        for s in a.get("submissions") or []:
            if str(s.get("submission_type")).upper() == "ORIG" and str(s.get("submission_status")).upper() == "AP":
                d = ymd(s.get("submission_status_date"))
                for n in names[:1]:
                    b = base_name(n)
                    if b and d and (b not in out or d < out[b][0]):
                        out[b] = (d, str(a.get("sponsor_name") or "").upper())
    return out


def events(apps, members):
    """[{date, kind, app, sponsor, ticker, brand, ingredient, cls, priority}] for every approval that matters, oldest first. A biologic
    whose molecule was approved before is not a new medicine: a copy by another company counts as a biosimilar (the FDA's file does
    not always class them so), the same company's new form as neither."""
    seen = first_seen(apps)
    out = []
    for a in apps:
        app_no = a.get("application_number")
        prods = a.get("products") or []
        brand = next((p.get("brand_name") for p in prods if p.get("brand_name")), "") or ""
        ingr = sorted({(i.get("name") or "").title() for p in prods for i in (p.get("active_ingredients") or []) if i.get("name")})
        of = a.get("openfda") or {}
        cls = (of.get("pharm_class_epc") or [""])[0].replace(" [EPC]", "")
        if not ingr:
            ingr = [(of.get("generic_name") or [""])[0].title()]
        tk = ticker_of(a.get("sponsor_name"), members)
        names = [i.get("name") for p in prods for i in (p.get("active_ingredients") or []) if i.get("name")] or of.get("generic_name") or []
        base = base_name(names[0]) if names else ""
        for s in a.get("submissions") or []:
            k = kind_of(app_no, s)
            d = ymd(s.get("submission_status_date"))
            if not k or not d:
                continue
            if k == "novel" and base in seen and seen[base][0] < d:          # the molecule was approved before: not new
                is_bla = str(app_no or "").upper().startswith("BLA")
                k = "biosimilar" if is_bla and seen[base][1] != str(a.get("sponsor_name") or "").upper() else "other"
            if k == "other":
                continue
            out.append({"date": d.isoformat(), "kind": k, "app": app_no, "sponsor": (a.get("sponsor_name") or "").title(), "ticker": tk,
                        "brand": brand.title(), "ingredient": ", ".join(x for x in ingr if x)[:120], "cls": cls,
                        "priority": str(s.get("review_priority") or "").upper() == "PRIORITY"})
    out.sort(key=lambda e: (e["date"], e["app"]))
    return out


def years(evs, today):
    """[[year, novel, novel biologics, priority share of novel %, new uses, generics, biosimilars, novel change on the year]]"""
    agg = {}
    for e in evs:
        y = int(e["date"][:4])
        if y < FIRST_YEAR or y > today.year:
            continue
        r = agg.setdefault(y, {"novel": 0, "bla": 0, "prio": 0, "new_use": 0, "generic": 0, "biosimilar": 0})
        if e["kind"] == "novel":
            r["novel"] += 1
            r["bla"] += e["app"].startswith("BLA")
            r["prio"] += e["priority"]
        elif e["kind"] in r:
            r[e["kind"]] += 1
    rows, prev = [], None
    for y in range(FIRST_YEAR, today.year + 1):
        r = agg.get(y, {"novel": 0, "bla": 0, "prio": 0, "new_use": 0, "generic": 0, "biosimilar": 0})
        rows.append([y, r["novel"], r["bla"], round(100.0 * r["prio"] / r["novel"], 1) if r["novel"] else None, r["new_use"], r["generic"],
                     r["biosimilar"], None if prev is None else r["novel"] - prev])
        prev = r["novel"]
    return rows


def to_date(evs, today, kind="novel"):
    """(this year so far, last year to the same day)"""
    md = today.strftime("%m-%d")
    a = sum(1 for e in evs if e["kind"] == kind and e["date"][:4] == str(today.year) and e["date"][5:] <= md)
    b = sum(1 for e in evs if e["kind"] == kind and e["date"][:4] == str(today.year - 1) and e["date"][5:] <= md)
    return a, b


def companies(evs, today, members):
    """S&P 500 drug makers: novel approvals in the last 12 months, last 5 years, since 2000, new uses in 12 months; most recent first"""
    y1, y5 = (today - timedelta(days=365)).isoformat(), date(today.year - 5, today.month, min(today.day, 28)).isoformat()
    agg = {}
    for e in evs:
        if not e["ticker"]:
            continue
        r = agg.setdefault(e["ticker"], {"t": e["ticker"], "n": NAMES.get(e["ticker"], e["ticker"]), "novel_1y": 0, "novel_5y": 0, "novel_2000": 0,
                                         "uses_1y": 0, "generic_1y": 0, "last_novel": None, "last_brand": ""})
        if e["kind"] == "novel":
            r["novel_1y"] += e["date"] >= y1
            r["novel_5y"] += e["date"] >= y5
            r["novel_2000"] += e["date"] >= "2000-01-01"
            if not r["last_novel"] or e["date"] >= r["last_novel"]:
                r["last_novel"], r["last_brand"] = e["date"], e["brand"]
        elif e["kind"] == "new_use":
            r["uses_1y"] += e["date"] >= y1
        elif e["kind"] == "generic":
            r["generic_1y"] += e["date"] >= y1
    rows = [r for r in agg.values() if r["t"] in members or len(members) < 400]
    rows.sort(key=lambda r: (-(r["novel_1y"] * 3 + r["uses_1y"]), -r["novel_5y"], r["t"]))
    return rows


def recent(evs, today, days=120):
    """novel approvals and S&P 500 companies' new uses in the last days, newest first"""
    since = (today - timedelta(days=days)).isoformat()
    out = [[e["date"], e["kind"], e["brand"], e["ingredient"], e["sponsor"], e["ticker"], e["cls"], e["priority"], e["app"]]
           for e in evs if e["date"] >= since and (e["kind"] in ("novel", "biosimilar") or (e["kind"] == "new_use" and e["ticker"]))]
    out.sort(key=lambda r: (r[0], r[8]), reverse=True)
    return out


def months(evs, today, n=36):
    """[[YYYY-MM, novel, new uses, generics]] for the last n months"""
    keys = []
    y, m = today.year, today.month
    for _ in range(n):
        keys.append("%04d-%02d" % (y, m))
        y, m = (y, m - 1) if m > 1 else (y - 1, 12)
    keys.reverse()
    agg = {k: [k, 0, 0, 0] for k in keys}
    col = {"novel": 1, "new_use": 2, "generic": 3}
    for e in evs:
        k = e["date"][:7]
        if k in agg and e["kind"] in col:
            agg[k][col[e["kind"]]] += 1
    return [agg[k] for k in keys]


def classes(evs, today, years_back=5):
    """kinds of new medicines (FDA's established pharmacologic class) over the last years, largest first"""
    since = "%d" % (today.year - years_back + 1)
    agg = {}
    for e in evs:
        if e["kind"] == "novel" and e["date"][:4] >= since and e["cls"]:
            agg[e["cls"]] = agg.get(e["cls"], 0) + 1
    return sorted(agg.items(), key=lambda kv: (-kv[1], kv[0]))[:25]


def read_line(doc):
    ytd, last = doc.get("ytd") or (0, 0)
    ys = doc.get("years") or []
    if not ys:
        return "No approvals read yet."
    year = ys[-1][0]
    best = max(ys[:-1], key=lambda r: r[1]) if len(ys) > 1 else ys[-1]
    bits = ["The FDA approved %d new medicines in %d so far (%d by the same day of %d)" % (ytd, year, last, year - 1)]
    if ys[-1][1] > best[1]:
        bits.append("more than any year since %d" % ys[0][0])
    else:
        bits.append("the record is %d in %d" % (best[1], best[0]))
    co = doc.get("companies") or []
    if co and co[0]["novel_1y"]:
        bits.append("%s leads the S&P 500 drug makers with %d in the last 12 months" % (co[0]["n"], co[0]["novel_1y"]))
    return "; ".join(bits) + "."
