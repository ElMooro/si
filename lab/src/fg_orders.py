"""New orders, as far as a company gives any. Pure Python, nothing read.

Khalid, 2027-01-01: "their orders yoy, growth , sales yoy etc". No accounting rule asks for new orders and most companies name none, so
each figure carries what it is, and a company that names none stays blank. Sales never stand in for orders.
  orders    growth of the whole company's new orders (or bookings) on a year, as its management said it on the latest earnings call
  backlog   growth on a year of the signed work not yet delivered: "remaining performance obligation" in its own 10-Q or 10-K (SEC)
Only a sentence about the whole company counts: "Orders grew 14%" does, "Data center orders grew 300%" does not."""
import re
from datetime import date

WORDS = r"orders?(?: intake| rates?| entry| bookings?)?|bookings?|order book"
ADJ = set("""our the total overall global consolidated company companywide company-wide enterprise-wide new net sales organic organically underlying reported gross record
 quarterly quarter quarter's first second third fourth full-year q1 q2 q3 q4 product in this and so with as of for was were a an strong solid fiscal year year's customer
 growth saw had by that which on basis we also now again finally fifth contracted worldwide annualized""".split())
SEG = re.compile(r"\b(commercial|defen[cs]e|segment|data ?cent(?:er|re)|services?|equipment|aftermarket|north america|americas|europe|emea|asia|china|international|residential|consumer|enterprise|aerospace|"
                 r"industrial|software|hardware|networking|government|public sector|cloud|ai|firewall|campus|medical|semiconductor|truck|aircraft|new equipment|modernization|hst|fmt|excluding|existing|"
                 r"solutions|systems|instrumentation|automation|electrical|communications|retail|medium-sized|large|small|short cycle|long cycle|short-cycle|long-cycle)\b", re.I)
UP = r"(?:up|increas(?:ed|ing|e)|grew|growing|grow|growth|rose|rising|climbed|higher|accelerated|advanced|improved|gained|expanded)"
DOWN = r"(?:down|decreas(?:ed|ing|e)|declin(?:ed|ing|e)|fell|lower|dropped|contracted|reduced)"
NUM = r"(?P<n>\d{1,3}(?:\.\d+)?)\s?(?:%|percent\b|per cent\b)"
GAP = r"(?:(?![.;]\s)[^%%;]){0,%d}?"
MONEY = re.compile(r"\$\s?(\d+(?:[.,]\d+)?)\s?(billion|million|bn|b\b|m\b)", re.I)
LONG = re.compile(r"trailing|twelve[- ]month|12[- ]month|rolling|\bttm\b|\bltm\b", re.I)
SKIP = re.compile(r"sequential|quarter[- ]over[- ]quarter|year[- ]to[- ]date|\bytd\b|first (?:six|nine|6|9) months|first half|since|expect|forecast|guidance|assum|target|last year(?:'s)? (?:orders|was)|"
                  r"prior year was|compared to (?:our )?plan|\bcancel|percent of|% of\b|purchase orders|delivery orders|online|back ?orders|repeat orders", re.I)
SKIP_AFTER = re.compile(r"^\W*(?:sequential|quarter[- ]over|from (?:the )?(?:second|prior|previous|first|last) quarter|versus (?:the )?(?:second|prior|first|last) quarter|of (?:our|the|total|sales|orders|bookings|these)|above|below|book)", re.I)


WHOLE = re.compile(r"\b(?:overall|total|global|consolidated|company|companywide|company-wide|(?:first|second|third|fourth|q[1-4])[- ]?(?:quarter)?)\b[^,;]{0,25}$", re.I)
PART = re.compile(r"\b(?:in|within|for|from) (?:our|the|that|this)? ?[\w&' -]{0,30}\b(?:business|segment|platform|division|region|market|unit|portfolio)\b|\bover \$|\bthrough the\b", re.I)
NAMED = re.compile(r"^\s*(?:for|at|in|on) (?!Q[1-4]\b)(?:our |the )?[A-Z][a-z]")                    # "bookings for Toon Blast", "orders at Collins": one product or business


def reads(text):
    """every growth of whole-company orders said in a call: [(place in the call 0..1, said of the whole company, growth in percent, kind, over twelve months, organic, dollars)]"""
    out, S = [], re.split(r"(?<=[.?!])\s+|;\s+", text or "")
    for z, s in enumerate(S):
        if len(s) > 700:
            continue
        m = re.search(r"\b(?P<w>%s)\b" % WORDS, s, re.I)                          # the sentence's first mention, and nothing but plain words before it
        if not m:
            continue
        before = re.sub(r"^[A-Z][\w.' -]{2,40}:\s", "", s[:m.start()])
        words = re.findall(r"[A-Za-z0-9'&-]+", before.lower())
        if len(words) > 9 or any(w not in ADJ and not w.isdigit() for w in words):
            continue
        rest, hit = s[m.end():m.end() + 190], None
        for way, sign in ((UP, 1), (DOWN, -1)):
            x = re.search(r"^" + GAP % 75 + r"\b" + way + r"\b" + GAP % 45 + NUM, rest, re.I) or re.search(r"^" + GAP % 75 + NUM + GAP % 22 + r"\b" + way + r"\b", rest, re.I)
            if x and (hit is None or x.start("n") < hit[1]):
                hit = (sign, x.start("n"), x.end("n"), float(x.group("n")), x.group(0))
        if hit is None or hit[3] > 400 or NAMED.search(rest):
            continue
        span, after = hit[4], re.sub(r"^\s?(?:%|percent|per cent)", "", rest[hit[2]:hit[2] + 60])
        if SKIP.search(span) or SKIP.search(before) or SKIP_AFTER.search(after) or SEG.search(before) or SEG.search(span) or PART.search(span) or PART.search(after) \
                or re.match(r"[^,.;]{0,18}\b(?:sequentially|year[- ]to[- ]date)", after, re.I):
            continue
        if re.search(r"\b(?:revenue|backlog|margin|ebitda|earnings|eps|profit|cash)\b", span, re.I):
            continue
        d = MONEY.search(span)
        usd = float(d.group(1).replace(",", "")) * (1e9 if d.group(2).lower()[0] == "b" else 1e6) if d else None
        kind = "bookings" if m.group("w").lower().startswith("booking") else "orders"
        year = bool(LONG.search(before + span + after) or re.search(r"full (?:fiscal )?year", before, re.I))
        out.append((round(z / max(1, len(S)), 3), bool(WHOLE.search(before)) or usd is not None, hit[0] * hit[3], kind, year, bool(re.search(r"organic|underlying|core", before + span + after[:25], re.I)), usd))
    return out


def said(text):
    """the one figure for the whole company, or None when the call gives none or gives several that can't be told apart.
    A business line's own paragraph also says "orders grew 18%": so a bare figure counts only when it is the only one, is said again, or opens the call"""
    R = reads(text)
    for year in (False, True):
        V = [r for r in R if r[4] == year]
        if not V:
            continue
        sure = [r for r in V if r[1]]
        plain = [r for r in (sure or V) if not r[5]] or sure or V
        kinds = {r[2] for r in V}
        best = plain[0]
        if sure or best[0] <= .22 or best[0] <= .35 and (len(kinds) == 1 or sum(1 for r in V if r[2] == best[2]) > 1):
            return {"yoy": best[2], "kind": best[3], "year": year, "organic": best[5], "usd": best[6]}
    return None


def backlog(facts, today):
    """(growth on a year in percent or None, dollars, day, why it has no growth) from a filer's SEC facts"""
    rows = (((facts.get("us-gaap") or {}).get("RevenueRemainingPerformanceObligation") or {}).get("units") or {}).get("USD") or []
    by = {}
    for r in sorted(rows, key=lambda r: r.get("filed") or ""):
        if r.get("end") and r.get("val") is not None and not r.get("start"):
            by[r["end"]] = float(r["val"])
    if not by:
        return None
    day = max(by)
    age = date.fromisoformat(today).toordinal() - date.fromisoformat(day).toordinal()
    if age > 430 or by[day] < 1e7:
        return None
    hist = [[d, by[d]] for d in sorted(by)][-24:]
    was = [v for d, v in by.items() if abs(date.fromisoformat(day).toordinal() - date.fromisoformat(d).toordinal() - 365) <= 20]
    if not was or was[-1] < 1e7:
        return {"yoy": None, "usd": by[day], "day": day, "why": "no figure for the same quarter a year before", "hist": hist}
    g = 100 * (by[day] / was[-1] - 1)
    if not -70 <= g <= 500:
        return {"yoy": None, "usd": by[day], "day": day, "why": "the company changed what it counts, so the growth is left out", "hist": hist}
    return {"yoy": round(g, 1), "usd": by[day], "day": day, "why": None, "hist": hist}


def ahead(facts, today):
    """money customers paid before delivery (contract liabilities), the same way as backlog(); part of demand, never shown as orders"""
    us, by = facts.get("us-gaap") or {}, {}
    for tag in ("ContractWithCustomerLiabilityCurrent", "ContractWithCustomerLiability", "DeferredRevenueCurrent"):
        rows, got = ((us.get(tag) or {}).get("units") or {}).get("USD") or [], {}
        for r in sorted(rows, key=lambda r: r.get("filed") or ""):
            if r.get("end") and r.get("val") is not None:
                got[r["end"]] = float(r["val"])
        if got and max(got) > (max(by) if by else ""):
            by = got
    if not by:
        return None
    day, t = max(by), date.fromisoformat(today).toordinal()
    was = [v for d, v in by.items() if abs(date.fromisoformat(day).toordinal() - date.fromisoformat(d).toordinal() - 365) <= 20]
    if t - date.fromisoformat(day).toordinal() > 200 or not was or was[-1] < 5e6 or by[day] < 5e6:
        return None
    g = 100 * (by[day] / was[-1] - 1)
    return {"yoy": round(g, 1), "usd": by[day], "day": day, "hist": [[d, by[d]] for d in sorted(by)][-24:]} if -70 <= g <= 300 else None
