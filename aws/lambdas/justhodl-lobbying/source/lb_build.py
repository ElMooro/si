"""Lobbying spend by S&P 500 company (pure): reads lda.gov filings (the Senate and House lobbying disclosure system) into what each
company spent each quarter, its own in-house lobbying plus the fees it paid outside firms."""
from __future__ import annotations

import re

SUFFIX = {"INC", "INCORPORATED", "CORP", "CORPORATION", "CO", "COMPANY", "LTD", "LIMITED", "PLC", "LLC", "LP", "NV", "SA", "AG", "SE", "THE",
          "CLASS", "A", "B", "C", "DE", "N", "V", "L", "P"}
GENERIC_TAIL = {"GROUP", "HOLDINGS", "HOLDING", "INTERNATIONAL", "COMPANIES", "COS", "INTL"}
GENERIC_WORD = {"AMERICAN", "GENERAL", "UNITED", "NATIONAL", "FIRST", "PUBLIC", "SOUTHERN", "NORTHERN", "WESTERN", "EASTERN", "CENTRAL", "GLOBAL",
                "INTERNATIONAL", "CONSOLIDATED", "UNIVERSAL", "CAPITAL", "STATE", "PACIFIC", "ATLANTIC", "DIGITAL", "HEALTH", "ENERGY", "DOMINION"}
UNIT_WORDS = {"SERVICES", "SERVICE", "CLIENT", "COMPANY", "CO", "CORP", "CORPORATION", "INC", "LLC", "LP", "USA", "US", "AMERICA", "NORTH",
              "HOLDINGS", "HOLDING", "GROUP", "GOVERNMENT", "AFFAIRS", "PUBLIC", "SECTOR", "AND", "ITS", "AFFILIATES", "SUBSIDIARIES", "INCLUDING",
              "FKA", "DBA", "OPERATIONS", "MANAGEMENT", "CORPORATE", "ENTERPRISES", "THE", "OF", "DELAWARE", "LTD", "PLC", "L", "P"}
# names the filers use that a plain cleaning does not reach
ALIASES = {"GOOGL": ["GOOGLE", "ALPHABET"], "GOOG": ["GOOGLE", "ALPHABET"], "META": ["META PLATFORMS", "FACEBOOK"], "BRK.B": ["BERKSHIRE HATHAWAY"],
           "XOM": ["EXXON MOBIL", "EXXONMOBIL"], "JPM": ["JPMORGAN CHASE", "JP MORGAN CHASE", "JPMORGAN"], "T": ["AT T", "ATT"],
           "GE": ["GENERAL ELECTRIC", "GE AEROSPACE"], "MMM": ["3M"], "KO": ["COCA COLA"], "PG": ["PROCTER GAMBLE"], "JNJ": ["JOHNSON JOHNSON"],
           "UNH": ["UNITEDHEALTH", "UNITEDHEALTH GROUP", "UNITED HEALTH GROUP"], "BAC": ["BANK OF AMERICA"], "WFC": ["WELLS FARGO"],
           "LMT": ["LOCKHEED MARTIN"], "RTX": ["RTX", "RAYTHEON TECHNOLOGIES", "RAYTHEON"], "BA": ["BOEING"], "CVX": ["CHEVRON", "CHEVRON USA"],
           "AMZN": ["AMAZON", "AMAZON COM"], "MSFT": ["MICROSOFT"], "AAPL": ["APPLE"], "NVDA": ["NVIDIA"], "PFE": ["PFIZER"], "MRK": ["MERCK"],
           "CMCSA": ["COMCAST"], "VZ": ["VERIZON", "VERIZON COMMUNICATIONS"], "GS": ["GOLDMAN SACHS"], "MS": ["MORGAN STANLEY"], "C": ["CITIGROUP"]}
REPORT = re.compile(r"^(Q[1-4]|[1-4][TA@]|MM|YY|M[AT@]|Y[AT@]|RR|RA)(Y?)$")


def words(name):
    t = re.sub(r"[^A-Z0-9 ]", " ", str(name or "").upper().replace("&", " "))
    return [w for w in t.split() if w]


def clean(name):
    """EXXON MOBIL CORPORATION -> EXXON MOBIL; THE WALT DISNEY COMPANY -> WALT DISNEY"""
    w = words(name)
    while w and w[0] == "THE":
        w = w[1:]
    while len(w) > 1 and w[-1] in SUFFIX:
        w = w[:-1]
    return " ".join(w)


def variants(ticker, name):
    base = clean(name)
    out = [base] if base else []
    w = base.split()
    if len(w) >= 2 and w[-1] in GENERIC_TAIL:
        short = w[:-1]
        if len(short) >= 2 or (len(short[0]) >= 5 and short[0] not in GENERIC_WORD):
            out.append(" ".join(short))
    if base and " " in base:
        out.append(base.replace(" ", ""))
    for a in ALIASES.get(ticker, []):
        c = clean(a)
        if c and c not in out:
            out.append(c)
            if " " in c:
                out.append(c.replace(" ", ""))
    return out


def queries(ticker, name):
    """the texts sent to lda.gov's client name search (it matches text inside the name): the cleaned name and the names filers use"""
    out = []
    for v in [clean(name)] + [clean(a) for a in ALIASES.get(ticker, [])]:
        if v and v not in out and not any(o in v for o in out if " " not in o and len(o) >= 5):
            out.append(v)
    if ticker == "T":
        out = ["AT&T"]
    return out


OTHER_ORG = {"ASSOCIATION", "ASSN", "COUNCIL", "COALITION", "FOUNDATION", "INSTITUTE", "HOSPITALITY", "AIRPORT", "UNION", "GROWERS", "FEDERATION",
             "SOCIETY", "ALLIANCE", "CHAMBER", "UNIVERSITY", "EMPLOYEES", "RETIREES", "WORKERS", "DEALERS", "FRANCHISEES", "PAC"}
BEHALF = re.compile(r"\b(?:ON BEHALF OF|OBO|O B O|IN BEHALF OF)\b")


def matches(client_name, vs):
    """the client is the company: its name, or its name followed by a unit's words (AT&T SERVICES, GOOGLE CLIENT SERVICES), also when a
    firm filed 'on behalf of' it; never a trade group or another body that only carries the word (US APPLE ASSOCIATION, APPLETON)"""
    raw = " ".join(words(client_name))
    parts = BEHALF.split(raw)
    cands = [parts[-1].strip()] if len(parts) > 1 else []
    cands.append(raw)
    for c0 in cands:
        c = clean(c0)
        if not c:
            continue
        if c in vs or c.replace(" ", "") in vs:
            return True
        for v in vs:
            if not c.startswith(v + " "):
                continue
            rest = c[len(v):].split()
            if set(rest) & OTHER_ORG:
                continue
            if (" " in v and v.split()[0] not in GENERIC_WORD) or len(v.split()) >= 3 or rest[0] in UNIT_WORDS:
                return True
    return False


def period_key(year, period):
    """lda.gov periods -> (year, quarter label): first_quarter.. fourth_quarter; mid_year and year_end before 2008"""
    p = str(period or "")
    q = {"first_quarter": "Q1", "second_quarter": "Q2", "third_quarter": "Q3", "fourth_quarter": "Q4", "mid_year": "H1", "year_end": "H2"}.get(p)
    return (int(year), q) if q and year else None


def amount(f):
    """spend a report shows: a firm's income from the client, or an in-house filer's own expenses; None for a registration"""
    t = str(f.get("filing_type") or "")
    m = REPORT.match(t)
    if not m or t in ("RR", "RA"):
        return None
    if m.group(2) == "Y":
        return 0.0
    for k in ("income", "expenses"):
        v = f.get(k)
        if v not in (None, ""):
            try:
                return float(v)
            except Exception:  # noqa: BLE001
                pass
    return 0.0


def slim(f):
    """the few fields kept from a filing"""
    reg = f.get("registrant") or {}
    cl = f.get("client") or {}
    return {"u": f.get("filing_uuid"), "t": f.get("filing_type"), "y": f.get("filing_year"), "p": f.get("filing_period"),
            "posted": (f.get("dt_posted") or "")[:19], "reg": reg.get("name"), "reg_id": reg.get("id"), "client": cl.get("name"),
            "self": bool(reg.get("id")) and str(reg.get("name") or "").upper().strip() == str(cl.get("name") or "").upper().strip()
            or clean(reg.get("name")) == clean(cl.get("name")), "amt": amount(f),
            "issues": sorted({a.get("general_issue_code") for a in (f.get("lobbying_activities") or []) if a.get("general_issue_code")})}


def from_bank(r):
    """a record of the lobbying-intel bank (data/lobbying-bank/<year>-Q<n>.json.gz) in the form spend() reads"""
    q = r.get("q")
    return {"u": r.get("u"), "t": r.get("t"), "y": r.get("y"), "p": {1: "first_quarter", 2: "second_quarter", 3: "third_quarter", 4: "fourth_quarter"}.get(q),
            "posted": (r.get("p") or "")[:19], "reg": r.get("rn"), "reg_id": r.get("ri"), "client": r.get("cn"),
            "self": bool(r.get("s")) or (bool(r.get("rn")) and clean(r.get("rn")) == clean(r.get("cn"))),
            "amt": None if r.get("a") is None and not str(r.get("t") or "").endswith("Y") else float(r.get("a") or 0.0), "issues": list(r.get("i") or [])}


def spend(filings):
    """{(year, quarter): {"total", "in_house", "outside", "firms": {name: amount}, "issues": {code: n}}} keeping the newest report per
    firm, client name and period (an amendment replaces the report it amends). A company that reports its own lobbying must include
    what it paid outside firms in that figure (Lobbying Disclosure Act), so its total is its own report when it filed one, and the
    outside firms' income from it otherwise."""
    last = {}
    for f in filings:
        if f.get("amt") is None:
            continue
        pk = period_key(f.get("y"), f.get("p"))
        if not pk:
            continue
        k = (pk, f.get("reg_id") or f.get("reg"), clean(f.get("client")))
        if k not in last or (f.get("posted") or "") >= (last[k].get("posted") or ""):
            last[k] = f
    out, own = {}, set()
    for (pk, _, _), f in last.items():
        d = out.setdefault(pk, {"total": 0.0, "in_house": 0.0, "outside": 0.0, "firms": {}, "issues": {}})
        a = f["amt"] or 0.0
        if f.get("self"):
            d["in_house"] += a
            own.add(pk)
        else:
            d["outside"] += a
            if a:
                d["firms"][f.get("reg") or "?"] = d["firms"].get(f.get("reg") or "?", 0) + a
        for i in f.get("issues") or []:
            d["issues"][i] = d["issues"].get(i, 0) + 1
    for pk, d in out.items():
        d["total"] = d["in_house"] if pk in own else d["outside"]
    return out


def years_of(sp):
    """{year: total} from the quarter map"""
    y = {}
    for (yr, _), d in sp.items():
        y[yr] = y.get(yr, 0) + d["total"]
    return y


ISSUES = {"TAX": "Taxes", "HCR": "Health", "DEF": "Defense", "ENG": "Energy", "TRD": "Trade", "BUD": "Budget", "ENV": "Environment",
          "FIN": "Finance", "TEC": "Telecom and tech", "SCI": "Science and technology", "TRA": "Transportation", "LBR": "Labor", "CPI": "Computers and IT",
          "PHA": "Pharmacy", "MMM": "Medicare and Medicaid", "IMM": "Immigration", "CPT": "Copyrights and patents", "FUE": "Fuel and gas",
          "INS": "Insurance", "BAN": "Banking", "HOM": "Homeland security", "AVI": "Aviation", "AGR": "Agriculture", "CSP": "Consumer safety",
          "UTI": "Utilities", "NAT": "Natural resources", "FOR": "Foreign relations", "GOV": "Government issues", "LAW": "Law enforcement", "CAW": "Clean air and water"}


def company(ticker, name, sector, sp, window, before=None):
    """one member: spend over the last four quarters read in full (window), and over the four before them when those are read too"""
    yrs = years_of(sp)
    cur = sum(sp[pk]["total"] for pk in window if pk in sp)
    prev = sum(sp[pk]["total"] for pk in before if pk in sp) if before else None
    q = sorted(sp)
    firms, issues = {}, {}
    for pk in window:
        if pk in sp:
            for k, v in sp[pk]["firms"].items():
                firms[k] = firms.get(k, 0) + v
            for k, v in sp[pk]["issues"].items():
                issues[k] = issues.get(k, 0) + v
    ih = sum(sp[pk]["in_house"] for pk in window if pk in sp)
    out_paid = sum(sp[pk]["outside"] for pk in window if pk in sp)
    return {"t": ticker, "n": name, "sector": sector, "spend": round(cur), "prev": round(prev) if prev is not None else None,
            "chg_pct": round(100.0 * (cur / prev - 1), 1) if prev else None, "in_house": round(ih), "outside_paid": round(out_paid),
            "years": [[y, round(yrs[y])] for y in sorted(yrs)], "quarters": [[pk[0], pk[1], round(sp[pk]["total"])] for pk in q],
            "firms": [[k, round(v)] for k, v in sorted(firms.items(), key=lambda kv: -kv[1])[:12]],
            "issues": [[ISSUES.get(k, k), v] for k, v in sorted(issues.items(), key=lambda kv: -kv[1])[:8]]}


def windows(complete):
    """(the last four complete quarters, the four before them or None when any is missing) from a set of (year, "Qn")"""
    order = sorted(complete)
    if len(order) < 4:
        return order, None
    last = order[-4:]

    def back(pk, n):
        y, q = pk[0], int(pk[1][1])
        for _ in range(n):
            q -= 1
            if q == 0:
                y, q = y - 1, 4
        return (y, "Q%d" % q)
    before = [back(pk, 4) for pk in last]
    return last, (before if all(b in complete for b in before) else None)


def totals(rows, quarters_read):
    """S&P 500 lobbying a year: [[year, total, companies spending, quarters read]]; a year is whole when its four quarters are read"""
    out = []
    for y in sorted(quarters_read):
        tot = n = 0
        for r in rows:
            for yy, v in r["years"]:
                if yy == y and v > 0:
                    tot += v
                    n += 1
        out.append([y, round(tot), n, quarters_read[y]])
    return out


def read_line(doc):
    top = doc.get("top") or []
    w = doc.get("window") or []
    if not top or not w:
        return ""
    tot = sum(r["spend"] or 0 for r in doc.get("companies") or [])
    n = sum(1 for r in doc.get("companies") or [] if r["spend"])
    bits = ["S&P 500 companies reported $%.2f billion of federal lobbying in the four quarters %s to %s (%d of them spent)" % (tot / 1e9, w[0], w[-1], n)]
    if doc.get("window_before"):
        p = sum(r["prev"] or 0 for r in doc.get("companies") or [])
        if p:
            bits.append("%+.0f%% on the four quarters before" % (100.0 * (tot / p - 1)))
    bits.append("the most: %s, $%.1f million" % (top[0]["n"], top[0]["spend"] / 1e6))
    return "; ".join(bits) + "."
