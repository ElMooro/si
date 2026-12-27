"""ideas - turns one of Khalid's notes into something history can test, by itself, with no paid AI and no review.

A note is his idea to test, never a fact and never an instruction: the only thing that can come out of here is a small rule in
the brain check's own safe language (names of known series, a few functions, one threshold) or a leaning on one measured trait of
a company. The words of a note never leave this file: no log, page or file outside the private bucket ever holds them; what is
shown is the rule put back into our own words."""
from __future__ import annotations

import re

N = r"(-?\d[\d,]*(?:\.\d+)?)"
# phrase -> series key of the brain check (first match wins, longest phrases first)
SUBJECTS = [(re.compile(r"\b(?:%s)\b" % p, re.I), k) for p, k in (
    (r"high[- ]yield (?:bond )?spreads?|hy (?:oas|spreads?)|junk(?:[- ]bond)? spreads?|credit spreads?", "hy"), (r"ig spreads?|investment[- ]grade spreads?", "ig"), (r"ccc spreads?", "ccc"),
    (r"move index|bond volatility", "move"), (r"vix|volatility index", "vix"), (r"dxy|(?:us |u\.s\. )?dollar(?: index)?|usd index", "dxy"), (r"gold", "gold"), (r"silver", "silver"), (r"copper", "copper"),
    (r"natural gas|nat ?gas", "natgas"), (r"brent", "brent"), (r"wti|crude(?: oil)?|oil(?: prices?)?", "oil"), (r"bitcoin|btc|crypto(?:currency|currencies)?", "btc"),
    (r"(?:10[- ]?y(?:ea)?r?|ten[- ]year)[- /]*(?:minus |vs\.? |/|-)?(?:3[- ]?m(?:onth)?|three[- ]month)(?: (?:curve|spread|yield curve))?", "t10y3m"), (r"2s10s|10y2y|yield curve|curve", "t10y2y"),
    (r"real yields?|real rates?|tips yields?", "real10"), (r"(?:10[- ]?y(?:ea)?r?|ten[- ]year)(?: (?:us )?(?:treasury )?(?:yields?|note|rate))?|us10y|treasury yields?|bond yields?|long[- ]term yields?", "dgs10"),
    (r"(?:2[- ]?y(?:ea)?r?|two[- ]year)(?: (?:treasury )?(?:yields?|note))?|us02y", "dgs2"), (r"(?:30[- ]?y(?:ea)?r?|thirty[- ]year)(?: (?:treasury )?(?:yields?|bond))?|us30y", "dgs30"),
    (r"break[- ]?evens?|inflation expectations?", "bei10"), (r"fed(?:eral)? funds(?: rate)?|policy rate|fed rate|interest rates?", "dff"), (r"sofr", "sofr_max"), (r"ted spread", "ted"),
    (r"continu(?:ing|ed) (?:jobless )?claims", "cclaims"), (r"(?:initial |jobless |unemployment )claims", "claims"), (r"unemployment(?: rate)?|jobless rate", "unrate"),
    (r"(?:fed(?:'s|’s)? |federal reserve )?balance sheet", "walcl"), (r"reverse repos?|rrp|on ?rrp", "rrp"), (r"tga|treasury general account|treasury(?:'s|’s)? cash", "tga"), (r"bank reserves|reserves balances?|reserves", "reserves"),
    (r"m2|money supply", "m2"), (r"margin debt", "margin"), (r"core cpi", "core_cpi"), (r"cpi|inflation", "cpi"), (r"ppi", "ppi"),
    (r"usd ?/? ?jpy|yen carry|yen", "jpy"), (r"usd ?/? ?cn[yh]|yuan|renminbi", "cny"), (r"euro|eur ?/? ?usd", "eur"), (r"mortgage rates?", "mort30"), (r"housing starts", "houst"), (r"building permits", "permit"),
    (r"lending standards|loan officer survey|sloos", "sloos"), (r"consumer sentiment", "umcsent"), (r"new orders|capital goods orders", "neworder"), (r"semiconductors?|semis|sox", "sox"),
    (r"small[- ]caps?|russell(?: 2000)?|iwm", "rut"), (r"utilities|xlu", "xlu"), (r"regional banks?|kre", "kre"), (r"nasdaq(?: 100)?|qqq|ndx|tech stocks", "ndx"), (r"emerging markets?|eem", "eem"),
    (r"hang seng|hsi", "hsi"), (r"home ?builders|xhb", "xhb"), (r"gold miners|gdx", "gdx"), (r"long (?:bonds?|treasur(?:y|ies))|tlt|treasur(?:y|ies)|bonds?", "tlt"),
    (r"s ?& ?p(?: ?500)?|spx|spy|stock market|equit(?:y|ies)|stocks?|risk assets?|the market|markets?", "spx"))]
GROWS = {"walcl", "reserves", "m2", "margin", "cpi", "core_cpi", "ppi", "neworder"}          # read as change on a year
PRICE = {"dxy", "gold", "silver", "copper", "natgas", "brent", "oil", "btc", "jpy", "cny", "eur", "sox", "rut", "xlu", "kre", "ndx", "eem", "hsi", "xhb", "gdx", "tlt", "spx", "claims", "cclaims", "houst", "permit", "rrp", "tga"}
NAMES = {"hy": "the high yield spread", "ig": "the investment grade spread", "ccc": "the CCC spread", "move": "the MOVE index", "vix": "the VIX", "dxy": "the dollar index", "btc": "Bitcoin", "t10y3m": "the 10-year minus 3-month curve",
         "t10y2y": "the 10-year minus 2-year curve", "real10": "the 10-year real yield", "dgs10": "the 10-year yield", "dgs2": "the 2-year yield", "dgs30": "the 30-year yield", "bei10": "expected inflation", "dff": "the fed funds rate",
         "sofr_max": "SOFR", "ted": "the TED spread", "claims": "jobless claims", "cclaims": "continued claims", "unrate": "unemployment", "walcl": "the Fed's balance sheet", "rrp": "cash parked at the Fed", "tga": "the Treasury's cash",
         "reserves": "bank reserves", "m2": "money supply (M2)", "margin": "margin debt", "cpi": "inflation", "core_cpi": "core inflation", "ppi": "producer prices", "jpy": "the dollar against the yen", "cny": "the dollar against the yuan",
         "eur": "the euro", "mort30": "mortgage rates", "houst": "housing starts", "permit": "building permits", "sloos": "banks tightening lending", "umcsent": "consumer sentiment", "neworder": "capital goods orders", "sox": "semiconductor stocks",
         "rut": "small companies", "xlu": "utilities", "kre": "regional banks", "ndx": "the Nasdaq 100", "eem": "emerging market stocks", "hsi": "the Hang Seng", "xhb": "homebuilders", "gdx": "gold miners", "tlt": "long Treasuries",
         "spx": "the S&P 500", "natgas": "natural gas", "brent": "Brent oil"}
WHEN = re.compile(r"\b(?:when(?:ever)?|if|once|as soon as|every time|each time|after|whilst|while)\b", re.I)
LEADS = re.compile(r"(?:-+>|=+>|→|\bthen\b|\bleads? to\b|\bsignals?\b|\bpredicts?\b|\bprecedes?\b|\bmeans?\b|\bwarns? of\b|\bis (?:very |extremely )?(?:bullish|bearish|good|bad) for\b|\bcauses?\b|\bmarks?\b|,)", re.I)
UP = re.compile(r"\b(?:ris(?:e|es|ing)|rose|climb(?:s|ing)?|up|higher|increas(?:e|es|ing)|rall(?:y|ies|ying)|surg(?:e|es|ing)|spik(?:e|es|ing)|jump(?:s|ing)?|soar(?:s|ing)?|strengthen(?:s|ing)?|strong(?:er)?|expand(?:s|ing)?|bull(?:ish)?|bottoms?|outperform(?:s)?|boom(?:s)?|widen(?:s|ing)?|grow(?:s|ing)?|buy|long|good)\b", re.I)
DOWN = re.compile(r"\b(?:fall(?:s|ing)?|fell|drop(?:s|ping)?|down|lower|declin(?:e|es|ing)|crash(?:es)?|plung(?:e|es|ing)|collaps(?:e|es)|weaken(?:s|ing)?|weak(?:er)?|shrink(?:s|ing)?|contract(?:s|ing)?|bear(?:ish)?|tops?|peaks?|correct(?:s|ion)?|sell(?:s|[- ]?off)?|tank(?:s)?|dump(?:s)?|tighten(?:s|ing)?|short|bad|underperform(?:s)?)\b", re.I)
BIG = re.compile(r"\b(?:crash|collaps|correct|sell[- ]?off|tank|dump|plung|top|peak)", re.I)
ABOVE, BELOW = re.compile(r"(?:\babove\b|\bover\b|\bexceeds?\b|\btops\b|\bhigher than\b|\bmore than\b|\bgreater than\b|\bcrosses\b|\bhits\b|\breaches\b|>=?)\s*\$?" + N, re.I), re.compile(r"(?:\bbelow\b|\bunder\b|\blower than\b|\bless than\b|<=?)\s*\$?" + N, re.I)
BY = re.compile(r"\bby (?:at least |about |more than |over )?" + N + r"\s*(%|percent|bps|basis points|points)", re.I)
# plausible levels, so that a page number or a year never becomes a threshold
LEVEL = {"hy": (2, 20), "ig": (.5, 7), "ccc": (5, 45), "move": (40, 270), "vix": (9, 85), "dxy": (70, 165), "t10y3m": (-3, 5), "t10y2y": (-3, 5), "real10": (-2, 5), "dgs10": (.4, 16), "dgs2": (.1, 17), "dgs30": (1, 16), "bei10": (0, 4),
         "dff": (0, 20), "sofr_max": (0, 10), "ted": (0, 5), "unrate": (3, 16), "claims": (150000, 900000), "oil": (15, 150), "brent": (15, 150), "jpy": (75, 200), "cny": (6, 9), "mort30": (2.5, 18), "sloos": (-30, 90), "umcsent": (45, 115),
         "eur": (.8, 1.7), "gold": (250, 6000), "copper": (.6, 8), "natgas": (1.4, 15), "silver": (3.5, 100), "cpi": (-2, 15), "core_cpi": (0, 14), "ppi": (-8, 25), "m2": (-5, 28)}
TARGET = {"spx": "spx_12m", "ndx": "ndx_12m", "eem": "eem_12m", "gold": "gold_12m", "oil": "oil_12m", "brent": "oil_12m", "copper": "copper_12m", "btc": "btc_12m", "tlt": "tlt_12m", "dxy": "dollar_6m", "dgs10": "dgs10_chg6", "hy": "hy_chg6",
          "unrate": "unrate_12m", "sox": "ndx_12m", "rut": "spx_12m", "hsi": "eem_12m"}
SOON = re.compile(r"\b(?:weeks?|1-3 months|three months|3 months|next month|short[- ]term)\b", re.I)


def subject(s):
    """the first known thing named in a clause -> (key, where it stands)."""
    best = None
    for rx, k in SUBJECTS:
        m = rx.search(s)
        if m and (best is None or m.start() < best[1]):
            best = (k, m.start())
    return best[0] if best else None


def num(x):
    return float(x.replace(",", ""))


def condition(s):
    """'the VIX goes above 40' -> ('vix > 40', 'the VIX above 40'); None when it is not something to measure."""
    k = subject(s)
    if not k:
        return None
    nm = NAMES.get(k, k)
    lvl = "yoy(%s)" % k if k in GROWS else k
    if re.search(r"\binvert(?:s|ed|ing)?\b|\binversion\b", s, re.I) and k in ("t10y2y", "t10y3m", "dgs10", "dgs2"):
        k = k if k.startswith("t10") else "t10y2y"
        if re.search(r"\b(?:un-?invert|dis-?invert|steepen|re-?steepen)", s, re.I):
            return "(%s > 0) & (lo(%s, 12) < 0)" % (k, k), "%s turning positive again after being inverted" % NAMES[k]
        return "%s < 0" % k, "%s inverted" % NAMES[k]
    if re.search(r"steepen", s, re.I) and k.startswith("t10"):
        return "chg(%s, 6) > 0.5" % k, "%s steepening by half a point in 6 months" % nm
    for rx, op, w in ((ABOVE, ">", "above"), (BELOW, "<", "below")):
        m = rx.search(s)
        if m and k in LEVEL:
            v = num(m.group(1))
            if k in ("hy", "ig", "ccc") and v >= 100:
                v /= 100
            if k == "claims" and v < 1000:
                v *= 1000
            if LEVEL[k][0] <= v <= LEVEL[k][1]:
                return "%s %s %g" % (lvl, op, v), "%s %s %g" % (nm, w, v)
            return None
    if re.search(r"\b(?:record|all[- ]time|new|52[- ]week) highs?\b", s, re.I) and k in PRICE:
        return "from_hi(%s, 60) > -0.5" % k, "%s at a five-year high" % nm
    u, d = UP.search(s), DOWN.search(s)
    if not u and not d:
        return None
    up = bool(u) and (not d or u.start() < d.start())
    m = BY.search(s)
    v = num(m.group(1)) if m else None
    if k in PRICE:
        v = v if v and m.group(2) in ("%", "percent") and 1 <= v <= 80 else 10 if k in ("dxy", "eur", "cny", "jpy") and False else {"dxy": 5, "eur": 5, "cny": 3, "jpy": 7}.get(k, 15)
        return "pct(%s, 6) %s %g" % (k, ">" if up else "<", v if up else -v), "%s %s %g%% or more in 6 months" % (nm, "up" if up else "down", v)
    if k in GROWS:
        return "chg(yoy(%s), 6) %s 0" % (k, ">" if up else "<"), "growth of %s %s" % (nm, "picking up" if up else "slowing")
    step = {"hy": 1, "ig": .4, "ccc": 2, "move": 30, "vix": 8, "sloos": 10, "umcsent": 10}.get(k, .5)
    return "chg(%s, 6) %s %g" % (k, ">" if up else "<", step if up else -step), "%s %s by %g in 6 months" % (nm, "up" if up else "down", step)


def effect(s, lead=""):
    """'stocks crash' -> ('spx_dd12', -1, 'a deeper fall in the S&P 500 within 12 months')."""
    if re.search(r"\brecession\b", s, re.I):
        return "rec12", 1, "a recession within 12 months"
    if re.search(r"\b(?:crisis|crash|black swan|market crash)\b", s, re.I) and subject(s) in (None, "spx"):
        return "spx_dd12", -1, "a deeper S&P 500 fall within 12 months"
    k = subject(s)
    t = TARGET.get(k)
    if not t:
        return None
    w = lead + " " + s
    u, d = UP.search(w), DOWN.search(w)
    if not u and not d:
        return None
    up = bool(u) and (not d or u.start() < d.start())
    if t == "spx_12m" and not up and BIG.search(w):
        return "spx_dd12", -1, "a deeper S&P 500 fall within 12 months"
    if t == "spx_12m" and SOON.search(w):
        t = "spx_3m"
    if t == "btc_12m" and not up and BIG.search(w):
        return "btc_dd12", -1, "a deeper Bitcoin fall within 12 months"
    h = {"spx_3m": "3 months", "dollar_6m": "6 months", "dgs10_chg6": "6 months", "hy_chg6": "6 months"}.get(t, "12 months")
    return t, 1 if up else -1, "%s %s over the next %s" % (NAMES.get(k, k), "higher" if up else "lower", h)


TIME = re.compile(r"[\[(]?\b\d{1,2}:\d{2}(?::\d{2})?\b[\])]?")
START = re.compile(r"(?<!that's )(?<!that’s )(?<!that is )\b(?:when(?:ever)?|if|once|as soon as|every time|each time)\b", re.I)
SAID = re.compile(r"\b(?:then|that(?:'s|’s| is) when|(?:you|we|they|it)(?:'ll|’ll| will)? (?:(?:usually|often|always|almost always|typically|generally|tend to) )?(?:get|see|have|had|saw|got)|(?:it )?(?:usually|typically|historically|generally) (?:means|leads to)|leads? to|signals?|means?)\b", re.I)


def sentences(text):
    """a note cut into sentences. A video's written-out speech can come without full stops: it is cut where a condition starts,
    and only the few words around the joining word are kept, so that one thought can't borrow the next one's ending."""
    t = TIME.sub(" ", str(text or ""))
    n = 0
    for s in re.split(r"(?<=[.!?;])\s+|[\n\r]+|•", t):
        s = s.strip()
        if len(s) < 15:
            continue
        n += 1
        if n > 6000:
            return
        if len(s) <= 400:
            yield s
            continue
        at = [m.start() for m in START.finditer(s)] + [len(s)]
        for i, j in zip(at, at[1:]):
            m = SAID.search(s, i, j)
            w0 = START.match(s, i).group(0)
            a, b = (s[i + len(w0):m.start()].split(), s[m.end():j].split()) if m else ([], [])
            if 2 <= len(a) <= 16 and b:
                yield "%s %s, %s" % (w0, " ".join(a), " ".join(b[:12]))
            else:                                        # "when the dollar rises gold falls": no joining word, pairs() looks for the turn
                yield " ".join(s[i:j].split()[:24])


def flat(text):
    """caption files break a line every few words: join short lines that don't end a sentence."""
    rows = [r.strip() for r in str(text or "").splitlines()]
    rows = [r for r in rows if r]
    if len(rows) >= 12 and sum(len(r) < 90 and r[-1] not in ".!?;:" for r in rows) > .6 * len(rows):
        return " ".join(rows)
    return str(text or "")


def market_ideas(text):
    """every testable cause and effect in a note -> [{"expr", "target", "dir", "words"}]."""
    out, seen = [], set()
    for s in sentences(flat(text)):
        for a, lead, b in pairs(s):
            c, e = condition(a), effect(b, lead)
            if not c or not e:
                continue
            k = (c[0], e[0], e[1])
            same = subject(a) == subject(b) and not re.search(r"rec12|_dd", e[0])
            if k in seen or same:
                continue
            seen.add(k)
            out.append({"expr": c[0], "target": e[0], "dir": e[1], "words": "%s: %s" % (c[1][0].upper() + c[1][1:], e[2])})
            break
    return out


ENDS = re.compile(r"\b(?:recession|crash|crisis)\b", re.I)
AND = re.compile(r"\b(?:and|or|while|as|with|versus|vs\.?|against|like|plus|but|than|of|in|for|from|to)\s+(?:the |a |an |us |u\.s\. )*$", re.I)


def turn(s):
    """where 'the VIX goes above 40 the S&P 500 is higher' turns from its cause to its effect: at the second thing named, once
    something has happened to the first; None when the two are only listed together."""
    at = sorted((m.start(), m.end()) for m in [m for rx, _ in SUBJECTS for m in rx.finditer(s)] + list(ENDS.finditer(s)))
    if not at:
        return None
    end = at[0][1]
    for a, b in at[1:]:
        if a < end:
            end = max(end, b) if a == at[0][0] else end
            continue
        mid = s[end:a]
        if (UP.search(mid) or DOWN.search(mid) or ABOVE.search(mid) or BELOW.search(mid) or re.search(r"invert|steepen", mid, re.I)) and not AND.search(mid):
            return a
    return None


def pairs(s):
    """ways to cut one sentence into (cause, the joining words, effect)."""
    w = WHEN.search(s)
    if w:
        rest = s[w.end():]
        m = LEADS.search(rest)
        if m:
            yield rest[:m.start()], m.group(0), rest[m.end():]
        if w.start() > 8:
            yield rest, "", s[:w.start()]
        t = turn(rest)
        if t:
            yield rest[:t], "", " ".join(rest[t:].split()[:12])
        return
    for m in LEADS.finditer(s):
        if m.group(0) != ",":
            yield s[:m.start()], m.group(0), s[m.end():]


# ---------------------------------------------------------------- how he likes a company to look: one measured trait at a time
G, B = r"(?:good|great|strong|high|big|heavy|rising|growing|increas\w+|lots? of|massive|consistent|positive|solid)", r"(?:low|little|no|small|falling|declin\w+|shrink\w+|reduc\w+|less|minimal|zero)"
TRAITS = [(re.compile(p, re.I), f, d) for p, f, d in (
    (r"\binsiders? (?:are |is |have been |were )?(?:buy|purchas|accumulat)\w*|\b(?:buy|purchas)\w* by insiders?|\binsider buying\b", "insiders buying less selling", 1), (r"\binsiders? (?:are |is |have been |were )?(?:sell|dump)\w*|\binsider selling\b", "insiders buying less selling", 1),
    (B + r"[\w\s-]{0,12}\bdebt\b|\bdebt[- ]free\b|\b(?:avoid|beware)[\w\s,-]{0,25}\bdebt\b", "debt on assets", -1), (r"\bbuy[- ]?backs?\b|\brepurchas\w+|\bshrinking share count\b", "money paid back to owners", 1),
    (r"\bdilut\w+|\bshare offerings?\b|\bissu\w+ (?:new |more )?shares\b", "new shares issued", -1), (G + r"[\w\s-]{0,14}\bfree cash ?flows?\b|\bfcf yield\b|\bfree cash ?flow yield\b", "free cash for the price", 1),
    (r"\b(?:low|cheap|single[- ]digit)[\w\s-]{0,10}(?:p/?e\b|pe ratio|price[- ]to[- ]earnings|forward p/?e|valuations?)", "earnings for the price", 1), (r"\b(?:high|expensive|stretched|insane)[\w\s-]{0,10}(?:p/?e\b|pe ratio|valuations?|multiples?)", "earnings for the price", 1),
    (r"\blow (?:p/?s|price[- ]to[- ]sales)\b", "sales for the price", 1), (r"\b(?:below|under|low)[\w\s-]{0,8}(?:book value|p/?b\b|price[- ]to[- ]book)", "book value for the price", 1),
    (G + r"[\w\s-]{0,14}\b(?:revenues?|sales)(?: growth)?\b|\b(?:revenue|sales) (?:growth|growing|accelerat\w+)\b", "sales growth", 1), (G + r"[\w\s-]{0,12}\bmargins?\b|\bmargins? expan\w+", "gross margin change", 1),
    (r"\bearnings (?:beat|surprise)s?\b|\bbeats? (?:earnings|estimates|expectations)\b", "earnings surprise", 1), (G + r"[\w\s-]{0,14}\b(?:roic|roe|roa|return on (?:capital|equity|assets|invested capital))\b|\bprofitab\w+ compan\w+", "profit on assets", 1),
    (r"\b(?:cash[- ]rich|lots of cash|strong balance sheets?|" + G + r" cash (?:pile|position|balance))\b", "cash on assets", 1), (r"\brelative strength\b|\bmomentum\b|\bstrongest stocks\b|\bleaders? (?:lead|keep)\w*|\bcut (?:your )?losers\b|\blet (?:your )?winners run\b", "12-month momentum (last month left out)", 1),
    (r"\b(?:52[- ]week|all[- ]time|new) highs?\b[\w\s,-]{0,30}\b(?:buy|strong|break\w*|bull\w*)|\bbreak\w* out\b", "nearness to the 12-month high", 1), (r"\boversold\b|\bbuy the dip\b|\bcapitulat\w+", "last month's return", -1),
    (r"\blow[- ]volatility\b|\blow beta\b|\bdefensive stocks\b", "swings over 12 months", -1), (r"\bmultibagger\w*|\bsmall[- ]?caps?\b[\w\s,-]{0,25}\b(?:outperform|grow|10x)", "size", -1),
    (r"\bbeaten[- ]down\b|\bturnarounds?\b|\bout of favou?r\b|\bhated\b", "return over 5 years", -1))]


LONG = 2500


def stock_ideas(text):
    """the company traits a note speaks for -> {(trait, +1 or -1)}; each note counts once for each. A long text (an article, a
    video) brushes past almost every trait, so it only speaks for the few it comes back to: named twice or more, four at most."""
    t = str(text or "")
    if len(t) <= LONG:
        return {(f, d) for rx, f, d in TRAITS if rx.search(t)}
    n = {}
    for rx, f, d in TRAITS:
        c = len(rx.findall(t))
        if c >= 2:
            n[(f, d)] = n.get((f, d), 0) + c
    return set(sorted(n, key=lambda k: -n[k])[:4])
