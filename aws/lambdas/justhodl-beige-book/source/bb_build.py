"""Pure helpers for justhodl-beige-book: pull the report text out of a Beige Book page, score its tone with JustHodl's own word lists
(overall and by topic), add the twelve districts into a national reading, and test the national reading against recessions and the
S&P 500 with rules fixed on the early years. No network, no AWS, no clock."""
from __future__ import annotations

import html
import re

DISTRICTS = [("bo", "Boston"), ("ny", "New York"), ("ph", "Philadelphia"), ("cl", "Cleveland"), ("ri", "Richmond"), ("at", "Atlanta"),
             ("ch", "Chicago"), ("sl", "St. Louis"), ("mi", "Minneapolis"), ("kc", "Kansas City"), ("da", "Dallas"), ("sf", "San Francisco")]
CODES = [c for c, _ in DISTRICTS]

# JustHodl's own word lists (no licensed dictionary). Growth words against weakness words.
POS = re.compile(r"\b(increas(?:e|ed|es|ing)|grew|grow(?:s|ing|th)|expan(?:d|ded|ding|ds|sion)|strong(?:er|ly|est)?|robust|solid|improv(?:e|ed|es|ing|ement)|"
                 r"rose|ris(?:e|es|ing|en)|gain(?:s|ed|ing)?|firm(?:ed|er|ing)|healthy|brisk|accelerat\w*|picked up|pick(?:ing)? up|rebound\w*|recover(?:ed|y|ing)|"
                 r"upturn|optimis\w*|buoyant|vigorous|upbeat|surg(?:e|ed|ing)|boom\w*)\b", re.I)
NEG = re.compile(r"\b(declin(?:e|ed|es|ing)|decreas(?:e|ed|es|ing)|weak(?:er|ened|ening|ness|ly|est)?|slow(?:ed|ing|er|ly|down|downs|est)?|"
                 r"soft(?:er|ened|ening|ness)|fell|fall(?:s|ing|en)?|drop(?:ped|s|ping)?|contract(?:ed|ion|ing)|sluggish|deteriorat\w*|layoffs?|laid off|"
                 r"cutbacks?|pessimis\w*|depress(?:ed|ion)|downturn|recession\w*|struggl\w*|uncertain\w*|subdued|stagnant|stall(?:ed|ing)?|"
                 r"plung\w*|tumbl\w*|worsen\w*|bankrupt\w*|distress\w*)\b", re.I)
TOPICS = [("labor", "Jobs and wages", re.compile(r"\b(employ\w*|hiring|hire[sd]?|labor|jobs?|wages?|workers?|staff\w*|payrolls?|headcount)\b", re.I)),
          ("prices", "Prices", re.compile(r"\b(prices?|inflation\w*|costs?|pricing)\b", re.I)),
          ("consumer", "Consumer spending", re.compile(r"\b(consumer\w*|retail\w*|spending|tourism|travel|auto(?:mobile)? sales|vehicle sales|restaurants?)\b", re.I)),
          ("manufacturing", "Manufacturing", re.compile(r"\b(manufactur\w*|factor(?:y|ies)|industrial|production|orders?)\b", re.I)),
          ("realestate", "Real estate and building", re.compile(r"\b(real estate|housing|homes?|construction|residential|commercial property|rents?|mortgage\w*)\b", re.I)),
          ("banking", "Loans and credit", re.compile(r"\b(loans?|lending|credit|banks?|banking|deposits?|delinquenc\w*)\b", re.I)),
          ("energy", "Energy, farms and mining", re.compile(r"\b(energy|oil|natural gas|drilling|mining|agricultur\w*|farm\w*|crops?|ranch\w*)\b", re.I))]
RECESSION = re.compile(r"\brecession\w*\b", re.I)
UNCERTAIN = re.compile(r"\buncertain\w*\b", re.I)


def page_text(raw):
    """the report's own paragraphs from a Minneapolis Fed archive page (text in the rich-text area, before the footer)"""
    t = raw if isinstance(raw, str) else raw.decode("utf-8", "replace")
    a = t.find("i9-c-rich-text-area")
    if a < 0:
        a = t.find("<main")
    b = t.find("i9-c-footer", a if a >= 0 else 0)
    if a >= 0:
        a = t.find(">", a) + 1
    if b > 0:
        b = t.rfind("<", 0, b)
    part = t[a if a >= 0 else 0:b if b > 0 else len(t)]
    paras = re.findall(r"<p[^>]*>(.*?)</p>", part, re.S | re.I)
    out = []
    for p in paras:
        s = html.unescape(re.sub(r"<[^>]+>", " ", p))
        s = re.sub(r"\s+", " ", s).strip()
        if len(s) >= 40:
            out.append(s)
    if len(out) < 2:
        # some years are laid out without paragraphs (line breaks, preformatted text): read the area line by line
        body = re.sub(r"<script.*?</script>|<style.*?</style>", " ", part, flags=re.S | re.I)
        body = re.sub(r"(?i)</div>|</li>|</h\d>|</pre>|</td>|<pre[^>]*>", "\n\n", body)
        body = re.sub(r"(?i)<br\s*/?>", "\n", body)
        body = html.unescape(re.sub(r"<[^>]+>", " ", body))
        lines = [re.sub(r"[ \t\r\f\v]+", " ", x).strip() for x in body.split("\n")]
        merged, cur = [], ""
        for x in lines:
            if not x:
                if cur:
                    merged.append(cur)
                cur = ""
                continue
            cur = (cur + " " + x).strip()
        if cur:
            merged.append(cur)
        alt = [x for x in merged if len(x) >= 40]
        if sum(len(x) for x in alt) > sum(len(x) for x in out):
            out = alt
    return "\n".join(out)


def sentences(text):
    return [s for s in re.split(r"(?<=[.!?])\s+(?=[A-Z])", text or "") if len(s) > 15]


def net(p, n):
    return None if p + n < 3 else round(100.0 * (p - n) / (p + n), 1)


def score(text):
    """{tone, words, topics {key: tone}, recession, uncertain} for one district's text"""
    if not text:
        return None
    p, n = len(POS.findall(text)), len(NEG.findall(text))
    tp = {k: [0, 0] for k, _, _ in TOPICS}
    for s in sentences(text):
        sp, sn = len(POS.findall(s)), len(NEG.findall(s))
        if not sp and not sn:
            continue
        for k, _, rx in TOPICS:
            if rx.search(s):
                tp[k][0] += sp
                tp[k][1] += sn
    return {"tone": net(p, n), "pos": p, "neg": n, "words": len(text.split()), "topics": {k: net(a, b) for k, (a, b) in tp.items()},
            "recession": len(RECESSION.findall(text)), "uncertain": len(UNCERTAIN.findall(text))}


def mean(xs):
    xs = [x for x in xs if x is not None]
    return round(sum(xs) / len(xs), 1) if xs else None


def national(month, texts):
    """one report: {month, tone, topics, districts {code: tone}, recession, uncertain, summary_tone}"""
    sc = {c: score(texts.get(c)) for c in CODES}
    got = {c: s for c, s in sc.items() if s and s["tone"] is not None}
    if len(got) < 8:
        return None
    su = score(texts.get("su"))
    return {"m": month, "tone": mean([s["tone"] for s in got.values()]),
            "topics": {k: mean([s["topics"].get(k) for s in got.values()]) for k, _, _ in TOPICS},
            "d": {c: s["tone"] for c, s in got.items()},
            "dt": {c: s["topics"] for c, s in got.items()},
            "recession": sum(s["recession"] for s in got.values()) + ((su or {}).get("recession") or 0),
            "uncertain": sum(s["uncertain"] for s in got.values()) + ((su or {}).get("uncertain") or 0),
            "summary": (su or {}).get("tone"), "n": len(got)}


def pct_rank(vals, v):
    vals = [x for x in vals if x is not None]
    if len(vals) < 10 or v is None:
        return None
    return round(100.0 * sum(1 for x in vals if x < v) / len(vals), 1)


def with_ranks(reports):
    """each report's tone against every report before it (no look-ahead), and its change on the report a year earlier"""
    out = []
    for i, r in enumerate(reports):
        r = dict(r)
        r["pct"] = pct_rank([x["tone"] for x in reports[:i]], r["tone"])
        ago = [x for x in reports[:i] if x["m"] <= shift(r["m"], -12)]
        r["chg_1y"] = round(r["tone"] - ago[-1]["tone"], 1) if ago and r["tone"] is not None and ago[-1]["tone"] is not None else None
        out.append(r)
    return out


def shift(m, k):
    y, mo = int(m[:4]), int(m[5:7]) + k
    while mo <= 0:
        mo += 12
        y -= 1
    while mo > 12:
        mo -= 12
        y += 1
    return "%04d-%02d" % (y, mo)


def forward_return(closes, m, months):
    """S&P 500 return from the report month's last close to the close `months` later ({YYYY-MM: month-end close})"""
    a, b = closes.get(m), closes.get(shift(m, months))
    return None if not a or not b else 100.0 * (b / a - 1)


def recession_within(rec, m, months):
    """True if a recession month (USREC = 1) starts within the next `months` after a month that was not in recession"""
    if rec.get(m) == 1:
        return None
    return any(rec.get(shift(m, k)) == 1 for k in range(1, months + 1))


def test(reports, closes, rec, split="2006-01", low=20):
    """rule fixed on the early years: a report in the lowest `low` percent of tone so far. Recession within 12 months and S&P 500 six
    months on, after low readings against every other report, early years and late years apart."""
    out = {}
    for name, lo, hi in (("early", "0000", split), ("late", split, "9999")):
        rs = [r for r in reports if lo <= r["m"] < hi and r.get("pct") is not None]
        lowr = [r for r in rs if r["pct"] <= low]
        rest = [r for r in rs if r["pct"] > low]

        def rate(xs):
            v = [recession_within(rec, x["m"], 12) for x in xs]
            v = [x for x in v if x is not None]
            return (round(100.0 * sum(v) / len(v)), len(v)) if v else (None, 0)

        def ret(xs):
            v = [forward_return(closes, x["m"], 6) for x in xs]
            v = [x for x in v if x is not None]
            return (round(sum(v) / len(v), 1), round(100.0 * sum(1 for x in v if x > 0) / len(v)), len(v)) if v else (None, None, 0)
        rl, rn = rate(lowr)
        ro, on = rate(rest)
        al, ul, nl = ret(lowr)
        ao, uo, no = ret(rest)
        out[name] = {"from": rs[0]["m"] if rs else None, "to": rs[-1]["m"] if rs else None, "low_reports": len(lowr), "other_reports": len(rest),
                     "recession_after_low": rl, "recession_after_other": ro, "spx6_after_low": al, "spx6_up_after_low": ul,
                     "spx6_after_other": ao, "spx6_up_after_other": uo, "spx_n_low": nl, "spx_n_other": no}
    e, l = out["early"], out["late"]
    holds = lambda k1, k2, sign: all(x[k1] is not None and x[k2] is not None and (x[k1] - x[k2]) * sign > 0 for x in (e, l))
    out["warns_of_recession"] = holds("recession_after_low", "recession_after_other", 1)
    out["low_beats_for_stocks"] = holds("spx6_after_low", "spx6_after_other", 1)
    return out


def district_table(reports):
    last = reports[-1]
    prev = reports[-2] if len(reports) > 1 else {"d": {}}
    ago = [x for x in reports if x["m"] <= shift(last["m"], -12)]
    ago = ago[-1] if ago else {"d": {}}
    rows = []
    for c, name in DISTRICTS:
        v = last["d"].get(c)
        hist = [x["d"].get(c) for x in reports if x["d"].get(c) is not None]
        rows.append([c, name, v, None if v is None or prev["d"].get(c) is None else round(v - prev["d"][c], 1),
                     None if v is None or ago["d"].get(c) is None else round(v - ago["d"][c], 1), pct_rank(hist[:-1], v),
                     (last.get("dt") or {}).get(c) or {}])
    return rows


DISTRICT_COLS = ["code", "district", "tone", "chg_last", "chg_1y", "pct_since_1970", "topics"]


def read_line(doc):
    r = (doc.get("latest") or {})
    if not r:
        return ""
    t = doc.get("test") or {}
    pc = r.get("pct")
    mood = "weak" if pc is not None and pc <= 20 else "soft" if pc is not None and pc <= 40 else "firm" if pc is not None and pc >= 60 else "middling"
    s = "The %s Beige Book reads %s: tone %+.1f on a scale of -100 to +100" % (r.get("label") or r.get("m"), mood, r.get("tone") or 0)
    if pc is not None:
        s += ", warmer than %d%% of the reports before it since 1970" % int(round(pc))
    if r.get("chg_1y") is not None:
        s += ", %+.1f on a year" % r["chg_1y"]
    s += "."
    late = t.get("late") or {}
    if late.get("recession_after_low") is not None:
        s += " Since 2006, a recession began within a year after %s%% of the weakest fifth of reports, against %s%% after the rest." % (late["recession_after_low"], late["recession_after_other"])
    return s
