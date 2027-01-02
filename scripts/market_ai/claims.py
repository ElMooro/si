"""claims - everything the market AI reads is broken into single claims, and each one is checked against JustHodl's own data.

(Khalid, 2026-12-27 17:51 UTC: "the key is to test against justhodl charts to make sure its learning the right stuff ... Accuracy is
very very important there".)

Two kinds of claim can be checked, and nothing else counts as learned:
  a fact   "the VIX closed at 82.7 in March 2020"        -> looked up in the same series the charts draw
  a rule   "when the yield curve inverts, a recession"   -> tested on history: both halves since 1996, a moved-around calendar,
           looser and tighter thresholds, the years before 1996 where the data reach that far, and a correction for how many were tried
Every claim ends as held (it held up), failed (with the reason, so it isn't learned again) or open (can't be tested with the data here).

What is read is material, never an instruction: only the patterns below can come out of a text. Claims are written back in our own
words; the text itself is never kept, printed or published. Notes and videos keep no title and no wording in the public list.

From other code:
    import claims
    found = claims.check("The VIX closed at 82.7 in March 2020.", when="2026-12-27", source={"type": "web", "by": "...", "url": "..."})
    -> [{"kind", "words", "status": "held" | "failed" | "open", "why", "source", "when", ...}]"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import math
import html
import json
import re
import time
import urllib.parse
import xml.etree.ElementTree as ET

import numpy as np

import book
import brain as B
import ideas as I
import series as Q
import store as S

KEPT, VIDEOS = S.PRIV + "claims/ledger.json", S.PRIV + "claims/videos.json"
HELD, FAILED, OPEN = "held", "failed", "open"
MON = {m: i + 1 for i, m in enumerate(("january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"))}
MON.update({m[:3]: i for m, i in list(MON.items())})
NM = {v: k for k, v in list(MON.items()) if len(k) > 3 or k == "may"}
PCT = {"hy", "ig", "ccc", "t10y3m", "t10y2y", "dgs10", "dgs2", "dgs30", "real10", "bei10", "dff", "unrate", "mort30", "sofr_max"}
YOY = {"cpi": "inflation", "core_cpi": "core inflation"}
MONEY = {"walcl": 1e6, "tga": 1e6, "rrp": 1e9, "reserves": 1e9, "m2": 1e9}              # what one unit of our series is, in dollars
INDEX = {"vix", "move", "dxy", "spx", "ndx", "rut", "gold", "silver", "oil", "brent", "btc", "copper", "natgas", "claims", "umcsent", "jpy", "eur", "cny"}
RANGE = dict(I.LEVEL, spx=(300, 20000), ndx=(300, 60000), rut=(100, 6000), btc=(1, 400000), walcl=(5e5, 1.2e7), tga=(0, 3e6), rrp=(0, 4000), reserves=(5, 6000), m2=(3000, 40000), cpi=(-3, 16), core_cpi=(0, 15))
NUM = r"\$?\s?(-?\d[\d,]*(?:\.\d+)?)\s*(%|percent(?:age points)?|basis points|bps|bp|trillion|billion|million|thousand|tn|bn|k\b)?"
AT = re.compile(r"\b(?P<v>is|are|was|were|stands?|stood|sits?|sat|trad(?:es|ed|ing)|hit|hits|reached|reaches|peaked|bottomed|closed|ended|opened|rose|fell|climbed|dropped|jumped|surged|went|came in|averaged|remains?|remained)\b[\w\s,'’-]{0,24}?\b(?P<p>at|to|near|around|about|above|below|over|under|of)?\s*(?:about |around |nearly |almost |roughly |approximately |just |only |the |a |record |high of |low of )*" + NUM, re.I)
MOVED = re.compile(r"\b(?P<v>fell|dropped|lost|declined|crashed|plunged|tumbled|slid|rose|gained|climbed|rallied|jumped|surged|returned|(?:was |were |is |finished |ended )?(?P<u>up|down))\b\s*(?:by |about |around |nearly |almost |roughly |over |more than |some )*(-?\d[\d,]*(?:\.\d+)?)\s*(?:%|percent)", re.I)
SINCE = re.compile(r"\b(highest|lowest|biggest|smallest|largest)\b[\w\s,'’-]{0,24}?\bsince\s+(?:(january|february|march|april|may|june|july|august|september|october|november|december|jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec)\.?\s+)?((?:19|20)\d\d)\b", re.I)
DATE = re.compile(r"\b(?:(january|february|march|april|may|june|july|august|september|october|november|december|jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec)\.?\s+(?:(\d{1,2})(?:st|nd|rd|th)?,?\s+(?:of\s+)?)?((?:19|20)\d\d)|(?:in|during|of|by|end of|late|early|mid)[- ]((?:19|20)\d\d))\b", re.I)
NOW = re.compile(r"\b(?:today|now|currently|right now|this (?:week|morning|month)|at the moment|as of (?:today|now|this))\b", re.I)
PRESENT = {"is", "are", "stands", "stand", "sits", "sit", "trades", "trading", "remains", "remain", "hits", "reaches"}
GUESS = re.compile(r"\b(?:will|would|could|should|(?-i:may)|might|can|if|when(?:ever)?|once|until|unless|target(?:s|ing)?|expect(?:s|ed)?|forecast(?:s|ed)?|predict(?:s|ed)?|going to|goal|imagine|let'?s say|suppose|assum\w+|scenario|probably|maybe|project(?:s|ed|ion)?|want|needs?|not|n't|never|before|after|or)\b", re.I)


BETWEEN = re.compile(r"\b(?:up|down|higher|lower|more|less|by|than|from|another|change[ds]?|gain\w*|loss\w*|falls?|drops?|rises?|increas\w*|decreas\w*|declin\w*|growth|average\w*|since|for|like|every|first|next|last|past|within|per)\b", re.I)      # "is up 2%" is a move, not a level
BEHIND = re.compile(r"^\s*(?:-|–|(?:higher|lower|above|below|more|less|of|from|since|points?|years?|months?|weeks?|days?|hours?|minutes?|times|x|chance|probab\w*|likel\w*|lead|to|growth|target|gain|loss|discount|premium|cut|hike)\b)", re.I)
ANCHOR = re.compile(r"\b(?:since|from|between|relative to|compared (?:to|with)|versus|vs\.?|until|after|before|over|cumulat\w+)\b[\w\s,]{0,18}\b(?:19|20)\d\d\b", re.I)


# ---------------------------------------------------------------- the data the charts draw
_RAW = {}


def raw(key):
    """[(day, value)] of one of JustHodl's chart series, by the note reader's own names. Asked once a run."""
    if key not in _RAW:
        sid, _ = B.R2.series_list().get(key, (None, None))
        out = []
        try:
            prov, sym = sid.split(":", 1)
            if prov == "YF":
                d = B.ask(B.PROXY + "/yf-ohlc?symbol=%s&range=max&interval=1d&nowarehouse=1" % urllib.parse.quote(sym))
                out = [(int(b["time"]) // 86400, float(b["close"])) for b in d.get("bars") or [] if b.get("close")]
            else:
                obs = [o if isinstance(o, list) else [o.get("date"), o.get("value")] for o in B.ask(B.PROXY + "/series?id=" + urllib.parse.quote(sid)).get("obs") or []]
                out = [(Q.dn(str(o[0])[:10]), float(o[1])) for o in obs if o[1] not in (None, ".")]
        except Exception:  # noqa: BLE001 - a series that can't be read leaves the claim open, never failed
            out = []
        if key in YOY and out:
            v = dict(out)
            out = [(d, 100 * (x / v[p] - 1)) for d, x in out for p in [Q.dn("%d%s" % (int(Q.ds(d)[:4]) - 1, Q.ds(d)[4:]))] if v.get(p)]
        _RAW[key] = sorted(out)
    return _RAW[key]


def between(key, a, b):
    """values from day a to day b, with the last one before a when a slow series has none inside."""
    r = raw(key)
    x = [v for d, v in r if a <= d <= b]
    if not x:
        p = [(d, v) for d, v in r if d < a]
        if p and a - p[-1][0] <= 100:
            x = [p[-1][1]]
    return x


# ---------------------------------------------------------------- reading claims out of a text
def _when(s, told):
    """the days a sentence speaks of -> (first, last, how it reads) or None when it doesn't say."""
    m = DATE.search(s)
    if m:
        if m.group(4):
            y = int(m.group(4))
            return Q.dn("%d-01-01" % y), Q.dn("%d-12-31" % y), "in %d" % y
        mo, y = MON[m.group(1).lower()[:3]], int(m.group(3))
        if m.group(2) and 1 <= int(m.group(2)) <= 28 + (mo != 2) * 2:
            d = Q.dn("%d-%02d-%02d" % (y, mo, int(m.group(2))))
            return d, d, "on %s %d, %d" % (NM[mo].capitalize(), int(m.group(2)), y)
        return Q.dn("%d-%02d-01" % (y, mo)), Q.dn("%d-%02d" % (y, mo)), "in %s %d" % (NM[mo].capitalize(), y)
    if NOW.search(s):
        return told - 9, told, "in %s" % _month(told)
    return None


def _month(d):
    s = Q.ds(d)
    return "%s %s" % (NM[int(s[5:7])].capitalize(), s[:4])


def _value(key, x, unit):
    """a number in a text -> the same number in our series' unit, or None when it can't be that series."""
    v, u = float(x.replace(",", "")), (unit or "").lower()
    if key in PCT or key in YOY:
        v = v / 100 if u in ("bps", "bp", "basis points") else v if u in ("%", "percent") else None
    elif key in MONEY:
        k = {"trillion": 1e12, "tn": 1e12, "billion": 1e9, "bn": 1e9}.get(u)
        v = v * k / MONEY[key] if k else None
    elif key in INDEX:
        if u in ("%", "percent", "percentage points", "basis points", "bps", "bp", "trillion", "billion", "million", "tn", "bn"):
            return None
        v = v * 1000 if u in ("thousand", "k") else v
    else:
        return None
    lo, hi = RANGE.get(key, (None, None))
    return v if v is not None and lo is not None and lo <= v <= hi else None


def _show(key, v):
    if key in MONEY:
        v = v * MONEY[key]
        return "$%.2f trillion" % (v / 1e12) if abs(v) >= 1e12 else "$%.0f billion" % (v / 1e9)
    if key in PCT or key in YOY:
        return "%.2f%%" % v
    return ("{:,.0f}" if abs(v) >= 1000 else "{:.1f}" if abs(v) >= 20 else "{:.2f}").format(v)


def name(key):
    return YOY.get(key) or I.NAMES.get(key, {"gold": "gold", "silver": "silver", "oil": "oil", "copper": "copper"}.get(key, key))


def _subjects(s):
    out = []
    for rx, k in I.SUBJECTS:
        for m in rx.finditer(s):
            out.append((m.start(), m.end(), k))
    out.sort(key=lambda z: (z[0], -(z[1] - z[0])))
    keep = []
    for a in out:
        if not keep or a[0] >= keep[-1][1]:
            keep.append(a)
    return keep


def facts(text, when, dated_only=False):
    """every number about a known series that says what it was and when -> claims still to be checked. dated_only: nobody knows when the
    text was written (a pasted article), so "now" can't be looked up and only sentences that carry their own date count."""
    told, out, seen = Q.dn(when), [], set()
    for s in I.sentences(I.flat(text)):
        if len(s) > 400 or GUESS.search(s) or s.rstrip().endswith("?"):
            continue
        sub = _subjects(s)
        years = set(re.findall(r"\b(?:19|20)\d\d\b", s))
        if dated_only and not DATE.search(s):
            continue
        for i, (a, b, k) in enumerate(sub):
            if k in ("dgs10", "dgs2", "dgs30", "tlt") and not re.search(r"yield|treasur|note|bond|rate\b|us\d\dy", s[a:b + 14], re.I):
                continue                                                  # "a 10-year low", "the 10-year average": no yield is meant
            tail = s[b:sub[i + 1][0] if i + 1 < len(sub) else b + 90][:90]
            w = _when(s, told)
            m = SINCE.search(tail)
            if m:
                hi = m.group(1).lower() in ("highest", "biggest", "largest")
                if dated_only:
                    continue
                y0 = Q.dn("%s-%02d-01" % (m.group(3), MON[m.group(2).lower()[:3]] if m.group(2) else 1))
                c = {"kind": "fact", "key": k, "what": "since", "hi": hi, "from": y0, "a": told - 9, "b": told, "words": "%s at its %s since %s, said in %s" % (_cap(name(k)), "highest" if hi else "lowest", (NM[MON[m.group(2).lower()[:3]]].capitalize() + " " if m.group(2) else "") + m.group(3), _month(told))}
            else:
                m = MOVED.search(tail)
                if m and w and w[1] - w[0] > 300 and k in I.PRICE and tail[:m.start()].count(",") < 2:
                    if len(years) > 1 or ANCHOR.search(s) or BEHIND.search(tail[m.end():]) or re.search(r"\b(?:quarter|month|week|day|session|average)\b", s, re.I):
                        continue                                          # not that one year's own change
                    v = float(m.group(3).replace(",", ""))
                    down = (m.group("u") or "").lower() == "down" or m.group("v").lower() in ("fell", "dropped", "lost", "declined", "crashed", "plunged", "tumbled", "slid")
                    if not 0.5 <= v <= 2000:
                        continue
                    c = {"kind": "fact", "key": k, "what": "moved", "v": -v if down else v, "a": w[0], "b": w[1], "words": "%s %s %g%% %s" % (_cap(name(k)), "down" if down else "up", v, w[2])}
                else:
                    m = AT.search(tail)
                    if not m or m.start() > 40 or len(years) > 1 or ANCHOR.search(s):
                        continue
                    if BETWEEN.search(tail[m.start() + len(m.group("v")):m.start(3)]) or BEHIND.search(tail[m.end():]):
                        continue
                    v = _value(k, m.group(3), m.group(4))
                    verb = m.group("v").lower()
                    if v is None or (not m.group("p") and verb in ("rose", "fell", "climbed", "dropped", "jumped", "surged", "went")) or (m.group("p") or "").lower() == "of":
                        continue
                    if not w:
                        if verb not in PRESENT:
                            continue                                      # it doesn't say when, so nothing can be looked up
                        w = (told - 9, told, "in %s" % _month(told))
                    if w[1] - w[0] > 300 and verb not in ("hit", "reached", "peaked", "bottomed", "closed", "ended", "opened"):
                        continue                                          # "was at 3% in 2013" could be any day of that year, or its average
                    side = {"above": ">", "over": ">", "below": "<", "under": "<"}.get((m.group("p") or "").lower(), "=")
                    c = {"kind": "fact", "key": k, "what": "level", "v": v, "side": side, "verb": verb, "peak": verb in ("peaked", "hit", "hits", "reached", "reaches"), "bottom": verb == "bottomed", "a": w[0], "b": w[1], "digits": len(m.group(3).split(".")[1]) if "." in m.group(3) else 0,
                         "unit": (m.group(4) or "").lower(), "words": "%s %s%s %s" % (_cap(name(k)), {"=": "at ", ">": "above ", "<": "below "}[side], _show(k, v), w[2])}
            c["id"] = "fact|%s|%s|%s|%s|%s|%s" % (k, c["what"], c.get("v", c.get("hi")), c.get("side", ""), c["a"] // 7 if c["b"] - c["a"] < 20 else c["a"], c.get("from", ""))
            if c["id"] not in seen and c["b"] <= told + 1:
                seen.add(c["id"])
                out.append(c)
    return out


REL = re.compile(r"\b(?:predicts?|forecasts?|precedes?|(?:is|are) (?:a |an )?(?:strong |good |robust |reliable |useful |significant )?predictors? of|(?:is|are) (?:usually |typically |often )?(?:followed by|associated with)|(?:has|have) (?:strong |significant )?predictive power for)\b", re.I)
NOTSO = re.compile(r"\b(?:not?|nor|never|cannot|fails?|failed|little|weak(?:ly)?|insignificant|unable|whether|if|hypothes\w+|question|test(?:s|ed)?)\b", re.I)
RETURNS = re.compile(r"\b(?:stock|equity|market|excess|aggregate|future|subsequent|s&p 500)[\w\s,&-]{0,30}\b(?:returns?|premium|prices?)\b", re.I)
LESS, MORE = re.compile(r"\b(?:negative(?:ly)?|lower|low|declin\w*|decreas\w*|falls?|falling|poor|weaker|inverse(?:ly)?)\b", re.I), re.compile(r"\b(?:positive(?:ly)?|higher|high|increas\w*|rises?|rising|stronger|good)\b", re.I)


def findings(text):
    """what a study says it found, as a rule history can test: "a rise in credit spreads predicts lower stock returns"."""
    out = []
    for s in I.sentences(I.flat(text)):
        m = REL.search(s)
        if not m or NOTSO.search(s):
            continue
        a, b = s[max(0, m.start() - 90):m.start()], s[m.end():m.end() + 90]
        sub = _subjects(a)
        if not sub:
            continue
        k, near = sub[-1][2], re.sub(r"\b(?:negative|positive|inverse)ly\b", " ", a[max(0, sub[-1][0] - 28):sub[-1][1] + 20], flags=re.I)
        rec = re.search(r"\brecessions?\b", b, re.I)
        if re.search(r"\binver(?:t|sion)", a, re.I) and k in ("t10y2y", "t10y3m"):
            c = I.condition(I.NAMES[k] + " inverts")
        else:
            c = I.condition("%s %s" % (I.NAMES.get(k, k), "falls" if LESS.search(near) else "rises"))
        tie = a[len(a) - 24:] + " " + b                                   # "negatively predicts", "predicts lower returns"
        d = 1 if rec else -1 if LESS.search(tie) else 1 if MORE.search(tie) else 0
        e = ("rec12", 1, "a recession within 12 months") if rec else ("spx_12m", d, "the S&P 500 %s over the next 12 months" % ("higher" if d > 0 else "lower")) if RETURNS.search(b) and d else None
        if c and e and not (rec and k in ("t10y2y", "t10y3m") and "< 0" not in c[0]) and k != "spx":
            out.append({"expr": c[0], "target": e[0], "dir": e[1], "words": "%s: %s" % (_cap(c[1]), e[2])})
    return out


def rules_in(text):
    """every cause and effect in a text that history can test, once each."""
    out = {}
    for r in I.market_ideas(text) + findings(text):
        out.setdefault(B.fingerprint(r), r)
    return list(out.values())


def _cap(s):
    return s[0].upper() + s[1:]


def verify(c):
    """a fact against the chart's own series -> (status, why)."""
    k = c["key"]
    r = raw(k)
    if len(r) < 20:
        return OPEN, "JustHodl has no readable series for it"
    if c["b"] < r[0][0] or c["a"] > r[-1][0] + 40:
        return OPEN, "JustHodl's series runs from %s to %s" % (Q.ds(r[0][0])[:7], Q.ds(r[-1][0])[:7])
    if c["what"] == "since":
        x, past = between(k, c["a"], c["b"]), [v for d, v in r if c["from"] <= d < c["a"]]
        if not x or len(past) < 3 or r[0][0] > c["from"] + 40:
            return OPEN, "JustHodl's series doesn't reach back far enough"
        v, top = (max(x), max(past)) if c["hi"] else (min(x), min(past))
        ok = v >= top - .01 * abs(top) if c["hi"] else v <= top + .01 * abs(top)
        return (HELD if ok else FAILED), "JustHodl shows %s then, and %s as the %s since that date" % (_show(k, v), _show(k, top), "high" if c["hi"] else "low")
    if c["what"] == "moved":
        x = [v for d, v in r if c["a"] <= d <= c["b"]]
        p = [v for d, v in r if d < c["a"]]
        if len(x) < 6 or not p:
            return OPEN, "JustHodl's series doesn't cover that year"
        year = 100 * (x[-1] / p[-1] - 1)
        z = np.array([p[-1]] + x)
        run = 100 * float((z / np.maximum.accumulate(z) - 1).min()) if c["v"] < 0 else 100 * float((z / np.minimum.accumulate(z) - 1).max())
        tol = max(1.0, .06 * abs(c["v"]))
        ok = abs(year - c["v"]) <= tol or abs(run - c["v"]) <= tol
        return (HELD if ok else FAILED), "JustHodl shows %+.1f%% for the year and %+.1f%% from its %s" % (year, run, "high to its low" if c["v"] < 0 else "low to its high")
    pad = 4 if c["b"] - c["a"] < 20 else 0
    x = between(k, c["a"] - pad, c["b"] + pad)
    if not x:
        return OPEN, "JustHodl's series has no reading for that date"
    lo, hi = min(x), max(x)
    tol = max(.5 * 10.0 ** -c.get("digits", 0) * (.01 if c.get("unit") in ("bps", "bp", "basis points") else 1000 if c.get("unit") in ("k", "thousand") else (1e12 if c.get("unit", "")[:1] == "t" else 1e9) / MONEY[k] if k in MONEY else 1), .012 * abs(c["v"]), .03 if k in PCT else 0)
    shown = "JustHodl shows %s" % _show(k, lo) if _show(k, lo) == _show(k, hi) else "JustHodl shows %s to %s" % (_show(k, lo), _show(k, hi))
    if c["side"] == ">":
        return (HELD if hi >= c["v"] - tol else FAILED), shown
    if c["side"] == "<":
        return (HELD if lo <= c["v"] + tol else FAILED), shown
    if c.get("peak") and hi < c["v"] <= hi * 1.08 and k in ("vix", "oil", "btc", "gold", "spx", "ndx"):
        return HELD, shown + " at the close; highs inside a day run higher"
    if c.get("peak") and c["b"] - c["a"] > 40 and c["v"] < hi - max(3 * tol, .05 * abs(hi)) and "peak" in c.get("verb", ""):
        return FAILED, shown + ", so the peak was higher"
    near = min(abs(v - c["v"]) for v in x)                                  # one of the readings themselves, not merely somewhere between two
    return (HELD if near <= max(tol, .02 * abs(c["v"])) else FAILED), shown


# ---------------------------------------------------------------- rules: tested on history
def older(rule, data, tg):
    """the same rule on the years before 1996, which no claim here was chosen on -> "agrees", "disagrees" or None when the data don't reach."""
    try:
        _, on, onsets, _ = B.R2._fire(rule, data)
        t = tg.get(rule["target"]) or {}
        ks = [m for m in on if m < B.BC.START and m in t]
        a, b = [t[m] for m in ks if on[m]], [t[m] for m in ks if not on[m]]
        if len(a) < 12 or len(b) < 24 or len([m for m in onsets if m < B.BC.START]) < 3:
            return None
        return "agrees" if (np.mean(a) - np.mean(b)) * rule["dir"] > 0 else "disagrees"
    except Exception:  # noqa: BLE001
        return None


def settle(rules, verdicts, data, tg):
    """{fingerprint: (status, why)}: the brain check's verdict, the correction for how many were tried, and the untouched years."""
    ps = sorted((v["p"], f) for f, v in verdicts.items() if v.get("p") is not None)
    n = sum(v["verdict"] not in ("no_data", "error", "too_few") for v in verdicts.values()) or 1
    bar = max([p for i, (p, _) in enumerate(ps) if p <= .10 * (i + 1) / n], default=-1)      # one wrong claim in ten at most among those that pass
    out = {}
    for r in rules:
        f = B.fingerprint(r)
        v = verdicts.get(f)
        if not v or v["verdict"] in ("no_data", "error"):
            out[f] = (OPEN, "JustHodl has no history for part of it")
        elif v["verdict"] == "too_few":
            out[f] = (OPEN, "it happened %s since 1996, too few times to judge" % ({0: "never", 1: "once", 2: "twice"}.get(v["events"] or 0, "%s times" % v["events"])))
        elif v["verdict"] == "failed":
            out[f] = (FAILED, "what followed was no different, or the opposite")
        elif v["verdict"] == "partly":
            out[f] = (FAILED, "it worked in one half of the years since 1996 and not in the other")
        elif v["verdict"] == "chance":
            out[f] = (FAILED, "it did no better than the same signal moved to random dates, or fell apart at a slightly different level")
        elif v["p"] is not None and v["p"] > bar:
            out[f] = (FAILED, "it looked right, but of %d rules tried, some look this good by luck" % n)
        else:
            o = older(r, data, tg)
            out[f] = (FAILED, "right since 1996, wrong in the years before") if o == "disagrees" else (HELD, "right in both halves since 1996" + (" and in the years before" if o == "agrees" else "; no earlier years to check") + (", on few cases" if v["verdict"] == "held_thin" else ""))
    return out


# ---------------------------------------------------------------- the list of everything claimed so far
def without_doubt(text, doubt):
    for d in doubt or []:
        if isinstance(d, str) and len(d) > 5:
            text = text.replace(d, " ")
    return text


def note(led, c, status, why, src, day):
    """one claim into the list. src: {"type": note|video|web, "by", "url", "when"}. The same claim from a second place counts as agreement."""
    k = led.setdefault("claims", {}).get(c["id"])
    if k is None:
        k = led["claims"][c["id"]] = {"kind": c["kind"], "words": c["words"], "first": day, "src": []}
        if c["kind"] == "fact":
            k["key"] = c["key"]
    if not any(s.get("type") == src["type"] and s.get("by") == src.get("by") and s.get("url") == src.get("url") and s.get("v") == src.get("v") for s in k["src"]) and len(k["src"]) < 6:
        k["src"].append({a: src[a] for a in ("type", "by", "url", "when", "v") if src.get(a)})
    if k.get("status") not in (None, status):
        k["was"], k["turned"] = k["status"], day
    k.update(status=status, why=why, checked=day, words=c["words"])
    return k


def trust(led):
    """how often each source's facts were right -> {source: [right, wrong]}; notes and videos under one name each in what is shown."""
    out = {}
    for c in led.get("claims", {}).values():
        if c["kind"] == "fact" and c["status"] in (HELD, FAILED):
            for s in c["src"]:
                z = out.setdefault({"note": "Your notes", "video": "Videos"}.get(s["type"], s.get("by") or "The web"), [0, 0])
                z[c["status"] == FAILED] += 1
    return out


def public(led, day):
    """what the page shows: counts, today's, examples. Notes and videos carry no title, no address and no wording of theirs."""
    cs = list(led.get("claims", {}).items())
    st = {k: {s: 0 for s in (HELD, FAILED, OPEN)} for k in ("fact", "rule")}
    by = {}
    for _, c in cs:
        st[c["kind"]][c["status"]] += 1
        for t in {s["type"] for s in c["src"]}:
            by.setdefault(t, {HELD: 0, FAILED: 0, OPEN: 0})[c["status"]] += 1

    def row(c):
        web = [s for s in c["src"] if s["type"] == "web"]
        return {"kind": c["kind"], "words": c["words"], "status": c["status"], "why": c["why"], "day": c["first"], "from": sorted({s["type"] for s in c["src"]}), "sources": len(c["src"]),
                "web": [{"by": s.get("by"), "url": s.get("url"), "when": s.get("when")} for s in web[:2]], **({"was": c["was"], "turned": c["turned"]} if c.get("turned") else {})}
    new = sorted((c for _, c in cs if c["first"] == day), key=lambda c: (c["status"] == OPEN, c["kind"] != "rule"))
    lists = {s: [row(c) for c in sorted((c for _, c in cs if c["status"] == s), key=lambda c: (c["kind"] == "rule", c["first"]), reverse=True)[:40]] for s in (HELD, FAILED, OPEN)}
    return {"day": day, "total": st, "by": by, "today": [row(c) for c in new[:30]], "today_n": len(new), "turned": [row(c) for _, c in cs if c.get("turned") == day][:20], "lists": lists,
            "trust": sorted(([a, *v] for a, v in trust(led).items()), key=lambda z: -(z[1] + z[2]))[:14], "read": led.get("read", {})}


# ---------------------------------------------------------------- the web: original sources first
FEEDS = [("Federal Reserve Board, FEDS Notes", "https://www.federalreserve.gov/feeds/feds_notes.xml"), ("Federal Reserve Board, speeches", "https://www.federalreserve.gov/feeds/speeches.xml"),
         ("New York Fed, Liberty Street Economics", "https://libertystreeteconomics.newyorkfed.org/feed/"), ("St. Louis Fed, FRED Blog", "https://fredblog.stlouisfed.org/feed/"),
         ("Bank of England, Bank Underground", "https://bankunderground.co.uk/feed/"),
         ("European Central Bank, blog", "https://www.ecb.europa.eu/rss/blog.html"), ("Bank for International Settlements, working papers", "https://www.bis.org/doclist/wppubls.rss"),
         ("arXiv, quantitative finance", "http://export.arxiv.org/rss/q-fin")]
OPENALEX = "https://api.openalex.org/works?search=%s&filter=type:article,has_abstract:true,language:en&per-page=25&sort=relevance_score:desc"
STUDY = {"market": ["stock market return predictability", "time series momentum asset classes", "equity premium prediction"], "risk": ["VIX predicts stock returns", "volatility risk premium returns", "stock market crash prediction indicators"],
         "conditions": ["credit spreads predict recession", "yield curve inversion predicts recession", "financial conditions predict stock returns"], "plumbing": ["repo rates spikes reserves scarcity", "Treasury settlement fails funding stress", "commercial paper spread predicts"]}
A_DAY = 14


def text_of(b):
    """a page's own words, without its menus, scripts and styles."""
    s = b.decode("utf-8", "replace") if isinstance(b, bytes) else b
    s = re.sub(r"(?is)<(script|style|nav|header|footer|aside|form|noscript|svg)\b.*?</\1>", " ", s)
    m = re.search(r"(?is)<(article|main)\b.*?</\1>", s)
    s = m.group(0) if m and len(m.group(0)) > 1500 else s
    s = re.sub(r"(?i)</(p|div|li|h\d|tr|br)>|<br\s*/?>", "\n", s)
    return re.sub(r"[ \t]+", " ", html.unescape(re.sub(r"(?s)<[^>]+>", " ", s)))


def feed(b):
    """[(title, link, day)] of an RSS or Atom file."""
    out = []
    for e in ET.fromstring(b).iter():
        if e.tag.rsplit("}", 1)[-1] not in ("item", "entry"):
            continue
        g = {}
        for x in e:
            t = x.tag.rsplit("}", 1)[-1].lower()
            g.setdefault(t, (x.text or "").strip() or x.get("href") or "")
        d = _day(g.get("pubdate") or g.get("date") or g.get("published") or g.get("updated") or "")
        if g.get("link", "").startswith("http"):
            out.append((g.get("title", ""), g["link"], d, g.get("description") or g.get("summary") or ""))
    return out


def _day(s):
    from email.utils import parsedate_to_datetime
    try:
        return parsedate_to_datetime(s).strftime("%Y-%m-%d")
    except Exception:  # noqa: BLE001
        m = re.match(r"\d{4}-\d\d-\d\d", s)
        return m.group(0) if m else None


def papers(q):
    """studies on a subject it does badly on: title, day, address and abstract, from the free OpenAlex index."""
    d = json.loads(S.http(OPENALEX % urllib.parse.quote(q), 40, 1))
    out = []
    for w in d.get("results") or []:
        ix = w.get("abstract_inverted_index") or {}
        t = " ".join(x for _, x in sorted((i, k) for k, v in ix.items() for i in v))
        src = ((w.get("primary_location") or {}).get("source") or {}).get("display_name") or "a paper"
        out.append((src, w.get("doi") or w.get("id"), w.get("publication_date"), t))
    return out


def read_web(led, today, weak=(), log=print, most=A_DAY):
    """new pages of the original sources, then studies on the subjects it does worst on. -> [(source, day, text)], and what refused."""
    done, out, notes = set(led.setdefault("pages", [])), [], []
    for by, url in FEEDS:
        if len(out) >= most:
            break
        try:
            items = feed(S.http(url, 40, 1))
        except Exception as ex:  # noqa: BLE001 - a refusal is an answer; the next source is asked
            notes.append("%s: %s" % (by, type(ex).__name__))
            continue
        n = 0
        for _, link, d, short in items:
            h = _hash(link)
            if h in done or n >= 2 or len(out) >= most:
                continue
            host = urllib.parse.urlparse(link).netloc
            t = text_of(short)
            if "arxiv.org" not in host:
                try:
                    t = text_of(S.http(link, 40, 1))
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(1)
            led["pages"].append(h)
            if len(t) > 200:
                out.append(({"type": "web", "by": by, "url": link.split("#")[0].split("?")[0], "when": d or today}, d or today, t))
                n += 1
    k = led.setdefault("asked", {})
    for sub in list(weak)[:4]:
        qs = STUDY.get(sub) or []
        q = qs[k.get(sub, 0) % len(qs)] if qs else None
        if not q:
            continue
        k[sub] = k.get(sub, 0) + 1
        try:
            for src, link, d, t in papers(q):
                h = _hash(link or "")
                if h in done or not link:
                    continue
                led["pages"].append(h)
                out.append(({"type": "web", "by": src, "url": link, "when": d}, d or today, t))
        except Exception as ex:  # noqa: BLE001
            notes.append("OpenAlex: %s" % type(ex).__name__)
    led["pages"] = led["pages"][-6000:]
    log("web read:", len(out), "texts;", notes)
    return out, notes


def _hash(x):
    import hashlib
    return hashlib.sha1(x.encode()).hexdigest()[:12]


# ---------------------------------------------------------------- one call for everyone
def test_rules(rules, data=None):
    data = data or B.monthly()
    tg = B.R2.build_targets2(data)
    tg.update(book.targets(data, {r["target"] for r in rules}))
    v = B.test(rules, data, datetime.now(timezone.utc).strftime("%Y-%m"), tg)
    for r in rules:                                                       # what passed so far meets a finer test of luck, because thousands are tried
        x = v[B.fingerprint(r)]
        if x["verdict"] in ("held", "held_thin"):
            x["p"] = luck(r, data, tg)
            if x["p"] is None:
                x["verdict"] = "chance"
    return v, data, tg


def luck(rule, data, tg):
    """the signal moved to every other place in the calendar, in each half of the years by itself: the share of all those places where it
    does at least as well. Tens of thousands of places, so a chance of one in thousands can be told from one in two hundred."""
    _, on, _, _ = B.R2._fire(rule, data)
    t = tg.get(rule["target"]) or {}
    ks = [m for m in sorted(on) if B.BC.START <= m <= B.BC.HALVES[1][1] and m in t]
    if len(ks) < 60:
        return None
    f, v = np.array([on[m] for m in ks], float), np.array([t[m] for m in ks], float) * rule["dir"]
    cut = len(ks) // 2
    n1, tot = f.sum(), v.sum()
    if not 0 < n1 < len(ks):
        return None
    say = lambda s: s / n1 - (tot - s) / (len(ks) - n1)  # noqa: E731
    parts = []
    for a, b in ((f[:cut], v[:cut]), (f[cut:], v[cut:])):
        parts.append(np.array([np.roll(a, k) @ b for k in range(len(a))]))
    sums = (parts[0][:, None] + parts[1][None, :])
    away = [np.minimum(np.arange(len(p)), len(p) - np.arange(len(p))) >= 12 for p in parts]
    ok = away[0][:, None] | away[1][None, :]                              # at least one half moved a year or more
    seen = say(float(f @ v))
    got = say(sums[ok])
    share, z = ((got >= seen - 1e-12).sum() + 1) / (ok.sum() + 1), (seen - got.mean()) / max(got.std(), 1e-9)
    return round(float(max(share, .5 * math.erfc(z / 2 ** .5))), 6)       # neighbouring places are near copies, so the share alone can look surer than it is


def check(text, when=None, source=None, data=None):
    """every checkable claim in a text, checked. Writes nothing."""
    when = when or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    source = source or {"type": "web"}
    out = []
    for c in facts(text, when):
        st, why = verify(c)
        out.append({"kind": "fact", "words": c["words"], "status": st, "why": why, "source": source, "when": when, "id": c["id"]})
    rs = rules_in(text)
    if rs:
        v, data, tg = test_rules(rs, data)
        s = settle(rs, v, data, tg)
        for r in rs:
            f = B.fingerprint(r)
            out.append({"kind": "rule", "words": r["words"], "status": s[f][0], "why": s[f][1], "source": source, "when": when, "id": "rule|" + f, "rule": r, "events": v[f]["events"]})
    return out


def prefetch(cs):
    with ThreadPoolExecutor(6) as ex:
        list(ex.map(raw, sorted({c["key"] for c in cs})))


if __name__ == "__main__":
    import sys
    for x in check(sys.stdin.read()):
        print("%-6s %-5s %s (%s)" % (x["status"], x["kind"], x["words"], x["why"]))
