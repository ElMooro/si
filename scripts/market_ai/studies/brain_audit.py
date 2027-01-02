#!/usr/bin/env python3
"""brain_audit - how much of the brain really reaches the market AI, in counts only. Prints no word of any note, no title and no field value."""
from collections import Counter
from datetime import datetime, timezone
import pathlib
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import brain as B  # noqa: E402
import claims as N  # noqa: E402
import ideas as I  # noqa: E402
import store as S  # noqa: E402

ns, why = B.raw_notes()
print("notes", len(ns), why)
SAFE = re.compile(r"^[A-Za-z_]{1,24}$")
print("fields", Counter(k for n in ns for k in n if SAFE.match(k)).most_common(40))
print("kinds", Counter(k if SAFE.match(k) else "?" for k in (str(n.get("kind") or n.get("type") or "-") for n in ns)).most_common(20))
mo = Counter(datetime.fromtimestamp(int(n.get("created") or 0) / 1000, timezone.utc).strftime("%Y-%m") for n in ns)
print("months", sorted(mo.items()))
print("days with most", [c for _, c in Counter(int(n.get("created") or 0) // 86400000 for n in ns).most_common(6)])
T = [str(n.get("text") or "") for n in ns]
print("other text fields", {k: sum(isinstance(n.get(k), str) and len(n[k]) > 40 for n in ns) for k in set(k for n in ns for k in n) if SAFE.match(k)})
L = [len(t.split()) for t in T]
print("words in all", sum(L), "buckets", {b: sum(a <= x < z for x in L) for b, a, z in (("0", 0, 1), ("1-5", 1, 6), ("6-15", 6, 16), ("16-40", 16, 41), ("41-100", 41, 101), ("101-300", 101, 301), ("301-1000", 301, 1001), ("1000+", 1001, 10**9))})
print("words by bucket", {b: sum(x for x in L if a <= x < z) for b, a, z in (("1-15", 1, 16), ("16-40", 16, 41), ("41-100", 41, 101), ("101-300", 101, 301), ("301-1000", 301, 1001), ("1000+", 1001, 10**9))})
uniq = Counter(re.sub(r"\W+", " ", t.lower()).strip() for t in T)
print("different texts", len(uniq), "copies", sum(c - 1 for c in uniq.values()))
MORE = {"fed": r"\b(?:fed|fomc|powell|qe|qt|federal reserve|central banks?)\b", "liquidity": r"\bliquidity\b", "plumbing": r"\b(?:repo|sofr|collateral|dealers?|eurodollars?|funding|swap lines?|cross[- ]currency|basis)\b", "bank": r"\bbanks?\b", "option": r"\b(?:gamma|options?|puts?|calls?|delta|vanna|charm)\b",
        "technical": r"\b(?:rsi|macd|moving average|[0-9]+ ?(?:dma|ma|ema|sma)|support|resistance|breakout|wyckoff|fibonacci|divergence|volume|trend ?line|head and shoulders)\b", "recession": r"\brecession\b", "crisis": r"\b(?:crisis|crash|2008|bubble)\b", "valuation": r"\b(?:p/?e|valuation|cape|buffett indicator)\b",
        "earnings": r"\bearnings\b", "ticker": r"\$[A-Z]{1,5}\b|\b(?:NASDAQ|NYSE|AMEX|TVC|FRED|CBOE|INDEX|ECONOMICS):[A-Z0-9]+", "url": r"https?://", "number": r"\d", "year": r"\b(?:19|20)\d\d\b", "definition": r"\b(?:is|are|means|refers to|measures?)\b", "code": r"[{};]\s*$|=>|function|ta\.", "nonlatin": r"[\u0600-\u06ff\u0400-\u04ff\u4e00-\u9fff]",
        "ratio": r"\b[A-Z0-9:.]+/[A-Z0-9:.]+\b", "quarter end": r"\b(?:quarter|year|month)[- ]end\b", "positioning": r"\b(?:cot|positioning|short interest|net (?:long|short))\b", "breadth": r"\b(?:breadth|advance|decliners?|new (?:highs|lows)|mcclellan)\b"}
MORE = {k: re.compile(v, re.I if k not in ("ratio",) else 0) for k, v in MORE.items()}
top = Counter(); res = Counter(); reach = Counter(); subj = Counter(); wordsby = Counter(); pairn = 0
for n, t in zip(ns, T):
    v = bool(B.video_of(n))
    ks = {k for rx, k in I.SUBJECTS if rx.search(t)}
    for k in ks:
        subj[k] += 1
    for k, rx in MORE.items():
        top[k] += bool(rx.search(t))
    r = bool(I.market_ideas(t)); s = bool(I.stock_ideas(t))
    try:
        f = bool(N.facts(t, None, True)) or bool(N.findings(t))
    except Exception:
        f = False
    reach["video" if v else "rule" if r else "fact" if f else "trait only" if s else "nothing"] += 1
    wordsby["video" if v else "rule" if r else "fact" if f else "trait only" if s else "nothing"] += len(t.split())
    if not v and not r and not f:
        nw = len(t.split()); any_known = bool(ks) or any(MORE[k].search(t) for k in ("fed", "liquidity", "plumbing", "bank", "option", "technical", "recession", "crisis", "valuation", "earnings", "ticker", "ratio", "positioning", "breadth"))
        mv = bool(I.UP.search(t) or I.DOWN.search(t))
        w = "empty" if nw == 0 else "under 6 words" if nw < 6 else "no market word known" if not any_known else "market words, no series known" if not ks else "one series, no move" if len(ks) == 1 and not mv else "one series, a move" if len(ks) == 1 else "two or more series, no move" if not mv else "two or more series and a move, no if-then found"
        res[w] += 1
print("reaches", dict(reach), "words", dict(wordsby))
print("why the rest gives no rule", res.most_common())
print("topics", top.most_common())
print("series named", subj.most_common(60))
print("sentences", sum(sum(1 for _ in I.sentences(t)) for t in T))
