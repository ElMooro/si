"""Headline tone scoring for justhodl-news-sentiment, with no AI call.

Why this exists
───────────────
The engine used to send headlines to a paid Claude model. The standing
no-paid-AI policy (aws/shared/anthropic_shim.py) blocks that host and hands
back empty text, so every batch failed to parse and no stock was scored.
This module scores the same real FMP headlines with a fixed finance word list
instead, so the result is free, repeatable and explainable.

Method (finance-headline-lexicon v1)
────────────────────────────────────
* Word lists follow the spirit of Loughran and McDonald (2011): words that are
  positive or negative in a financial setting, not in everyday English. Words
  whose sign depends on context ("cut", "buy", "sell", "top", "fine",
  "contract", "liability", "tax") are left out on purpose.
* Fixed phrases are matched first ("price target raised", "misses estimates",
  "chapter 11") and count double, because they carry clearer news than one word.
* A negation word ("not", "no", "fails", "without", "never") within the three
  words before a positive match turns it negative ("fails to beat"). Negative
  matches are not flipped, since "no" before a bad word rarely makes good news.
* A headline phrased as a question counts half, since it reports no event.
* Headline tone = (positive hits - negative hits) / (positive + negative hits),
  or 0 when nothing matches.
* Stock score = mean headline tone over all of its headlines, in [-1, 1].
  Headlines with no tone words count as 0, so one loud headline among many
  quiet ones gives a small score.
* Signal: bullish at score >= 0.15, bearish at score <= -0.15, else neutral.
* Words from the company's own name are ignored ("Expand Energy" is not
  "expand"), and law-firm press releases that solicit investors for a class
  action count once per stock, since the same suit is often posted many times.
  A notice that does not name the stock (the feed sometimes files a firm's
  notice about another company under a ticker that shares a word with the
  firm's name, such as "Kaplan Fox" under FOX) is left out.
"""
from __future__ import annotations

import re

METHOD = "finance-headline-lexicon-v1"
SIGNAL_THRESHOLD = 0.15

POSITIVE_PHRASES = (
    "beats estimates", "beat estimates", "tops estimates", "top estimates",
    "beats expectations", "beat expectations", "tops expectations",
    "above expectations", "above estimates", "better than expected",
    "better-than-expected", "raises guidance", "raised guidance",
    "raises outlook", "raised outlook", "raises forecast", "raised forecast",
    "lifts guidance", "boosts guidance", "hikes guidance", "raises dividend",
    "raised dividend", "increases dividend", "dividend hike", "dividend increase",
    "price target raised", "raises price target", "raised price target",
    "lifts price target", "boosts price target", "hikes price target",
    "upgraded to buy", "upgrade to buy", "upgraded to outperform",
    "upgraded to overweight", "record high", "all-time high", "52-week high",
    "share buyback", "stock buyback", "buyback program", "repurchase program",
    "fda approval", "wins approval", "receives approval", "strong demand",
    "record revenue", "record sales", "record profit", "record quarter",
)
NEGATIVE_PHRASES = (
    "misses estimates", "missed estimates", "misses expectations",
    "missed expectations", "below expectations", "below estimates",
    "worse than expected", "worse-than-expected", "cuts guidance",
    "cut guidance", "lowers guidance", "lowered guidance", "slashes guidance",
    "cuts outlook", "lowers outlook", "lowered outlook", "cuts forecast",
    "lowers forecast", "cuts dividend", "dividend cut", "suspends dividend",
    "price target cut", "cuts price target", "lowers price target",
    "lowered price target", "slashes price target", "downgraded to sell",
    "downgrade to sell", "downgraded to underperform", "downgraded to underweight",
    "downgraded to neutral", "downgraded to hold", "52-week low", "all-time low",
    "record low", "chapter 11", "files for bankruptcy", "going concern",
    "class action", "sec investigation", "doj investigation", "data breach",
    "short seller", "short report", "profit warning", "weak demand",
    "job cuts", "cuts jobs", "ceo resigns", "ceo steps down", "ceo departure",
)
POSITIVE_WORDS = frozenset("""
beat beats exceed exceeds exceeded outperform outperforms outperformed
surge surges surged surging soar soars soared soaring jump jumps jumped
rally rallies rallied rallying gain gains gained climb climbs climbed
rise rises rising rose rebound rebounds rebounded recover recovers recovered
upgrade upgrades upgraded bullish strong stronger strongest robust record
growth grows grew accelerate accelerates accelerating improve improves
improved improving improvement profit profitable profitability expand
expands expansion breakthrough milestone approval approved approves win wins
won awarded optimistic optimism upbeat boost boosts boosted momentum
resilient upside tailwind tailwinds outpace outpaces strength
""".split())
NEGATIVE_WORDS = frozenset("""
miss misses missed decline declines declined declining fall falls fell falling
drop drops dropped dropping plunge plunges plunged plunging tumble tumbles
tumbled tumbling slump slumps slumped sink sinks sank slide slides slid
crash crashes crashed downgrade downgrades downgraded bearish weak weaker
weakest weakness weakens weakened slowdown slows slowing slowed loss losses
losing lose lawsuit lawsuits sued sues suing investigation probe probes
subpoena fraud scandal fined penalty penalties recall recalls layoff layoffs
warn warns warned warning disappoint disappoints disappointed disappointing
halt halts halted bankruptcy bankrupt default defaults delisted delisting
downside headwind headwinds concern concerns pressure pressured struggle
struggles struggling underperform underperforms underperformed volatile
selloff sell-off plummet plummets plummeted shortfall impairment writedown
write-down restatement resign resigns resigned ousted turmoil
""".split())
NEGATIONS = frozenset({"not", "no", "never", "without", "fails", "failed",
                       "fail", "didn't", "doesn't", "isn't", "won't", "can't"})

_SOLICITATION = re.compile(
    r"(investors? who (lost|purchased|bought|acquired)|encourages? .{0,60}investors|alerts? investors|reminds? investors|"
    r"notifies .{0,40}investors|investor alert|shareholder alert|lead plaintiff|seek (a )?leadership role|"
    r"secure counsel|important deadline|law firm|attorneys?|securities law violations|on behalf of (investors|shareholders)|class action (lawsuit )?(filed|deadline|reminder))",
    re.IGNORECASE)
_DATE_PREFIX = re.compile(r"^\[\d{4}-\d{2}-\d{2}\]\s*")
_TOKEN = re.compile(r"[a-z0-9][a-z0-9'\-]*")


def _negated(tokens: list[str], index: int) -> bool:
    return any(t in NEGATIONS for t in tokens[max(0, index - 3):index])


def is_solicitation(headline: str) -> bool:
    """A law-firm press release asking investors to join a suit."""
    text = _DATE_PREFIX.sub("", headline or "")
    return bool(_SOLICITATION.search(text))


LAW_FIRMS = ("kaplan fox", "rosen law", "pomerantz", "bragar eagel", "levi & korsinsky",
             "faruqi", "glancy prongay", "robbins geller", "bronstein", "gross law",
             "schall law", "rosen, ", "sbs law", "johnson fistel", "hagens berman",
             "bernstein liebhard", "portnoy law", "kessler topaz", "frank r. cruz")
_GENERIC_NAME = frozenset({"inc", "corp", "corporation", "co", "company", "the", "group",
                           "holdings", "ltd", "plc", "class", "a", "b", "c", "and", "&"})


def names_stock(headline: str, name: str, symbol: str) -> bool:
    """Does the headline name this stock, once law-firm names are removed?"""
    text = _DATE_PREFIX.sub("", headline or "").lower()
    for firm in LAW_FIRMS:
        text = text.replace(firm, " ")
    tokens = set(_TOKEN.findall(text))
    if symbol and symbol.lower() in tokens:
        return True
    words = [w for w in _TOKEN.findall((name or "").lower()) if w not in _GENERIC_NAME]
    return bool(words) and words[0] in tokens


def headline_tone(headline: str, ignore: frozenset = frozenset()) -> dict:
    """Score one headline. Returns {tone, positive, negative} with the
    matched terms, so the reason shown to readers names real words."""
    text = _DATE_PREFIX.sub("", headline or "").lower()
    weight = 0.5 if text.rstrip().endswith("?") else 1.0
    positive: list[str] = []
    negative: list[str] = []
    pos_hits = neg_hits = 0.0

    for phrases, sign in ((POSITIVE_PHRASES, 1), (NEGATIVE_PHRASES, -1)):
        for phrase in phrases:
            start = text.find(phrase)
            if start < 0:
                continue
            before = _TOKEN.findall(text[:start])
            s = -1 if (sign > 0 and _negated(before, len(before))) else sign
            (positive if s > 0 else negative).append(phrase)
            if s > 0:
                pos_hits += 2
            else:
                neg_hits += 2
            text = text.replace(phrase, " ")

    tokens = _TOKEN.findall(text)
    for i, token in enumerate(tokens):
        if token in ignore:
            continue
        if token in POSITIVE_WORDS:
            sign = 1
        elif token in NEGATIVE_WORDS:
            sign = -1
        else:
            continue
        if sign > 0 and _negated(tokens, i):
            sign = -1
        if sign > 0:
            pos_hits += 1
            positive.append(token)
        else:
            neg_hits += 1
            negative.append(token)

    total = pos_hits + neg_hits
    tone = 0.0 if total == 0 else weight * (pos_hits - neg_hits) / total
    return {"tone": tone, "positive": positive, "negative": negative}


def _top(words: list[str], limit: int = 3) -> str:
    seen: list[str] = []
    for w in words:
        if w not in seen:
            seen.append(w)
    return ", ".join(seen[:limit])


def score_headlines(headlines: list[str], name: str = "", symbol: str = "") -> dict | None:
    """Score one stock from its headlines. Returns None with no headlines."""
    if not headlines:
        return None
    ignore = frozenset(_TOKEN.findall(f"{name} {symbol}".lower()))
    kept, solicitations = [], 0
    for h in headlines:
        low = h.lower()
        from_firm = any(firm in low for firm in LAW_FIRMS)
        if (is_solicitation(h) or from_firm) and (name or symbol) and not names_stock(h, name, symbol):
            continue
        if is_solicitation(h):
            solicitations += 1
            if solicitations > 1:
                continue
        kept.append(h)
    if not kept:
        return {"score": 0.0, "signal": "neutral",
                "reason": "no headline about this stock", "headlines_positive": 0,
                "headlines_negative": 0, "headlines_scored": 0, "law_firm_notices": 0}
    tones = [headline_tone(h, ignore) for h in kept]
    score = sum(t["tone"] for t in tones) / len(tones)
    score = max(-1.0, min(1.0, score))
    n_pos = sum(1 for t in tones if t["tone"] > 0)
    n_neg = sum(1 for t in tones if t["tone"] < 0)
    if score >= SIGNAL_THRESHOLD:
        signal = "bullish"
    elif score <= -SIGNAL_THRESHOLD:
        signal = "bearish"
    else:
        signal = "neutral"

    pos_words = [w for t in tones if t["tone"] > 0 for w in t["positive"]]
    neg_words = [w for t in tones if t["tone"] < 0 for w in t["negative"]]
    parts = [f"{n_pos} of {len(tones)} headlines positive"
             + (f" ({_top(pos_words)})" if pos_words else ""),
             f"{n_neg} negative" + (f" ({_top(neg_words)})" if neg_words else "")]
    if solicitations > 1:
        parts.append(f"{solicitations} law-firm notices counted once")
    return {
        "score": round(score, 3),
        "signal": signal,
        "reason": "; ".join(parts)[:200],
        "headlines_positive": n_pos,
        "headlines_negative": n_neg,
        "headlines_scored": len(tones),
        "law_firm_notices": solicitations,
    }
