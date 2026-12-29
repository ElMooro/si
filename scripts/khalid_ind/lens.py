#!/usr/bin/env python3
"""lens - reads Khalid's notes once more, for what the first reading doesn't ask (Khalid, 2026-12-28 18:25 UTC: "Read my notes again and
again and again to see if there any more you can build").

The market AI's reader (scripts/market_ai/reader.py) asks every note "what follows what?". This one goes to the notes that speak of a top,
a bottom, a warning, a comparison or a level and asks "what does he watch, and what is it a sign of?", with 60 more names (auctions,
the dollar basis, swap spreads, the eurodollar curve, breadth, ratios ...). The same free open model on GitHub's own machine, the same
rules: only answers built of fixed names count, each is held against its note a second time, and no text of a note is printed, saved
or sent. Kept in the private bucket: a note's number, a fingerprint and its signs in fixed names. Videos written out for his brain
(shelf.py) are read once each, after his own notes, and their signs are counted apart: they are other people's views.

  plan   which notes this lens hasn't read yet -> how many machines
  work   one machine's share, saved every few minutes
  keep   all shares together, counted"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "market_ai")]
import comb  # noqa: E402

VERSION, MODEL = "1", "qwen36-35b"
STATE, PART = "khalid-ind/lens.json", "khalid-ind/lens-parts/%d.json"
SIGN = {"top": "a market top is near", "bottom": "a market bottom is near", "warning": "trouble for markets is coming", "good": "markets are about to do well"}
MORE = {     # name: (what it is, what notes may call it)
    "eurodollar_curve": ("the eurodollar or SOFR futures curve", "eurodollar futures, fed funds futures, what is priced in; inverted = cuts expected"), "dollar_basis": ("the cross-currency dollar basis", "xccy basis, FX swap basis, dollar funding premium; wider or more negative = up"),
    "auction_demand": ("demand at Treasury auctions", "bid to cover, tails, indirect bidders; weak auction = down"), "dealer_share": ("the part of auctions dealers are left with", "primary dealers take-down"), "bill_yield_gap": ("Treasury bill yields against the Fed's rate", "bills far below the fed funds or reverse repo rate = down"),
    "swap_spreads": ("swap spreads", ""), "treasury_liquidity": ("how easily Treasuries trade", "bid-ask, depth, off-the-run"), "basis_trade": ("the Treasury basis trade", "hedge funds' cash-futures trade"), "foreign_reserves": ("foreign central banks' reserves", "FX reserves, custody holdings"),
    "copper_gold": ("copper against gold", "copper/gold ratio"), "gold_silver": ("gold against silver", ""), "cyclicals_defensives": ("cyclical stocks against defensive ones", "discretionary/staples, XLY/XLP"), "small_large": ("small companies against large ones", "Russell against S&P"), "em_us": ("emerging markets against the US", "EEM/SPY"),
    "banks_market": ("bank stocks against the market", "KRE/SPY"), "junk_quality": ("junk bonds against safer bonds", "HYG/LQD, HYG/TLT, CCC against BB"), "equal_weight": ("the average stock against the index", "RSP/SPY, equal weight"), "leaders": ("the biggest companies", "Mag 7, leaders, megacaps"), "new_highs": ("new highs against new lows", ""),
    "stocks_bonds": ("stocks and bonds moving together", "stock-bond correlation"), "stocks_dollar": ("stocks and the dollar moving together", "dollar correlation"), "vix_curve": ("the VIX futures curve", "contango = up, backwardation = down"), "put_call": ("the put/call ratio", ""), "skew": ("the SKEW index", ""),
    "euphoria": ("euphoria among buyers", "greed, FOMO, everybody bullish"), "capitulation": ("panic selling", "capitulation, fear, forced selling"), "volume": ("trading volume", ""), "oversold": ("a very oversold market", "RSI low"), "overbought": ("a very overbought market", "RSI high"), "short_covering": ("short sellers covering", "short squeeze"),
    "insider_buying": ("insiders buying their own shares", ""), "buybacks": ("companies buying back shares", ""), "ipo_boom": ("a rush of new listings", "IPOs, SPACs"), "ether_bitcoin": ("Ether against Bitcoin", "ETH/BTC"), "altcoins": ("small coins", "altcoins, meme coins"), "bitcoin_share": ("Bitcoin's share of all coins", "dominance"), "stablecoins": ("the supply of stablecoins", "USDT"),
    "coin_funding": ("funding rates on coins", "perps, leverage, liquidations"), "peg_stress": ("a currency peg under pressure", "Hong Kong dollar, devaluation"), "won": ("the Korean won", ""), "lira": ("the Turkish lira", ""), "carry_trade": ("the carry trade", "borrowed yen; unwinding = down"),
    "fed_cuts": ("the Fed starting to cut", "first cut, pivot"), "fed_hikes": ("the Fed hiking", ""), "qe": ("the Fed buying bonds", "QE"), "qt": ("the Fed shrinking its balance sheet", "QT"), "bill_supply": ("new Treasury bill supply", "issuance, refunding"), "bond_supply": ("new Treasury bond supply", "coupons, deficits"),
    "leading_index": ("the leading economic index", "LEI"), "factory_orders": ("new orders at factories", "ISM, PMI new orders"), "layoffs": ("layoffs", ""), "freight": ("freight and shipping", "trucking, Baltic Dry"), "china_credit": ("new credit in China", "credit impulse, PBoC easing"), "sovereign_cds": ("insurance against a country's default", "CDS"),
    "bank_losses": ("banks' unrealized losses", "held to maturity"), "private_credit": ("private credit", "BDCs, CLOs, leveraged loans"), "company_defaults": ("company defaults", "bankruptcies, downgrades"), "commodities": ("commodities as a group", "BCOM"), "gasoline": ("fuel prices", "gasoline, diesel"), "housing": ("the housing market", "home sales")}
STATES = ("up", "down", "high", "low", "record", "inverted", "steepens", "above", "below")
CARE = re.compile(r"(?<!\w)(?:%s)" % "|".join(comb.LX.CONTEXT[k] for k in ("top", "bottom", "leads", "danger", "good", "diverge")))


def names():
    import book as K
    z = {n: (nm, more) for n, (kind, _, nm, more) in K.BOOK.items() if n not in ("crisis", "chart_pattern", "single_company", "positioning", "politics", "season", "options_flow", "insiders")}
    z.update(MORE)
    return z


def head(NM):
    return """You read notes about financial markets. For each note you write down what its writer watches as a SIGN, and what it is a sign of. You never add anything the note does not say.

For each numbered note write one line:
<number>: <answer>
The answer is none when the note names no sign made of the names below, or one or more signs separated by "; ", the clearest first:
<name> <state> = <top|bottom|warning|good>
<name> <state> & <name> <state> = <top|bottom|warning|good>
top: the market is about to peak. bottom: the fall is about to end. warning: trouble, a crash, a recession or a squeeze is coming. good: markets are about to do well.
Join with "&" only what the note wants to see together. Two things that stop moving together, or one that lags the other, are two states: sp500 up & breadth down = warning.
States: up, down, high, low, record, inverted, steepens, above <number>, below <number>.
Go by the note alone, not by what you know. A definition, a list, a price or a story about the past without a lesson is none. If the thing meant has no name below, do not use a similar one.

Names (what notes may call them):
%s

Examples:
1: bills trading way under the RRP rate = collateral shortage, something is breaking
2: SOFR = secured overnight financing rate
3: spreads peaked and rolled over while VIX still 40, that is when you buy
4: Everyone on tiktok trading memecoins again and margin debt at a record. careful
5: when KRE cannot keep up with SPX the rally is fake
Answer:
1: bill_yield_gap down & collateral_shortage up = warning
2: none
3: junk_spread down & vix high = bottom
4: altcoins up & margin_debt record = top; euphoria up & margin_debt record = top
5: banks_market down & sp500 up = warning""" % "\n".join(n + (" = " + m if m else "") for n, (_, m) in NM.items())


ASK = """You read one note about markets and choose which of three statements fits what the note says. Go by the note alone, not by what you know. Watch the direction of every part.
Answer with one letter: A, B or C."""
COND = re.compile(r"^([a-z_0-9]+) (up|down|high|low|record|inverted|steepens|(?:above|below) (-?\d+(?:\.\d+)?))$")


def parse(line, NM):
    line = line.strip().rstrip(".")
    if line in ("off", "none"):
        return "none"
    out = []
    for part in line.split(";"):
        a, _, b = part.strip().partition(" = ")
        cs = []
        for c in a.split(" & "):
            m = COND.match(c.strip())
            if not m or m.group(1) not in NM:
                cs = None
                break
            cs.append(c.strip())
        if cs and len(cs) <= 4 and b.strip() in SIGN:
            k = " & ".join(sorted(set(cs))) + " = " + b.strip()
            if k not in out:
                out.append(k)
    return out[:4] or "none"


def say(key, NM, turn=False):
    S = {"up": "%s goes up", "down": "%s goes down", "high": "%s is very high", "low": "%s is very low", "record": "%s is at a record", "inverted": "%s is inverted", "steepens": "%s steepens"}
    a, b = key.split(" = ")
    w = []
    for c in a.split(" & "):
        n, s = c.split(" ", 1)
        w.append(S[s] % NM[n][0] if s in S else "%s is %s" % (NM[n][0], s))
    b = {"top": "bottom", "bottom": "top", "warning": "good", "good": "warning"}[b] if turn else b
    return "When %s, %s." % (" and ".join(w), SIGN[b])


def reader():
    import reader as R

    class Lens(R.Reader):
        NM = names()
        HEAD = head(names())

        def read(self, group):
            clean = lambda t: re.sub(r"<\|[^|]*\|>", " ", t)  # noqa: E731
            q = "Notes:\n" + "\n".join("%d: %s" % (i + 1, clean(t)) for i, (_, t) in enumerate(group)) + "\nAnswer:"
            a = self.ask([("system", self.HEAD), ("user", q)], 80 * len(group) + 60, ["\n%d:" % (len(group) + 1), "\n\n"])
            rows = {}
            for ln in a.split("\n"):
                m = re.match(r"(\d+): (.+)$", ln.strip())
                if m and 1 <= int(m.group(1)) <= len(group):
                    rows[int(m.group(1)) - 1] = parse(m.group(2), self.NM)
            return {i: rows.get(j, "none") for j, (i, _) in enumerate(group)}

        def says(self, text, key):
            t = re.sub(r"<\|[^|]*\|>", " ", text)
            o = [("yes", say(key, self.NM)), ("no", say(key, self.NM, True)), ("no", "The note does not say that this is a sign of anything.")]
            k = sum(map(ord, key)) % 3
            o = o[k:] + o[:k]
            a = self.ask([("system", ASK), ("user", 'Note: "%s"\n\n%s\n\nWhich fits the note? One letter.' % (t, "\n".join("%s: %s" % (x, w) for x, (_, w) in zip("ABC", o))))], 3)
            m = re.match(r"\W*([ABC])\b", a.strip())
            return bool(m) and o["ABC".index(m.group(1))][0] == "yes"
    return R, Lens


def fits(text):
    """does it speak of a top, a bottom, a warning ... and of something with a name?"""
    s = text.lower()
    return len(s.split()) >= 4 and bool(CARE.search(s)) and len({k for k, r in comb.WORD.items() if r.search(s)} - {"crisis", "crash", "y2008", "y2020", "bubble"}) >= 1


def mark(text):
    return hashlib.sha1((VERSION + "|" + MODEL + "|" + text).encode()).hexdigest()[:14]


def video_rows(ready, pieces):
    """a video goes to the reader piece by piece, and only the pieces this lens is for: [(id, "video", [(piece's mark, piece)], fingerprint)]."""
    import shelf
    out = []
    for i, t in ready:
        ps = {mark(p): p for p in map(shelf.clean, pieces(t)) if fits(p)}
        if ps:
            out.append((i, "video", sorted(ps.items()), mark("|".join(sorted(ps)))))
    return out


def material():
    """the notes this lens is for: his own first, then the videos' -> [(id, kind, [(mark, piece)], fingerprint)], what was looked through."""
    import absorb as AB
    import reader as R
    import shelf
    mat, why = AB.material()
    own = [m for m in mat if m[2] != "video"]
    out = [(m[0], m[2], [(mark(p), p) for p in R.pieces(m[3])], mark(m[3])) for m in own if fits(str(m[3]))]      # by place: that reader may add to the end of its rows
    seen = {"notes": len(own), "videos": 0, "waiting": 0, "whole": False}
    try:
        ready, wait, total, whole = shelf.video_notes()
        out += video_rows(ready, R.pieces)
        seen.update(videos=total, waiting=wait, whole=whole)
    except Exception as ex:  # noqa: BLE001
        print("the videos could not be read this time (%s); his own notes go on, and what was read of the videos stays" % type(ex).__name__)
    return out, seen, why


def arg(name, default=None):
    return sys.argv[sys.argv.index(name) + 1] if name in sys.argv else default


def waiting(mat, st):
    """his own notes before the videos', whatever the order they came in"""
    done = st.get("notes") or {}
    return sorted((m for m in mat if (done.get(m[0]) or [None])[0] != m[3]), key=lambda m: m[1] == "video")


def left(m, *olds):
    """the pieces of a note nobody has read yet; a piece of a video that was read before the rest changed keeps its answer."""
    had = {}
    for o in olds:
        if o and len(o) > 3:
            had.update(o[3])
    return [(k, p) for k, p in m[2] if k not in had], {k: had[k] for k, _ in m[2] if k in had}


def plan():
    import load as L
    mat, seen, why = material()
    st = L.private(STATE)
    w = waiting(mat, st)
    words = sum(len(p.split()) for m in w for _, p in left(m, (st.get("notes") or {}).get(m[0]))[0])
    k = int(arg("--machines", 0) or 0) or (0 if not w else min(4, 1 + words // 60000))
    print("looked through", seen, "for this lens", dict(Counter(m[1] for m in mat)), "to read", dict(Counter(m[1] for m in w)), "words", words, "machines", k, why)
    with open(os.environ.get("GITHUB_OUTPUT", os.devnull), "a") as f:
        f.write("shards=%s\n" % json.dumps(list(range(min(k, len(w))))))


def work(i, n, minutes):
    import load as L
    t0 = time.time()
    mat, _, _ = material()
    part, st = L.private(PART % i), L.private(STATE).get("notes") or {}
    have = dict(part.get("notes") or {})
    mine = [m for m in waiting(mat, {"notes": st}) if int(hashlib.sha1(m[0].encode()).hexdigest(), 16) % n == i and (have.get(m[0]) or [None])[0] != m[3]]
    R, Lens = reader()
    rd = Lens(MODEL, os.environ.get("CODE_AI_MODELS", "/tmp/models"), ctx=8192)
    print("mine", len(mine), "ready %.0f s" % (time.time() - t0), flush=True)
    said, t1, a = Counter(), time.time(), 0
    while a < len(mine):
        z = a + (120 if mine[a][1] != "video" else 4)                       # a video note is long: saved after every few
        block, got, text, old = mine[a:z], {}, {}, {}
        for m in block:
            todo, old[m[0]] = left(m, st.get(m[0]), have.get(m[0]))
            for k, p in todo:
                text[(m[0], k)] = p
        for g in R.batches(list(text.items())):
            got.update(rd.read(g))
            if time.time() - t0 > minutes * 60 + 600:
                break
        for m in block:
            ks = [k for k in text if k[0] == m[0]]
            if any(k not in got for k in ks):
                continue
            new = {}
            for k in ks:
                new[k[1]] = []
                for x in got[k] if isinstance(got[k], list) else []:
                    ok = rd.says(text[k], x)
                    said["yes" if ok else "no"] += 1
                    if ok:
                        new[k[1]].append(x)
            all_ = dict(old[m[0]], **new)
            signs = list(dict.fromkeys(x for k, _ in m[2] for x in all_.get(k, [])))
            have[m[0]] = [m[3], signs, m[1]] + ([all_] if m[1] == "video" else [])
        L.put(PART % i, {"notes": have}, private=True)
        a = z
        print("%5.0f s  read %d of %d, second look %s" % (time.time() - t1, min(a, len(mine)), len(mine), dict(said)), flush=True)
        if time.time() - t0 > minutes * 60:
            print("time is up; the rest is read next time")
            break


def merged(mat, seen, st, parts):
    """what stands once every machine's share is in. A video that couldn't be asked for this time is kept as it was; his own words and the
    videos' are counted apart, always."""
    now, notes = {m[0]: m[3] for m in mat}, {}
    for src in [st] + parts:
        for k, v in (src.get("notes") or {}).items():
            if now.get(k) == v[0] or (len(v) > 2 and v[2] == "video" and k not in notes and (k in now or not seen["whole"])):
                notes[k] = v
    z = {kind: Counter(x for v in notes.values() if v[2] == kind for x in v[1]) for kind in ("note", "video")}
    kinds = Counter(v[2] for k, v in notes.items() if now.get(k) == v[0])
    return {"seen": seen, "for": len(now), "read": kinds["note"] + kinds["video"], "read_videos": kinds["video"], "with": sum(bool(v[1]) for v in notes.values()), "notes": notes,
            "signs": z["note"].most_common(), "signs_videos": z["video"].most_common()}


def keep():
    import load as L
    mat, seen, why = material()
    if why or not mat:
        raise SystemExit("the notes could not be read; nothing changed")
    d = merged(mat, seen, L.private(STATE), [L.private(PART % i) for i in range(8)])
    L.put(STATE, dict(d, at=datetime.now(timezone.utc).isoformat(timespec="seconds")), private=True)
    print("looked through", seen, "for this lens", d["for"], "read", d["read"], "of them videos'", d["read_videos"], "with a sign", d["with"], "his signs", len(d["signs"]), "the videos'", len(d["signs_videos"]))


def main(job):
    """an error is named by its kind and its place; its text could hold a note, so it is never printed."""
    try:
        {"plan": plan, "work": lambda: work(int(arg("--shard", 0)), int(arg("--of", 1)), float(arg("--minutes", 230))), "keep": keep}[job]()
        return 0
    except Exception as ex:  # noqa: BLE001
        tb, at = ex.__traceback__, []
        while tb:
            at.append("%s:%d" % (os.path.basename(tb.tb_frame.f_code.co_filename), tb.tb_lineno))
            tb = tb.tb_next
        print("FAILED", job, type(ex).__name__, " < ".join(at[::-1][:4]))
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1]))
