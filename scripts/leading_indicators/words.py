"""words - what the figures mean, in plain sentences, worked out from the figures alone. Every number said here stands in the document."""
from __future__ import annotations

import tickers as T

PH = {"up": "Growing", "slow": "Slowing", "down": "Falling back", "back": "Recovering"}


def nm(a):
    n = T.NAMES.get(a, a)
    return "the " + n if a in ("USA", "GBR") else n


def join(x):
    x = list(x)
    return x[0] if len(x) == 1 else ", ".join(x[:-1]) + " and " + x[-1] if x else ""


def cap(s):
    return s[:1].upper() + s[1:]


def month(m):
    return "%s %s" % ("January February March April May June July August September October November December".split()[int(m[5:7]) - 1], m[:4])


def pct(v, d=0):
    return "%.*f%%" % (d, v)


def band(ws, v):
    return next((b for b in ws["bands"] if b["a"] <= v < b["b"] or v >= 100 and b["b"] == 100), None)


def say(d):
    B, S, U = d["breadth"], d["series"], d["us"]
    up, of, s = B["up"], B["of"], B["now"]
    C = [a for a in d["areas"] if "cli:" + a in S]
    P = {p: [a for a in C if S["cli:" + a].get("phase") == p] for p in PH}
    big = [a for a in C if a in ("USA", "CHN", "DEU", "JPN", "IND")]
    down = [a for a in C if S["cli:" + a]["side"] < 0]
    if s >= 70:
        head, tone = "The leading indexes point up: %d of %d countries are rising" % (up, of), 1
    elif s > 50:
        head, tone = "A little more up than down: %d of %d countries' leading indexes are rising" % (up, of), 1
    elif s > 30:
        head, tone = "More down than up: only %d of %d countries' leading indexes are rising" % (up, of), -1
    else:
        head, tone = "The leading indexes point down: only %d of %d countries are rising" % (up, of), -1
    ago = B.get("ago3")
    sub = "Three months earlier it was %s. " % pct(ago) if ago is not None else ""
    sub = "That is %s of them. " % pct(s) + sub + ("The share is climbing." if ago is not None and s > ago + 5 else "The share is dropping." if ago is not None and s < ago - 5 else "The share is about where it was.")
    pts = []
    if down:
        bd = [a for a in big if a in down]
        t = "%s %s falling" % (cap(join(nm(a) for a in bd)), "are" if len(bd) > 1 else "is") if bd else "None of the five largest is falling"
        ups = [a for a in big if a not in down]
        t += "; %s %s rising. " % (join(nm(a) for a in ups), "are" if len(ups) > 1 else "is") if ups and bd else ". "
        w = min(C, key=lambda a: S["cli:" + a]["p"])
        b = max(C, key=lambda a: S["cli:" + a]["p"])
        t += "The sharpest drop over three months is %s (%+.2f points, now %.1f where 100 is usual)" % (nm(w), S["cli:" + w]["p"], S["cli:" + w]["v"])
        t += ", the strongest rise %s (%+.2f)." % (nm(b), S["cli:" + b]["p"]) if S["cli:" + b]["p"] > 0 else "."
        pts.append({"t": "Where it comes from", "x": t})
    t = []
    for p, w in (("up", "above usual and still rising"), ("slow", "above usual but rolling over"), ("down", "below usual and still falling"), ("back", "below usual but turning up")):
        if P[p]:
            t.append("%s: %s." % (cap(w), join(nm(a) for a in P[p])))
    pts.append({"t": "Who is at which point of the cycle", "x": " ".join(t)})
    if S.get("us_lead") and U["parts"]:
        r = S["us_lead"]
        q = sorted(U["parts"], key=lambda x: x["now"] or 0)
        lo, hi = [x["s"] for x in q if (x["now"] or 0) < 0][:3], [x["s"] for x in q[::-1] if (x["now"] or 0) > 0][:3]
        t = "The rebuilt US leading index %s over three months (%+.1f%%) and is %+.1f%% on the year. " % ("fell" if r["p"] < 0 else "rose", r["p"], r["y"])
        t += ("Pulling it up: %s. " % join(hi) if hi else "") + ("Pulling it down: %s." % join(lo) if lo else "Nothing is pulling it down.")
        o = S.get("cli:USA")
        if o and (o["side"] > 0) != (r["side"] > 0):
            t += " The OECD's index for the US says the opposite, so the US signal is not settled."
        elif o:
            t += " The OECD's index for the US agrees."
        z = r["test"]
        if z["rec"] and z["rec"] >= 70 and z["rec_luck"] is not None and z["rec_luck"] <= .05:
            t += " This is one to watch for a recession: it put %d of 100 pairs of months in the right order before the last %d." % (round(z["rec"]), z["rec_n"])
        pts.append({"t": "The United States", "x": t})
    sv = {r["k"]: r for r in d["rows"] if r["kind"] == "survey" and r["k"] in S and not S[r["k"]]["late"]}
    if len(sv) > 3:
        n = sum(1 for k in sv if S[k]["side"] > 0)
        t = "%d of %d company surveys on your list are improving. " % (n, len(sv))
        if n >= .7 * len(sv) and s < 50:
            t += "So companies say things are getting better while the countries' leading indexes say the opposite. Surveys come out first, so the indexes may follow; until they do, this is a disagreement, not a turn."
        elif n <= .3 * len(sv) and s > 50:
            t += "So companies are already less sure than the countries' leading indexes. Surveys come out first, which makes this the thing to watch."
        else:
            t += "That is in line with the leading indexes." if (n > len(sv) / 2) == (s > 50) else "That is mixed, like the leading indexes themselves."
        pts.append({"t": "What companies say", "x": t})
    good = [k for k, r in S.items() if r["test"]["v"] == "led" and not r["late"]]
    if good:
        lab = lambda k: T.NAMES.get(k[4:], k[4:]) + "'s OECD index" if k.startswith("cli:") else next(("%s, %s" % (T.NAMES.get(r["c"], r["c"]), T.NEAR.get(k) or r["n"][0].lower() + r["n"][1:]) for r in d["rows"] if r["k"] == k), k)    # noqa: E731
        bad, ok = [k for k in good if S[k]["side"] < 0], [k for k in good if S[k]["side"] > 0]
        t = "%d of the %d indicators tried here passed the test on both halves of history. " % (len(good), len(S))
        t += ("Falling now: %s. " % "; ".join("%s, since %s" % (lab(k), month(S[k]["since"])) for k in bad) if bad else "None of them is falling now. ") + ("Rising: %s." % "; ".join(lab(k) for k in ok) if ok else "None of them is rising." if bad else "")
        t += " Most of the proven ones warn, which weighs more than the plain count of countries." if len(good) > 1 and len(bad) > len(good) / 2 else " Most of the proven ones don't warn." if len(good) > 1 and len(ok) > len(good) / 2 else ""
        pts.append({"t": "The ones with a record", "x": t})
    A = B.get("after_first") or B["after"]
    b = band(A, s)
    tested = B.get("first") or B["test"]
    if b and b["n"] >= 24:
        u = A["usual"]
        d1 = b["fall"] - u["fall"]
        t = "Since %s, in the year after a share like today's (%d to %d%%), the S&P 500 fell 10%% or more in %s of cases; usual is %s. Its average year after was %+.1f%%, against %+.1f%% usual. " % (A["from"][:4], b["a"], b["b"], pct(b["fall"]), pct(u["fall"]), b["ret"], u["ret"])
        t += "The danger is higher than usual, but far from certain." if d1 > 7 else "The danger is lower than usual." if d1 < -7 else "That is about the usual danger."
        t += {"led": " This share passed the test in both halves of history.", "leaned": " In both halves of history it leaned the right way, without passing the test.", "before": " It worked before 2011 and not since."}.get(tested["v"], " It did not pass the test on both halves of history, so it is no signal to buy or sell on.")
        pts.append({"t": "What it has meant for the S&P 500", "x": t})
    return {"head": head, "sub": sub, "tone": tone, "points": pts}
