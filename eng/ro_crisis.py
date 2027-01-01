"""Did a metric hold up in the three crises that count for Khalid: 1998, 2008 and 2019-20? ("when i see history always they must have
sustained 1998 crisis, 2008, 2019 crisis these are the most important to me when i say test it against history", Jan 1 2027.)

The rules were written down before any result was looked at, and nothing in them was tuned:
held up = risk off at the close of the half-way day (the first close at which half of the fall was behind the S&P 500) AND risk off on at
least two thirds of the sessions from that day to the crisis's last day. Two things this must not hide. A metric that is off most of the
time passes by accident: its own votes, turned round in a circle by every possible number of sessions, say how often (luck). A metric that
was not there in 1998 is "too late", never a pass. The repo crunch of September 2019 is read and shown; stocks hardly fell, so it decides
nothing."""
from bisect import bisect_left, bisect_right

CRISES = (("c98", "1998", "Russia's default and the LTCM hedge fund", "1998-07-17", "1998-10-08"),
          ("c08", "2008", "the banking crisis", "2007-10-09", "2009-03-09"),
          ("c20", "2020", "the Covid crash", "2020-02-19", "2020-03-23"))
REPO = ("repo", "Sep 2019", "the repo crunch", "2019-09-16", "2019-10-15")
STAY, TURN = 2 / 3, 63                                           # two thirds of the sessions; a turned copy is moved by 13 weeks or more
SINCE = "1997-01-01"


def frames(days, spx):
    """each crisis as positions on the US days: first session, half-way day, last session, and the depth of the fall"""
    out = []
    for cid, name, what, a, b in CRISES:
        i, j = bisect_left(days, a), bisect_right(days, b) - 1
        low = min(spx[i:j + 1])
        h = next(k for k in range(i, j + 1) if spx[k] <= (spx[i] + low) / 2)
        out.append({"id": cid, "name": name, "what": what, "i": i, "h": h, "j": j, "from": days[i], "half": days[h], "to": days[j], "fall": round(100 * (low / spx[i] - 1), 1)})
    return out


def held(vote, fr):
    """one metric in one crisis. vote: +1, 0, -1 or None a day"""
    i, h, j = fr["i"], fr["h"], fr["j"]
    if vote[i] is None or vote[h] is None:
        return {"s": "late"}
    off = [v is not None and v < 0 for v in vote[i:j + 1]]
    k = h - i
    share = sum(off[k:]) / len(off[k:])
    first = next((m for m, v in enumerate(off) if v and all(off[m:k + 1])), None)      # the start of the off stretch that was running on the half-way day
    return {"s": "held" if off[k] and share >= STAY - 1e-9 else "failed", "half": off[k], "stay": round(100 * share), "all": round(100 * sum(off) / len(off)),
            "off_from": None if first is None else first, "before": bool(off[0])}


def judge(vote, days, frs):
    """the three crises, the repo crunch beside them, and how often luck alone does as well"""
    n = len(days)
    r = {f["id"]: held(vote, f) for f in frs}
    a, b = bisect_left(days, REPO[3]), bisect_right(days, REPO[4]) - 1
    x = [v for v in vote[a:b + 1] if v is not None]
    r["repo"] = {"s": "none"} if not x else {"s": "off" if sum(v < 0 for v in x) >= STAY * len(x) - 1e-9 else "on", "stay": round(100 * sum(v < 0 for v in x) / len(x)), "before": vote[a] is not None and vote[a] < 0}
    there = [f for f in frs if r[f["id"]]["s"] != "late"]
    k0 = max(bisect_left(days, SINCE), next((k for k in range(n) if vote[k] is not None), n))
    v = [1 if y is not None and y < 0 else 0 for y in vote[k0:]]
    m, luck = len(v), None
    if there and m > 1500:
        c = [0]
        for y in v + v:
            c.append(c[-1] + y)
        ok = tried = 0
        for t in range(TURN, m - TURN):
            good = True
            for f in there:
                h, j = (f["h"] - k0 - t) % m, f["j"] - f["h"] + 1
                if not v[h] or (c[h + j] - c[h]) < STAY * j - 1e-9:
                    good = False
                    break
            ok, tried = ok + good, tried + 1
        luck = round(100 * ok / tried, 1)
    inside = [False] * n
    for f in frs:
        inside[f["i"]:f["j"] + 1] = [True] * (f["j"] - f["i"] + 1)
    calm = [y < 0 for k, y in enumerate(vote) if k >= k0 and y is not None and not inside[k]]
    s = [r[f["id"]]["s"] for f in frs]
    return {**r, "held": s.count("held"), "of": len(there), "all3": s == ["held"] * 3, "late": [f["name"] for f in frs if r[f["id"]]["s"] == "late"], "luck": luck,
            "calm_off": round(100 * sum(calm) / len(calm)) if calm else None}


def alarms(vote, days, spx, frs, since="1997-01-01", least=5, ahead=63, fall=-.07):
    """false alarms: stretches of 5 or more sessions off, outside the three crises, after which the S&P 500 never closed 7% below where it
    stood when the stretch began, neither inside it nor in the three months after its first day"""
    n, out, k = len(days), {"false": 0, "right": 0}, bisect_left(days, since)
    k0 = k = max(k, next((m for m in range(n) if vote[m] is not None), n))
    while k < n:
        if vote[k] is None or vote[k] >= 0:
            k += 1
            continue
        e = k
        while e + 1 < n and vote[e + 1] is not None and vote[e + 1] < 0:
            e += 1
        touch = any(f["i"] <= e and k <= f["j"] for f in frs)
        if e - k + 1 >= least and not touch and k + ahead < n:
            low = min(spx[k:max(e, k + ahead) + 1]) / spx[k] - 1
            out["right" if low <= fall else "false"] += 1
        k = e + 1
    years = (n - k0) / 252
    return {**out, "a_year": round(out["false"] / years, 1) if years > 1 else None}
