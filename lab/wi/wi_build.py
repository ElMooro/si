"""wi_build - from funds, their holdings and prices to "every way into X, and the best one". Pure: no network, no clock.

A fund here is a dict: t ticker, n name, k kind (ETF, CEF = closed-end fund, INT = interval fund, MF = mutual fund), cls/cat/focus,
mult (1 plain, 2 and 3 geared, -1 inverse), opt (sells options or caps the outcome), etn, k1, aum, fee, dv (dollars traded a day), px, yld,
x {exposure: percent of assets}, xs {exposure prefix: [source, date]}."""
import math
import re
from collections import defaultdict

from wi_things import MANDATES, SCAN, THINGS
from wi_xray import namekey

TERM = re.compile(r"iBonds|BulletShares|My20\d\d|Target Maturity|\b20(2[6-9]|[3-6]\d)\b")
GEAR = re.compile(r"(-?\d(?:\.\d+)?)\s*[xX]\b")
OPT_FOCUS = ("BuyWrite", "PutWrite", "Target Outcome")
OPT_NAME = re.compile(r"Covered Call|BuyWrite|Buy-Write|PutWrite|Premium Income|Option Income|Options Income|Enhanced Options|Target Income|High Income ETF|Boosted|Buffer|YieldMax|YieldBoost|"
                      r"0DTE|Defined (Outcome|Protection)|Structured|Income Strategy|Dual Directional|Accelerat|Autocall|Weekly ?Pay|WeeklyPay|Managed Floor|Premium Yield|Daily Income|Monthly (Premium|Option)", re.I)
ETN = re.compile(r"\bETN\b|iPath|ETRACS|MicroSectors", re.I)
K1 = re.compile(r"\bLP\b|Invesco DB|^United States .*(Oil|Gas|Gasoline|Copper|Commodity)|Teucrium (Corn|Wheat|Soybean|Sugar|Agricultural Fund)|Commodity-Indexed|Breakwave|ProShares (Ultra|UltraShort|Short|VIX).*(VIX|Gold|Silver|Crude|Natural Gas|Yen|Euro)", re.I)
NO_K1 = re.compile(r"No K-1|K-1 Free", re.I)
METAL = ("m:gold", "m:silver", "m:platinum", "m:palladium")


def gear(name, flagged):
    """1 for a plain fund, 2/3 for a geared one, negative for one that gains when the market falls."""
    n = name or ""
    plain_short = re.search(r"\bShort\b(?![- ]?(Term|Duration|Maturity|Bond|Income|Treasury|Municipal|Core|Dated|VIX))", n, re.I) and not re.search(r"Ultra[- ]Short (Term|Duration|Bond|Income|Maturity|Treasury|Municipal|Core)|Long/Short", n, re.I)
    inv = bool(flagged and plain_short) or bool(re.search(r"\bInverse\b|\bBear(ish)?\b|UltraShort|UltraPro Short|Ultra Short(?! (Term|Duration|Bond|Income|Maturity|Treasury|Municipal|Core))|\bProShares Short\b|\bShort (S&P|QQQ|Dow|Russell|High Yield|Bitcoin|Ether|VIX|Innovation|20\+|7-10|MidCap|SmallCap|Financ|Real|MSCI)|Bear \d", n, re.I)) and (
        flagged or re.search(r"Inverse|Bear|ProShares (Ultra)?Short|-\d", n))
    m = GEAR.search(n)
    if m and (flagged or inv or "-" in m.group(1) or re.search(r"\b(Long|Bull|Daily|Leveraged|Ultra)\b", n)):
        v = float(m.group(1))
        return -abs(v) if inv or v < 0 else v
    if inv:
        return -3.0 if re.search(r"UltraPro", n) else -2.0 if re.search(r"Ultra ?Short", n) else -1.0
    if flagged:
        return 3.0 if re.search(r"UltraPro", n) else 2.0
    return 1.0


def mandates(name, cls):
    out = {}
    for key, classes, yes, no in MANDATES:
        if classes and cls not in classes:
            continue
        if re.search(yes, name, re.I if key not in ("m:sui",) else 0) and not (no and re.search(no, name, re.I)):
            out[key] = 100.0
    if len([k for k in out if k in ("m:btc", "m:eth", "m:sol", "m:xrp")]) > 1:
        for k in ("m:btc", "m:eth", "m:sol", "m:xrp"):
            out.pop(k, None)
        out["m:coins"] = 100.0
    if "m:coins" in out:
        for k in list(out):
            if k in ("m:btc", "m:eth", "m:sol", "m:xrp", "m:doge", "m:link", "m:ltc"):
                out.pop(k)
    return out


def line_key(tk, name):
    return tk or namekey(name)


def from_lines(lines, who, themes, etfs=()):
    """exposures of one fund from its newest holdings list. lines = [(ticker, name, weight pct, class)];
    who(ticker, name) -> (sector, industry, country) or None; themes {id: set(line keys)}. Also returns the funds it holds."""
    x, inner = defaultdict(float), []
    for tk, name, w, cl in lines:
        if not w or w <= 0 or w > 400:
            continue
        if tk and tk in etfs:
            inner.append((tk, w))
            continue
        if cl not in ("US stocks", "Foreign stocks", "Stocks", "Equity", None, ""):
            continue
        k = line_key(tk, name)
        a = who(tk, name)
        if a:
            if a[0]:
                x["sec:" + a[0].replace(" ", "_")] += w
            if a[1]:
                x["ind:" + a[1].replace(" ", "_")] += w
            if a[2]:
                x["ctry:" + a[2]] += w
        for tid, names in themes.items():
            if k in names:
                x["th:" + tid] += w
    return x, inner


def theme_sets(seeds, lines_of):
    """{theme: names that stand for it}: held by at least half of the theme's own funds (all of them when there is one), half a percent or more of the fund"""
    out = {}
    for tid, funds in seeds.items():
        c, n = defaultdict(int), 0
        for f in funds:
            ls = lines_of(f)
            if not ls:
                continue
            n += 1
            for tk, name, w, cl in ls:
                if w and 0.5 <= w <= 100 and (tk or cl == "Foreign stocks"):
                    c[line_key(tk, name)] += 1
        need = 1 if n <= 2 else math.ceil(n / 2.0)
        out[tid] = {k for k, v in c.items() if k and v >= need}
    return out


def overlap(a, b):
    """share of two funds that is the same, line by line (percent)"""
    if len(a) > len(b):
        a, b = b, a
    return round(sum(min(w, b[k]) for k, w in a.items() if k in b), 2)


def share_of(fund, thing):
    """(percent of the fund that is the thing, [source, date]) or (None, None)"""
    x, s, src = fund["x"], 0.0, None
    hit = False
    for k in thing["keys"]:
        v = x.get(k)
        if v is not None:
            hit = True
            s += v
            p = k.split(":")[0]
            src = src or fund.get("xs", {}).get(p)
    return (round(min(s, 100.0), 1), src) if hit else (None, None)


def matches(fund, thing):
    nd = thing.get("need")
    if not nd:
        return True
    if fund["k"] in ("CEF", "INT", "MF"):
        nd = {k: v for k, v in nd.items() if k in ("re", "nre")}
        if thing["id"] in ("ig", "igshort", "iglong") and "re" not in nd:
            return False
    if nd.get("cls") and fund.get("cls") != nd["cls"]:
        return False
    if nd.get("cat") and fund.get("cat") != nd["cat"]:
        return False
    if nd.get("focus") and fund.get("focus") != nd["focus"]:
        return False
    if nd.get("re") and not re.search(nd["re"], fund["n"], re.I):
        return False
    if nd.get("nre") and re.search(nd["nre"], fund["n"], re.I):
        return False
    return True


# ------------------------------------------------------------------------------------------------ prices
def weekly(rows):
    """[(iso day, close)] -> [(iso day, close)] last close of each week"""
    import datetime as dt
    out = {}
    for d, c in rows:
        y, m, dd = int(d[:4]), int(d[5:7]), int(d[8:10])
        k = dt.date(y, m, dd).isocalendar()[:2]
        if k not in out or d > out[k][0]:
            out[k] = (d, c)
    return [out[k] for k in sorted(out)]


def rets(pts):
    return {pts[i][0][:10]: math.log(pts[i][1] / pts[i - 1][1]) for i in range(1, len(pts)) if pts[i][1] > 0 and pts[i - 1][1] > 0}


def week_id(d):
    import datetime as dt
    return dt.date(int(d[:4]), int(d[5:7]), int(d[8:10])).isocalendar()[:2]


def corr(a, b, n=104, least=26):
    """(correlation, beta) of weekly moves over the last n weeks both traded"""
    ra, rb = {week_id(k): v for k, v in rets(a).items()}, {week_id(k): v for k, v in rets(b).items()}
    ks = sorted(set(ra) & set(rb))[-n:]
    if len(ks) < least:
        return None, None
    x, y = [ra[k] for k in ks], [rb[k] for k in ks]
    mx, my = sum(x) / len(x), sum(y) / len(y)
    sx, sy = sum((v - mx) ** 2 for v in x), sum((v - my) ** 2 for v in y)
    if sx <= 1e-12 or sy <= 1e-12:
        return None, None
    sxy = sum((u - mx) * (v - my) for u, v in zip(x, y))
    return round(sxy / math.sqrt(sx * sy), 3), round(sxy / sy, 2)


def back(pts, days):
    """close about `days` before the last point, or None when the record is shorter"""
    import datetime as dt
    d = dt.date.fromisoformat(pts[-1][0])
    want = (d - dt.timedelta(days=days)).isoformat()
    if pts[0][0] > (d - dt.timedelta(days=days - 10)).isoformat():
        return None
    v = None
    for a, c in pts:
        if a <= want:
            v = c
        else:
            break
    return v if v is not None else pts[0][1]


def worst(pts):
    """(deepest fall percent, from date, to date) over the points"""
    hi, hd, w = 0.0, None, (0.0, None, None)
    for d, c in pts:
        if c > hi:
            hi, hd = c, d
        f = c / hi - 1 if hi else 0.0
        if f < w[0]:
            w = (f, hd, d)
    return round(w[0] * 100, 1), w[1], w[2]


def stats(pts):
    """yearly-rate returns and falls from weekly total-return closes"""
    if len(pts) < 14:
        return {}
    last = pts[-1][1]
    o = {}
    for k, d, y in (("r1", 365, 1), ("r3", 1096, 3), ("r5", 1826, 5)):
        b = back(pts, d)
        if b:
            o[k] = round(((last / b) ** (1.0 / y) - 1) * 100, 1)
    b = back(pts, 91)
    if b:
        o["q"] = round((last / b - 1) * 100, 1)
    o["dd"], o["dd0"], o["dd1"] = worst(pts)
    r = list(rets(pts).values())[-104:]
    if len(r) >= 26:
        m = sum(r) / len(r)
        o["vol"] = round(math.sqrt(sum((v - m) ** 2 for v in r) / (len(r) - 1) * 52) * 100, 1)
    o["since"] = pts[0][0][:7]
    return o


# ------------------------------------------------------------------------------------------------ the pick
def trade_cost(dv):
    """rough yearly cost, percent, of getting in and out once: the less a fund trades, the wider its buy and sell prices stand apart"""
    if not dv or dv <= 0:
        return 1.5
    return round(min(1.5, max(0.01, 0.30 * (1e6 / dv) ** 0.55)), 3)


def yearly_cost(f):
    return round((f["fee"] if f.get("fee") is not None else 1.0) + trade_cost(f.get("dv")) + (0.10 if (f.get("aum") or 0) < 5e7 else 0.0), 3)


VIABLE = ((2e7, 1e5), (1e7, 3e4), (0, 0))
LEAST = 25                   # a fund that is less than a quarter the thing is not a way to own it


def pick(rows, thing, need_corr=0.80):
    """the plain fund that is almost all the thing, moves with it, can be traded, and costs least to own for a year.
    -> (row or None, rule notes). Never geared, never option-selling, never a note, never thinly traded when a better-traded one exists."""
    ok = lambda r: (not thing.get("pre") or re.search(thing["pre"], r["n"], re.I)) and not (thing.get("pnre") and re.search(thing["pnre"], r["n"], re.I))     # noqa: E731
    own = set(thing.get("own") or [])
    themed = thing["keys"][0].startswith("th:")
    base = [r for r in rows if r["k"] == "ETF" and r["mult"] == 1 and (not r["opt"] or thing.get("allowopt")) and r.get("share") is not None and r.get("fee") is not None and r.get("aum") and not r.get("one")
            and (not r.get("term") or thing.get("term")) and ok(r) and (not themed or r["t"] in own or re.search(thing.get("lev") or "(?!)", r["n"], re.I))]
    seen = 0.0
    for aum, dv in VIABLE:
        c = [r for r in base if r["aum"] >= aum and (r.get("dv") or 0) >= dv]
        if not c:
            continue
        top = max(r["share"] for r in c)
        seen = max(seen, top)
        if top < LEAST:
            continue
        c2 = [r for r in c if r["share"] >= 0.85 * top]
        if any(not r["etn"] for r in c2):
            c2 = [r for r in c2 if not r["etn"]]
        cs = [r["corr"] for r in c2 if r.get("corr") is not None]
        if cs:
            c2 = [r for r in c2 if r.get("corr") is not None and r["corr"] >= min(need_corr, max(cs) - 0.05)]
        best = min(c2, key=lambda r: (r["cost"] + 0.01 * (top - r["share"]), -(r["aum"] or 0)))
        return best, {"rivals": len(c2), "top_share": top}
    return None, {"rivals": 0, "top_share": seen or None}


def usd(v):
    if v is None:
        return "?"
    a = abs(v)
    return ("$%.1f trillion" % (v / 1e12)) if a >= 1e12 else ("$%.1f billion" % (v / 1e9)) if a >= 1e9 else ("$%.0f million" % (v / 1e6)) if a >= 1e6 else ("$%.0f,000" % (v / 1e3)) if a >= 1e3 else "$%.0f" % v


def pctw(v):
    return "%.0f%%" % v if v >= 1 else "under 1%"


MON = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()


def when(d):
    return "%s %s" % (MON[int(d[5:7]) - 1], d[:4]) if d else "?"


def reasons(best, rows, thing, note):
    """why this one, in plain sentences; and what can go wrong"""
    plain = [r for r in rows if r["k"] == "ETF" and r["mult"] == 1 and not r["opt"] and r["t"] != best["t"]]
    why, risk = [], []
    nxt = max((r["share"] for r in rows if r["k"] == "ETF" and r["mult"] == 1 and r["t"] != best["t"] and r.get("share") is not None), default=None)
    kind = thing["keys"][0].split(":")[0]
    what = low(thing["name"])
    n = sum(1 for r in plain if r.get("share") is not None and best.get("share") and r["share"] >= 0.85 * best["share"])
    much = pctw(best["share"]) if best.get("share") is not None else "?"
    like = "" if not n else " Of the %d plain funds that hold about as much, it costs least to own for a year%s." % (n + 1, " among those that move with it" if n > 3 else "")
    if kind == "m":
        why.append("It exists to hold %s, with nothing geared%s." % (what, "" if thing.get("allowopt") else " and no options sold on it") if not thing.get("allowopt") else "It was built for exactly this.")
    elif kind == "ov":
        why.append("It is the same as %s, line by line: %s of it matches.%s" % (thing["bm"], much, like) if best["t"] != thing["bm"] else "It is this market in one fund.%s" % like)
    elif kind == "th":
        why.append("It was built for this theme and %s of it sits in companies.%s" % (much, like))
    elif nxt is None or nxt < 0.6 * best["share"]:
        why.append("%s of it is %s.%s" % (much, what, " The next closest ETF holds %s." % pctw(nxt) if nxt is not None else " No other ETF comes close."))
    else:
        why.append("%s of it is %s.%s" % (much, what, like))
    if best.get("fee") is not None:
        c = "%.2f" % (best["fee"] * 10)
        why.append("It costs $%s a year on every $1,000." % (c[:-3] if c.endswith(".00") else c))
    if best.get("corr") is not None and best["t"] != thing.get("bm") and best["corr"] >= 0.9:
        why.append("Week by week it moves almost exactly with %s, the fund that stands for this market." % thing["bm"])
    if best.get("yld") and best["yld"] >= 2:
        why.append("It paid out %.1f%% of its price over the last year." % best["yld"])
    if (best.get("aum") or 0) < 1e8 or (best.get("dv") or 0) < 2e6:
        risk.append("It is small: %s in it, about %s traded a day. Use a limit order." % (usd(best.get("aum")), usd(best.get("dv"))))
    st = thing.get("today") or {}
    if best.get("dd") is not None and best["dd"] < -3:
        risk.append("Its deepest fall since %s was %.0f%% (%s to %s)." % (when((best.get("since") or best["dd0"]) + "-01"), -best["dd"], when(best["dd0"]), when(best["dd1"])))
    if st.get("worst") is not None and st["worst"] < (best.get("dd") or 0) - 5 and st.get("worst0"):
        risk.append("This market itself once fell %.0f%% (%s to %s)." % (-st["worst"], when(st["worst0"] + "-01"), when(st["worst1"] + "-01")))
    if (best.get("fee") or 0) > 3:
        risk.append("Most of that yearly cost is what the lenders inside it spend themselves, which the rules make the fund count as its own.")
    if best.get("etn"):
        risk.append("It is a bank's note, so you also depend on that bank paying.")
    if best.get("k1"):
        risk.append("It sends a K-1 tax form each spring.")
    if thing["keys"][0] in METAL:
        risk.append("The IRS taxes long-term gains on metal funds at up to 28%.")
    if thing.get("note"):
        risk.append(thing["note"])
    return why, risk


def low(name):
    """a thing's name inside a sentence"""
    w = name.split()[0]
    places = {t["name"] for t in THINGS if t["cls"] == "Countries and regions"}
    if name in places:
        return "in " + (name if name not in ("Emerging markets", "Frontier markets", "Rich countries outside the US") else name[0].lower() + name[1:])
    if name in {t["name"] for t in THINGS if t["cls"] == "Currencies" and not t["name"].startswith("Emerging")}:
        return "the " + (name if name.split()[0] != "Euro" else "euro")
    return name if w in PROPER or name[:2].isupper() else name[0].lower() + name[1:]


PROPER = frozenset("Treasury Treasuries S&P Nasdaq Dow US CCC-rated B-rated BB-rated BBB-rated AAA-rated XRP BNB China Bitcoin Ether Solana Dogecoin Litecoin Chainlink Avalanche Cardano Sui Hedera Japanese British Swiss Australian Canadian Euro".split())


def cousin(r):
    """a geared or inverse fund on a wider or different index says so (SJB is short all junk bonds, not CCC alone)"""
    return " It follows a wider or slightly different market, so it won't match exactly." if r.get("corr") is not None and abs(r["corr"]) < 0.93 else ""


def alts(rows, best, inverse_only=False):
    """named second choices: each only when it adds something the first does not"""
    out = []
    ok = lambda r: (r.get("aum") or 0) >= 2e7 and (r.get("dv") or 0) >= 1e5                                # noqa: E731
    bs = best["share"] if best else 0
    pure = [r for r in rows if r["k"] in ("ETF", "CEF") and r["mult"] == 1 and r.get("share") is not None and ok(r) and (not best or r["t"] != best["t"])]
    near = [r for r in pure if r["share"] >= 0.6 * bs]
    by = (best.get("yld") if best else 0) or 0
    inc = [r for r in near if r.get("yld") and r["yld"] >= by + 1.0 and not r.get("yld_odd") and (r["opt"] or r["yld"] <= min(14, by + 8)) and (r.get("corr") is None or r["corr"] >= 0.5)]
    if inc:
        r = max(inc, key=lambda r: r["yld"])
        out.append(["income", r["t"], "Pays more: %.1f%% over the last year%s.%s" % (r["yld"], ", by borrowing" if r.get("borrow") and r["borrow"] >= 10 else ", by selling options" if r["opt"] else "",
                                                " Its price fell too: all in, it %s %.0f%%." % ("lost" if r["r1"] < 0 else "made", abs(r["r1"])) if r.get("r1") is not None and r["r1"] < r["yld"] - 3 else "")])
    big = [r for r in near if best and (r.get("dv") or 0) >= 5 * (best.get("dv") or 1) and not r["opt"] and r["k"] == "ETF" and r["fit"] and (r.get("corr") or 0) >= 0.9]
    if big:
        r = max(big, key=lambda r: r["dv"])
        out.append(["liquid", r["t"], "Easiest to trade: about %s changes hands a day." % usd(r["dv"])])
    disc = [r for r in pure if r["k"] == "CEF" and r.get("disc") is not None and r["disc"] <= -8 and r["share"] >= 0.4 * max(bs, 1)]
    if disc:
        r = min(disc, key=lambda r: r["disc"])
        out.append(["discount", r["t"], "Sells for %.0f%% less than what it holds is worth." % -r["disc"]])
    up = [r for r in rows if r["mult"] > 1 and ok(r)]
    if up:
        r = max(up, key=lambda r: r["dv"])
        out.append(["geared", r["t"], "Moves about %g times as much each day. For days, not months.%s" % (r["mult"], cousin(r))])
    dn = [r for r in rows if r["mult"] < 0 and ok(r)]
    if dn:
        r = max(dn, key=lambda r: ((r["mult"] == -1), r["dv"]))
        out.append(["falls", r["t"], "Gains when it falls (%gx each day).%s" % (r["mult"], cousin(r))])
    return out


COLS = ["t", "n", "k", "share", "src", "corr", "fee", "yld", "aum", "dv", "mult", "r1", "r3", "r5", "dd", "to", "disc", "disc_avg", "borrow", "flags", "cost", "since"]
SRC = {"lines": "h", "nport": "s", "issuer": "i", "match": "m", "name": "n"}


def row_out(r):
    flags = "".join(c for c, on in (("o", r["opt"]), ("e", r["etn"]), ("k", r["k1"]), ("a", r.get("active")), ("y", r.get("yld_odd")), ("t", r.get("term"))) if on)
    src = r.get("src")
    v = {"src": [SRC.get(src[0], "?"), src[1]] if src else None, "flags": flags or None}
    return [v[c] if c in v else r.get(c) for c in COLS]


ORDER = {"ETF": 0, "CEF": 1, "MF": 2, "INT": 3}
CAP = {"ETF": 60, "CEF": 25, "MF": 12, "INT": 8}


def ways(thing, funds, px, bm_pts):
    """every fund that holds the thing (plain ones by share), then geared and inverse ones found by name. -> list of rows"""
    rows = []
    for f in funds:
        if f.get("one"):
            continue
        if f["mult"] != 1 and not thing.get("keepinverse"):
            if not (thing.get("lev") and re.search(thing["lev"], f["n"], re.I)) or not lev_ok(f, thing):
                continue
            s, src = None, None
        else:
            s, src = share_of(f, thing)
            if s is None or s < 5 or not matches(f, thing):
                continue
            if f["mult"] != 1:
                f = dict(f, mult=1)
        fit = bool((not thing.get("pre") or re.search(thing["pre"], f["n"], re.I)) and not (thing.get("pnre") and re.search(thing["pnre"], f["n"], re.I))
                   and (not thing["keys"][0].startswith("th:") or f["t"] in (thing.get("own") or ()) or re.search(thing.get("lev") or "(?!)", f["n"], re.I)))
        rows.append(dict(f, share=s, src=src, fit=fit))
    if not rows:
        return []
    plain = sorted((r for r in rows if r["mult"] == 1), key=lambda r: -(r["share"] or 0))
    top = max((r["share"] for r in plain if (r.get("aum") or 0) >= 1e7), default=0)
    keep = []
    for k in ("ETF", "CEF", "MF", "INT"):
        ks = [r for r in plain if r["k"] == k]
        ks.sort(key=lambda r: (not r["fit"], -(r["share"] or 0)))
        near = [r for r in ks if r["share"] >= 0.5 * top]
        if len(near) < 12:
            near = ks[:max(12, len(near))]
        near.sort(key=lambda r: (not r["fit"], -(1 if r["share"] >= 0.85 * top else 0), -(r.get("aum") or 0)))
        keep += near[:CAP[k]]
    keep += sorted((r for r in rows if r["mult"] != 1), key=lambda r: -(r.get("dv") or 0))[:16]
    out = []
    for r in keep:
        p = px.get(r["t"])
        if p:
            r["corr"], r["beta"] = corr(p, bm_pts) if bm_pts else (None, None)
            r.update(stats(p))
            r["to"] = p[-1][0]
        elif r.get("mret_corr") is not None:
            r["corr"] = r["mret_corr"]
        if r["mult"] != 1 and r.get("corr") is not None and r["corr"] * r["mult"] < 0:
            continue                                        # named like it, does not move like it
        if r["mult"] != 1 and r.get("corr") is not None and abs(r["corr"]) < 0.75:
            continue
        r["cost"] = yearly_cost(r) if r["k"] == "ETF" else None
        out.append(r)
    return out


def lev_ok(f, thing):
    cls = {"Bonds": ("Fixed Income",), "Commodities": ("Commodities",), "Currencies": ("Currency",), "Crypto": ("Currency", "Equity", "Multi Asset"), "Volatility": None}.get(thing["cls"], ("Equity", "Real Estate", "Multi Asset"))
    if cls and f.get("cls") not in cls:
        return False
    return f.get("focus") != "Single Stock" or thing["cls"] == "Crypto"


def sort_rows(rows, best):
    """the pick first, then plain funds by share and size, closed-end, mutual, interval, then geared and inverse"""
    return sorted(rows, key=lambda r: (0 if best and r["t"] == best["t"] else 1, 0 if r["mult"] == 1 else 1, ORDER[r["k"]], not r.get("fit", True), -(100 if (r["share"] or 0) >= 85 else r["share"] or 0), -(r.get("aum") or 0)))


# ------------------------------------------------------------------------------------------------ long history and today
def to_monthly(pts):
    out = {}
    for d, c in pts:
        out[d[:7]] = c
    return out


def splice(series, keep=()):
    """[{ym: level}, ...] oldest source first -> one level series: each later source takes over from its first month in common, scaled to join, unless the place of the one
    before is in keep (an index that is better than the fund after it: that fund then only carries it on past its last month). -> ([(ym, level)], [first month of each source used])"""
    out, starts = {}, []
    for n, s in enumerate(series):
        if not s:
            starts.append(None)
            continue
        ks = sorted(s)
        if not out:
            out = dict(s)
            starts.append(ks[0])
            continue
        last = max(out)
        common = [k for k in ks if k in out]
        if common:
            held = any(i in keep and series[i] for i in range(n))
            j = common[0] if not held else common[-1] if ks[-1] > last else None
            if j is None or ks[-1] < last:
                starts.append(None)
                continue
            f = out[j] / s[j]
            for k in ks:
                if k > j:
                    out[k] = s[k] * f
            starts.append(j)
        else:
            starts.append(None)
    return sorted(out.items()), starts


def filled(ms):
    """drop everything before a hole of more than two months, so a chart never joins across missing years"""
    ks = [k for k, _ in ms]
    cut = 0
    for i in range(1, len(ks)):
        gap = (int(ks[i][:4]) - int(ks[i - 1][:4])) * 12 + int(ks[i][5:7]) - int(ks[i - 1][5:7])
        if gap > 3:
            cut = i
    return ms[cut:]


def today(ms):
    """where the market stands now, from its monthly total-return levels"""
    if len(ms) < 14:
        return None
    v = [x for _, x in ms]
    last = v[-1]
    o = {"m1": round((last / v[-2] - 1) * 100, 1), "m3": round((last / v[-4] - 1) * 100, 1), "m12": round((last / v[-13] - 1) * 100, 1)}
    o["avg10"] = round((last / (sum(v[-10:]) / 10.0) - 1) * 100, 1)
    if len(v) > 60:
        o["y5"] = round(((last / v[-61]) ** 0.2 - 1) * 100, 1)
    hi = max(v)
    o["drop"] = round((last / hi - 1) * 100, 1)
    w = worst([(k + "-28", x) for k, x in ms])
    o["worst"], o["worst0"], o["worst1"] = w[0], (w[1] or "")[:7], (w[2] or "")[:7]
    r = [math.log(v[i] / v[i - 1]) for i in range(max(1, len(v) - 36), len(v))]
    m = sum(r) / len(r)
    o["vol"] = round(math.sqrt(sum((x - m) ** 2 for x in r) / (len(r) - 1) * 12) * 100, 1) if len(r) > 5 else None
    o["since"], o["to"] = ms[0][0], ms[-1][0]
    yrs = (len(ms) - 1) / 12.0
    o["cagr"] = round(((last / v[0]) ** (1 / yrs) - 1) * 100, 1)
    return o


def single_stock(funds, names):
    """{ticker: [[fund, name, mult, option-selling, aum, fee, $ a day]]} for funds built on one company"""
    out = defaultdict(list)
    for f in funds:
        t = f.get("one")
        if t and t in names:
            out[t].append([f["t"], f["n"], f["mult"], 1 if f["opt"] else 0, f.get("aum"), f.get("fee"), f.get("dv")])
    for v in out.values():
        v.sort(key=lambda r: (r[2] < 0, r[3], -(r[6] or 0)))
    return dict(out)


def one_name(f, lines, listed):
    """the single company a fund is built on, or None: most of its stock exposure in one listed share, or its name spells the ticker"""
    if f.get("focus") != "Single Stock" and not (f["mult"] != 1 or f["opt"]):
        return None
    if f.get("focus") == "Single Stock":
        for w in re.findall(r"\b[A-Z]{1,5}\b", f["n"]):
            if w in listed and w not in ("ETF", "X", "US", "AI", "T", "REX", "A", "ETN", "LONG", "BULL", "BEAR", "INC", "TR", "II", "YM", "ON", "GO", "NOW", "ALL") and not (w == f["t"]):
                return w
        tot = defaultdict(float)
        for tk, name, w, cl in lines or []:
            if tk in listed and w:
                tot[tk] += abs(w)
        if tot:
            t = max(tot, key=tot.get)
            if tot[t] >= 0.6 * sum(tot.values()):
                return t
        nk = namekey(re.sub(r"(?i)daily|target|long|short|bull|bear|etf|option|income|strategy|\d+(\.\d+)?x|yieldmax|graniteshares|direxion|t-rex|leverage shares|defiance|proshares|ultra|tradr|kurv|roundhill|weeklypay|inverse|yieldboost|rex", " ", f["n"]))
        return listed.get("name:" + nk) if nk else None
    return None


def ccc_stocks(bond_names, by_name):
    """companies with listed shares whose own bonds sit in the CCC fund: exact name matches only. [(issuer, ticker)]"""
    out = {}
    for n in bond_names:
        nk = namekey(re.sub(r"\s\d+(\.\d+)?%.*$|\s+(144A|GLBL|REGS|SR|SEC|GTD|GRO)\b.*$", "", n.upper()))
        hit = by_name.get(nk)
        if hit and nk:
            out.setdefault(hit, n)
    return out


def check_scan_ids():
    ids = {t["id"] for t in THINGS}
    return [s for s in SCAN if s not in ids]
