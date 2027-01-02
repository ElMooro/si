"""What's hot: the lists. Pure.

Khalid, 2027-01-01: "In both desktop and mobile app you should highlist hottest themes, hottest etfs, hottest stocks. Etfs and stocks with
biggest inflows and outflows. Stocks and etfs and themes witn biggest mentions".

Nothing here scores a theme or a stock a second time: themes and stocks come from justhodl-theme-heat, fund flows from justhodl-etf-universe.
What is worked out here is the same score over every larger fund, the flow boards, and the mentions against a usual week.
"""
import math
import re
from statistics import mean

FUND_MIN_AUM = 2.5e8             # a fund is ranked when it holds $250M and trades $5M a day
FUND_MIN_DOLLARS = 5e6
SINGLE = re.compile(r"\b(yieldmax|daily (bull|bear|target)|2x|3x|-1x|ultra(pro|short)?|leveraged|inverse|option income|weekly ?pay|single stock|covered call etn)\b", re.I)
SWING = 50.0                     # a flow over half the fund's own assets in the window: in a copied series that is a share count, not buyers
WEEKS = 9                        # this week and the eight before it
MIN_JUMP, JUMP = 15, 1.5
SP = "SPY"
# tickers Reddit's counter cannot tell from a word: left out of the Reddit counts
REDDIT_WORDS = frozenset("""DTE EU ICE ON IT TP JUST ES RR DOW IQ OC DEI AM PUMP ALL NOW BE WEN UP DTC PS OR ET ATR MAGA KW FOR OG CD PR MA HAS LOW SO NI CB CI ED GL IP PSA EW FAST A AI ANY ARE AS AT BIG BY CAN CAR CASH CEO COST DD DO EDIT ELON EPS EV
EVER EYE FL FUN GAIN GO GOOD GPT GROW HE HOPE HR IRS JOB KEY LIFE LINE LIVE LOVE LUV MAIN MAN MAX ME MOD MOVE MY NEW NEXT NICE NO OI ONE OPEN OUT PAY PC PLAY PM PT RE REAL RH ROAD RSI RUN SAFE SEE SELF SHOP STAY SUB TA TECH TELL TL TOP TRUE TV TWO UK US USA
VERY WAY WELL WIN WORK YOU YOLO CC TD CAT FIX MIND BRO PE BOIL HOOD LEAP LEAPS ITM OTM ATH IPO ETF GDP CPI FED SEC FDA NATO MS DC LA NY TX CA AH EOD EOW EOY IMO LMAO LOL WSB CALL PUT BUY SELL HOLD CALLS PUTS GAS OIL GOLD RENT SALE SPOT SNAP TEAM UAE VS IRA HSA ROTH TAX
TACO PLUS STEP DAY DAYS WEEK HIGH MIN KIDS PATH AGI API FCF CIA LINK VC LOT ARR GOAT SMA NYT UI WH GLP PWC IG AAA SF CPA NP TE RNA DNA GP MSS ASIC MSCI DON HERE CFA MD MC SA GT RL NB III BIS MH CSV CO CN DS SD AN RS CL WS RC VPN AKA IR FE PB FR LB REV SHE VG
SN GEO ESG MET DT IE IA PD BBC FTC DAX WANT DRIP DHS VRP BDC CE RF BC BR TS MT TH SMB CMBS SAVE SEAT VALU HELP MEDS SOL WAVE LOOP MOAT BABY AIR BEAT RMD COO BULL BYD HBM PEG TM PAC NGL WTI FLY NOV ACA LEE UA PST SG EL FA HP IMF IRA IMAX FAA KEEL CMC CMS CCI CORN""".split()) - frozenset("SHOP HOOD CAT COST TD SPOT SNAP LUV CAR ELON BOIL".split())


def canon(t):
    t = str(t or "").upper().strip().replace("-", ".").replace("/", ".")
    return "GOOGL" if t == "GOOG" else t


def ok(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def ranks(vals):
    """{key: value|None} -> {key: 0..100 percentile}; ties share the mean rank (theme heat's own rule)"""
    items = sorted((v, k) for k, v in vals.items() if ok(v))
    n, out, i = len(items), {}, 0
    while i < n:
        j = i
        while j + 1 < n and items[j + 1][0] == items[i][0]:
            j += 1
        for q in range(i, j + 1):
            out[items[q][1]] = 100.0 * ((i + j) / 2.0) / (n - 1) if n > 1 else 50.0
        i = j + 1
    return out


def dicts(doc):
    return [dict(zip(doc["columns"], r)) for r in doc["rows"]]


def r1(v, n=1):
    return round(v, n) if ok(v) else None


# ------------------------------------------------------------------------------------------------------------------- hottest
def themes_hot(doc, n=15):
    rows = [t for t in doc.get("themes") or [] if t.get("kind") in ("theme", "asset") and ok(t.get("heat"))]
    rows.sort(key=lambda t: -t["heat"])
    out = []
    for t in rows[:n]:
        p, r, f = t.get("pillars") or {}, t.get("ret") or {}, t.get("flows") or {}
        out.append({"id": t["id"], "name": t["name"], "heat": t["heat"], "chg": t.get("heat_change"), "state": t.get("state"), "momentum": p.get("momentum"), "attention": p.get("attention"), "inflows": p.get("inflows"),
                    "w": None, "m": r.get("1m"), "q": r.get("3m"), "y": r.get("12m"), "flow_w": f.get("w5"), "flow_m": f.get("w20"), "fund": t.get("line")})
    return out, len(rows)


def theme_weeks(rows, moves):
    """the theme's own week, from its main fund"""
    if not moves:
        return rows
    c = moves["columns"]
    for r in rows:
        m = moves["rows"].get(r["fund"])
        if m:
            r["w"] = m[c.index("w")]
    return rows


def stocks_hot(doc, n=25):
    c = doc["columns"]
    out = []
    for t in doc.get("list") or []:
        r = doc["rows"].get(t)
        if not r:
            continue
        d = dict(zip(c, r))
        fl, pr = d.get("flow") or [], d.get("press") or []
        out.append({"t": t, "name": d["name"], "heat": d["heat"], "chg": d.get("chg"), "momentum": d.get("momentum"), "attention": d.get("attention"), "inflows": d.get("inflows"), "d": d.get("d"), "w": d.get("w"), "m": d.get("m"), "q": d.get("q"), "y": d.get("y"),
                    "flow_w": fl[1] if len(fl) > 1 else None, "press_w": pr[1] if len(pr) > 1 else None, "themes": d.get("themes") or []})
        if len(out) == n:
            break
    return out


def fund_field(funds):
    """screen funds -> the plain funds large and busy enough to rank"""
    return [f for f in funds if not f["lev"] and not f["inv"] and ok(f["aum"]) and f["aum"] >= FUND_MIN_AUM and ok(f["adv"]) and f["adv"] >= FUND_MIN_DOLLARS and ok(f["m6"]) and not SINGLE.search(f["name"] or "")
            and not (f["cls"] == "Fixed Income" and re.search(r"ultra[- ]?short|t-?bill|0-3 month|1-3 month|0-1 year|treasury bill|floating rate treasury|money market|cash", "%s %s" % (f["name"], f["focus"]), re.I))]


def week_change(rows, splits=()):
    """[(day, close)] oldest first -> percent over the last five sessions, the same week as the stocks', on today's share count"""
    if len(rows) < 6:
        return None
    (d, a), b = rows[-6], rows[-1][1]
    for day, f in splits:
        if d < day and f:
            a *= f
    return round(100.0 * (b / a - 1), 2) if a and b else None


def surge(rows, recent=21, base=252):
    """[dollars traded a session], oldest first -> log(mean of the last 21 / mean of the 252 before)"""
    if len(rows) < recent + base:
        return None
    a, b = [v for v in rows[-recent:] if v], [v for v in rows[-(recent + base):-recent] if v]
    if len(a) < recent * 0.6 or len(b) < base * 0.6:
        return None
    return math.log(mean(a) / mean(b))


def funds_hot(field, universe, dollars, W, n=25):
    """field (screen rows), {ticker: ETF universe row}, {ticker: [dollars traded]} -> the same score as theme heat over every larger fund"""
    flow = {f["t"]: universe.get(f["t"]) or {} for f in field}
    good = {t: u for t, u in flow.items() if u.get("current")}
    mom = ranks({f["t"]: f["m6"] for f in field})
    att = ranks({f["t"]: surge(dollars.get(f["t"]) or []) for f in field})

    def pct(t, w):
        u = good.get(t) or {}
        v = u.get(w)
        p = 100.0 * v / u["aum"] if ok(v) and ok(u.get("aum")) and u["aum"] > 0 else None
        return None if p is None or abs(p) > SWING else p
    p20 = ranks({f["t"]: pct(f["t"], "w20") for f in field})
    p60 = ranks({f["t"]: pct(f["t"], "w60") for f in field})
    out = []
    for f in field:
        t = f["t"]
        fl = [x for x in (p20.get(t), p60.get(t)) if x is not None]
        parts = {"momentum": mom.get(t), "attention": att.get(t), "inflows": mean(fl) if fl else None}
        if parts["momentum"] is None or parts["attention"] is None or parts["inflows"] is None:
            continue                                                       # a fund with a part missing would be ranked on less than the others
        heat = sum(W[k] * v for k, v in parts.items()) / sum(W[k] for k in parts)
        u = good[t]
        out.append({"t": t, "name": f["name"], "heat": round(heat, 1), "momentum": r1(parts["momentum"]), "attention": r1(parts["attention"]), "inflows": r1(parts["inflows"]), "d": f["d1"], "w": f["w1"], "m": f["m1"], "q": f["m3"], "y": f["y1"],
                    "flow_w": u.get("w5"), "flow_m": u.get("w20"), "aum": f["aum"], "cls": f["cls"]})
    out.sort(key=lambda r: -r["heat"])
    return out[:n], len(out)


# --------------------------------------------------------------------------------------------------------------- money in and out
def fund_flows(funds, prices, n=15):
    """every fund whose figures are current -> {d|w|m: {in, out, n}}; flows are shares created less redeemed"""
    out, left = {}, set()
    for k, col in (("d", "w1"), ("w", "w5"), ("m", "w20")):
        rows = []
        for f in funds:
            v = f.get(col)
            if not f["current"] or not ok(v) or not ok(f["aum"]) or f["aum"] <= 0:
                continue
            p = 100.0 * v / f["aum"]
            if abs(p) > SWING and f.get("src") != "issuer":              # the issuer's own count is believed, a copied one that swings this far is not
                left.add(f["t"])
                continue
            rows.append({"t": f["t"], "name": f["name"], "flow": v, "share": round(p, 2), "aum": f["aum"], "as_of": f["as_of"], "lev": bool(f["lev"]), "cls": f["cls"], "chg": (prices.get(f["t"]) or {}).get({"d": "d1", "w": "w1", "m": "m1"}[k])})
        rows.sort(key=lambda r: -r["flow"])
        out[k] = {"in": [r for r in rows[:n] if r["flow"] > 0], "out": [r for r in rows[::-1][:n] if r["flow"] < 0], "n": len(rows)}
    return out, sorted(left)


def through(flow, j):
    """money through the funds holding a stock. A week over three times its month comes from one fund's misread holding, not from buyers
    (AutoZone, Dec 31 2026: $3.0B in a week, $81M in the month around it): left blank"""
    v = (flow or [None] * 5)[j]
    if j == 1 and ok(v) and abs(v) > 3e8 and ok(flow[2]) and abs(v) > 3 * abs(flow[2]):
        return None
    return v


def stock_flows(moves, n=15):
    """A stock has no inflow of its own: every share bought is a share sold. `press` is the estimate (which end of the day's range it closed at,
    times the dollars traded), `flow` the money that came through the funds holding it."""
    c = moves["columns"]
    i = {k: c.index(k) for k in c}
    out = {}
    for k, j, ch in (("d", 0, "d"), ("w", 1, "w"), ("m", 2, "m")):
        rows = []
        for t, r in moves["rows"].items():
            p = (r[i["press"]] or [None] * 5)[j]
            if not ok(p) or t == "GOOG" or not ok(r[i["cap"]]) or r[i["blank"]]:
                continue
            f, s = through(r[i["flow"]], j), (r[i["press_share"]] or [None] * 5)[j]
            rows.append({"t": t, "name": r[i["name"]], "press": p, "share": s, "funds": f, "cap": r[i["cap"]], "chg": r[i[ch]]})
        by = sorted(rows, key=lambda r: -r["press"])
        th = sorted([r for r in rows if ok(r["funds"])], key=lambda r: -r["funds"])
        out[k] = {"in": [r for r in by[:n] if r["press"] > 0], "out": [r for r in by[::-1][:n] if r["press"] < 0], "funds_in": [r for r in th[:n] if r["funds"] > 0], "funds_out": [r for r in th[::-1][:n] if r["funds"] < 0], "n": len(rows)}
    return out


# ------------------------------------------------------------------------------------------------------------------------ mentions
def week_sums(days, get, total):
    """days: [dict|None] newest last, 7 x WEEKS of them -> ([{key: sum}] per week oldest first, [total] per week, [days that answered])"""
    sums, tot, had = [], [], []
    for w in range(WEEKS):
        part = days[w * 7:(w + 1) * 7]
        s, n, h = {}, 0, 0
        for d in part:
            if not d:
                continue
            h += 1
            n += total(d)
            for k, v in get(d).items():
                s[k] = s.get(k, 0) + v
        sums.append(s)
        tot.append(n)
        had.append(h)
    return sums, tot, had


def usual(sums, tot, k):
    """what a usual week would bring in a week with as much talk as this one: the name's share of all talk over the weeks before, times this
    week's talk. A holiday week has half the headlines, and a fall in every count would otherwise read as everyone losing interest."""
    past = [(s.get(k, 0), t) for s, t in zip(sums[:-1], tot[:-1]) if t]
    den = sum(t for _, t in past)
    return (sum(v for v, _ in past) / den * tot[-1]) if den and tot[-1] else None


def mention_rows(keys, name_of, sources, extra=None):
    """sources: [(id, sums, tot)] -> rows with the count of each source this week, the usual, the change and nine weeks at this week's size"""
    rows = []
    for k in keys:
        by, exp, wk, known = {}, 0.0, [0.0] * WEEKS, False
        for sid, sums, tot in sources:
            by[sid] = sums[-1].get(k, 0)
            u = usual(sums, tot, k)
            if u is not None:
                exp += u
                known = True
            for w in range(WEEKS):
                if tot[w] and tot[-1]:
                    wk[w] += sums[w].get(k, 0) / tot[w] * tot[-1]
        n = sum(by.values())
        if not n:
            continue
        row = {"k": k, "name": name_of(k), "n": n, **by, "usual": round(exp, 1) if known else None, "x": round(n / exp, 2) if known and exp >= 2 else None, "new": bool(known and exp < 2), "wk": [int(round(v)) for v in wk]}
        if extra:
            row.update(extra(k) or {})
        rows.append(row)
    rows.sort(key=lambda r: (-r["n"], r["k"]))
    return rows


def jumping(rows, n=12):
    """the ones talked about far more than usual: at least 15 mentions and half as many again"""
    hot = [r for r in rows if r["n"] >= MIN_JUMP and (r["new"] or ok(r["x"]) and r["x"] >= JUMP)]
    return sorted(hot, key=lambda r: -(r["n"] / max(r["usual"] or 0, 1.0)))[:n]


def reddit_day(doc):
    """justhodl-retail-sentiment's document -> {day, n, m: {ticker: mentions}} or None"""
    c = (doc.get("communities") or {}).get("all-stocks") or {}
    rows = c.get("rows") or []
    if len(rows) < 50:
        return None
    m = {}
    for r in rows:
        t = canon(r.get("symbol"))
        if t and t not in REDDIT_WORDS and ok(r.get("mentions")):
            m[t] = m.get(t, 0) + int(r["mentions"])
    return {"n": sum(m.values()), "m": m}
