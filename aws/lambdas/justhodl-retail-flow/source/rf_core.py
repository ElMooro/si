"""rf_core - pure reads of Nasdaq's Retail Trading Activity Tracker for justhodl-retail-flow (no input or output).

activity  = a ticker's share of all retail dollar volume that day (0..1)
sentiment = net retail flow (buy minus sell) over the latest 10 trading days (-100..+100)

Retail is a net buyer most of the time, so every reading is judged against the ticker's own past (a z score over the
last year) as well as by its sign. States:
  CAPITULATING  selling far beyond its own normal (z <= -1.5, sentiment < 0), heavier than usual activity (surge >= 1.3)
                and the price is down hard (1 month <= -10% or 15%+ under its 3-month high). With no price: z <= -2.
  BUYING_DIP    buying beyond normal (z >= 1, sentiment > 0) while the price fell 10%+ over a month.
  CHASING       buying far beyond normal (z >= 1.5, sentiment > 0), surge >= 1.5 and the price up 20%+ over a month.
  SELLING_RIP   selling beyond normal (z <= -1, sentiment < 0) while the price rose 15%+ over a month.
  BUYING / SELLING / NEUTRAL otherwise, by the sign and size of sentiment (+-10).
"""
from __future__ import annotations

import math
from array import array
from datetime import date, timedelta

import smh_build as SMH

NAN = float("nan")
MIN_ACT = 0.00004          # 0.004% of all retail dollars on a 20-day average: names below are counted, not profiled
Z_WINDOW = 252
Z_MIN_OBS = 60
STATE_ORDER = ["CAPITULATING", "BUYING_DIP", "CHASING", "SELLING_RIP", "BUYING", "SELLING", "NEUTRAL"]
STATE_LABEL = {"CAPITULATING": "Capitulating", "BUYING_DIP": "Buying the dip", "CHASING": "Chasing",
               "SELLING_RIP": "Selling into strength", "BUYING": "Buying", "SELLING": "Selling", "NEUTRAL": "Even"}

# companies whose price follows a coin, and miners / metal producers (curated; funds are classified from etfs.json)
CRYPTO_STOCKS = {"MSTR", "COIN", "MARA", "RIOT", "CLSK", "HUT", "IREN", "WULF", "CIFR", "BITF", "BTBT", "HIVE", "CORZ",
                 "BTDR", "GLXY", "HOOD", "SMLR", "BMNR", "SBET", "BTCS", "CRCL", "BLSH", "GEMI", "BKKT", "APLD", "SLNH",
                 "DJT", "NAKA", "UPXI", "DFDV", "HSDT", "FORD", "ETHZ", "BTGD", "GREE", "SOS", "CAN", "ARBK", "ANY",
                 "LMFA", "DGHI", "SDIG", "MIGI", "XXI", "CEP", "TWAV"}
METAL_STOCKS = {"NEM", "GOLD", "B", "AEM", "WPM", "FNV", "KGC", "AU", "RGLD", "PAAS", "AG", "HL", "CDE", "EXK", "FSM",
                "IAG", "EGO", "BTG", "NGD", "OR", "SSRM", "HMY", "GFI", "SBSW", "SAND", "MAG", "SVM", "USAS", "GORO",
                "FCX", "SCCO", "TECK", "HBM", "ERO", "MP", "AA", "CENX", "KALU", "CLF", "X", "NUE", "STLD", "RS",
                "PLL", "UUUU", "CCJ", "UEC", "DNN", "NXE", "LEU", "ALB", "SQM", "LAC", "PPTA", "IDR", "USAR", "TMC",
                "NAK", "SKE", "HYMC", "THM", "VZLA", "AUGO", "CGAU", "DRD", "SA", "TFPM", "MTA", "ASM", "GROY"}

# the groups every day is counted in (asset classes), in the order the page shows them
AGG = ["all", "stocks", "sp500", "etf", "etf_stock", "etf_bond", "etf_cash", "crypto", "metals", "lev", "inv"]
AGG_NAME = {"all": "All retail", "stocks": "Stocks", "sp500": "S&P 500 stocks", "etf": "All funds (ETFs)",
            "etf_stock": "Stock funds", "etf_bond": "Bond funds", "etf_cash": "Cash and T-bill funds",
            "crypto": "Crypto (funds and coin stocks)", "metals": "Metals (funds and miners)",
            "lev": "Leveraged long funds", "inv": "Inverse funds"}
# the tile groups of the heat map (one per ticker), S&P 500 first
TILE_GROUPS = ["S&P 500", "Other stocks", "Stock funds", "Leveraged and inverse", "Crypto", "Metals", "Bond funds",
               "Cash and T-bill funds", "Other funds"]


def norm(t):
    return str(t or "").strip().upper().replace("/", ".").replace("-", ".")


def isnum(x):
    return isinstance(x, (int, float)) and x == x and abs(x) != float("inf")


def r(x, n=2):
    return round(x, n) if isnum(x) else None


# ---------------------------------------------------------------- classification
def classify(t, etf, stock, sp):
    """(tile group, [aggregate groups], extra) for a ticker. etf/stock are the footprint table rows (dicts) or None."""
    aggs = ["all"]
    if etf is not None:
        aggs.append("etf")
        lev, bear = etf.get("lev"), etf.get("bear")
        if lev or bear:
            aggs.append("inv" if bear else "lev")
            name = str(etf.get("n") or "")
            if "Bitcoin" in name or "Ether" in name or "Crypto" in name or "MSTR" in name or "Coinbase" in name:
                aggs.append("crypto")
            if "Gold" in name or "Silver" in name or "Miners" in name:
                aggs.append("metals")
            return "Leveraged and inverse", aggs, "Inverse" if bear else "Leveraged"
        b = SMH.bucket(etf.get("cls"), etf.get("cat"), etf.get("focus"), etf.get("n"), t)
        g = b[0] if b else ""
        name = str(etf.get("n") or "")
        if g == "Stocks" and ("Miners" in name or "Gold" in name or "Silver" in name):
            aggs.append("metals")
            return "Metals", aggs, "Miners funds"
        if g == "Stocks" and ("Bitcoin" in name or "Blockchain" in name or "Crypto" in name):
            aggs.append("crypto")
            return "Crypto", aggs, "Coin company funds"
        if g == "Stocks":
            aggs.append("etf_stock")
            return "Stock funds", aggs, b[1]
        if g == "Bonds":
            aggs.append("etf_bond")
            return "Bond funds", aggs, b[1]
        if g == "Money market":
            aggs.append("etf_cash")
            return "Cash and T-bill funds", aggs, b[1]
        if g == "Crypto":
            aggs.append("crypto")
            return "Crypto", aggs, b[1]
        if g == "Gold and metals":
            aggs.append("metals")
            return "Metals", aggs, b[1]
        return "Other funds", aggs, (b[1] if b else "")
    aggs.append("stocks")
    if t in sp:
        aggs.append("sp500")
    if t in CRYPTO_STOCKS:
        aggs.append("crypto")
        return ("S&P 500" if t in sp else "Crypto"), aggs, "Coin company"
    if t in METAL_STOCKS:
        aggs.append("metals")
        return ("S&P 500" if t in sp else "Metals"), aggs, "Miner / producer"
    sec = (stock or {}).get("sec") or ""
    return ("S&P 500" if t in sp else "Other stocks"), aggs, sec


# ---------------------------------------------------------------- the day aggregates
def day_aggregate(doc, groups_of):
    """One trading day -> {group: [share, net sentiment, buying share, names]} + concentration for 'all'."""
    acc = {}
    acts = []
    for t, a, s in zip(doc["t"], doc["a"], doc["s"]):
        if not isnum(a) or a <= 0:
            continue
        acts.append(a)
        for g in groups_of(norm(t)):
            x = acc.get(g)
            if x is None:
                x = acc[g] = [0.0, 0.0, 0.0, 0.0, 0]     # sum a, sum a*s, sum a with s, sum a with s>0, names
            x[0] += a
            x[4] += 1
            if isnum(s):
                x[1] += a * s
                x[2] += a
                if s > 0:
                    x[3] += a
    total = sum(acts) or 1.0
    out = {}
    for g, x in acc.items():
        out[g] = [x[0] / total, (x[1] / x[2]) if x[2] else None, (x[3] / x[2]) if x[2] else None, x[4]]
    acts.sort(reverse=True)
    sq = sum(a * a for a in acts)
    conc = {"top10": sum(acts[:10]) / total, "top50": sum(acts[:50]) / total,
            "eff": (total * total / sq) if sq else None, "n": len(acts)}
    return out, conc


def week_of(day):
    d = date.fromisoformat(day)
    return (d + timedelta(days=4 - d.weekday())).isoformat()     # the Friday of that week


def weekly(days, rows):
    """Average day rows (lists of numbers / None) by week -> (weeks, rows)."""
    weeks, out, cur, buf = [], [], None, []

    def flush():
        if not buf:
            return
        n = len(buf[0])
        avg = []
        for j in range(n):
            vals = [b[j] for b in buf if isnum(b[j])]
            avg.append(sum(vals) / len(vals) if vals else None)
        weeks.append(cur)
        out.append(avg)
    for d, row in zip(days, rows):
        w = week_of(d)
        if w != cur:
            flush()
            cur, buf = w, []
        buf.append(row)
    flush()
    return weeks, out


def yoy(weeks, vals, lag=52, diff=True):
    """Change from the same week a year earlier (difference for sentiment, ratio-1 for shares)."""
    out = []
    for i, v in enumerate(vals):
        p = vals[i - lag] if i >= lag else None
        if not isnum(v) or not isnum(p):
            out.append(None)
        elif diff:
            out.append(v - p)
        else:
            out.append((v / p - 1.0) if p else None)
    return out


def zscores(vals, window=52, min_obs=26):
    """Trailing z of each value against the window before it."""
    out = []
    for i, v in enumerate(vals):
        prev = [x for x in vals[max(0, i - window):i] if isnum(x)]
        if not isnum(v) or len(prev) < min_obs:
            out.append(None)
            continue
        m = sum(prev) / len(prev)
        sd = math.sqrt(sum((x - m) ** 2 for x in prev) / (len(prev) - 1)) if len(prev) > 1 else 0
        out.append((v - m) / sd if sd > 0 else None)
    return out


# ---------------------------------------------------------------- the ticker panel
class Panel:
    """activity and sentiment for every ticker by day, as float arrays (NaN = no row that day)."""

    def __init__(self):
        self.days = []
        self.act = {}
        self.sen = {}

    def add(self, doc):
        k = len(self.days)
        self.days.append(doc["date"])
        for t, a, s in zip(doc["t"], doc["a"], doc["s"]):
            t = norm(t)
            A = self.act.get(t)
            if A is None:
                A = self.act[t] = array("f", [NAN]) * k
                S = self.sen[t] = array("f", [NAN]) * k
            else:
                S = self.sen[t]
                if len(A) < k:
                    A.extend([NAN] * (k - len(A)))
                    S.extend([NAN] * (k - len(S)))
                elif len(A) > k:          # the same ticker twice in a day (two spellings): keep the first
                    continue
            A.append(a if isnum(a) else NAN)
            S.append(s if isnum(s) else NAN)

    def finish(self):
        n = len(self.days)
        for t in self.act:
            A, S = self.act[t], self.sen[t]
            if len(A) < n:
                A.extend([NAN] * (n - len(A)))
                S.extend([NAN] * (n - len(S)))


def tail_vals(arr, n, end=None):
    end = len(arr) if end is None else end
    return [x for x in arr[max(0, end - n):end] if x == x]


def mean(xs):
    return sum(xs) / len(xs) if xs else None


def own_z(sen, window=Z_WINDOW, min_obs=Z_MIN_OBS, end=None):
    """z of the latest sentiment against the year before it (latest left out of the mean)."""
    end = len(sen) if end is None else end
    if end < 1 or sen[end - 1] != sen[end - 1]:
        return None
    prev = tail_vals(sen, window, end - 1)
    if len(prev) < min_obs:
        return None
    m = sum(prev) / len(prev)
    sd = math.sqrt(sum((x - m) ** 2 for x in prev) / (len(prev) - 1))
    return (sen[end - 1] - m) / sd if sd > 0 else None


def own_pct(sen, window=504, end=None):
    end = len(sen) if end is None else end
    v = sen[end - 1] if end else NAN
    prev = tail_vals(sen, window, end)
    if v != v or len(prev) < Z_MIN_OBS:
        return None
    return sum(1 for x in prev if x <= v) / len(prev)


def state(sen, z, surge, r1m, off3m):
    """One of STATE_ORDER (see module text)."""
    if not isnum(sen):
        return "NEUTRAL"
    zz = z if isnum(z) else 0.0
    su = surge if isnum(surge) else 1.0
    has_px = isnum(r1m) or isnum(off3m)
    down = (isnum(r1m) and r1m <= -0.10) or (isnum(off3m) and off3m <= -0.15)
    if sen < 0 and zz <= -1.5 and su >= 1.3 and (down or (not has_px and zz <= -2.0)):
        return "CAPITULATING"
    if sen > 0 and zz >= 1.0 and isnum(r1m) and r1m <= -0.10:
        return "BUYING_DIP"
    if sen > 0 and zz >= 1.5 and su >= 1.5 and isnum(r1m) and r1m >= 0.20:
        return "CHASING"
    if sen < 0 and zz <= -1.0 and isnum(r1m) and r1m >= 0.15:
        return "SELLING_RIP"
    if sen >= 10:
        return "BUYING"
    if sen <= -10:
        return "SELLING"
    return "NEUTRAL"


def streak(sen):
    """Consecutive latest days on the same side (+n buying, -n selling)."""
    n, side = 0, 0
    for x in reversed(sen):
        if x != x:
            break
        s = 1 if x > 0 else (-1 if x < 0 else 0)
        if s == 0:
            break
        if side == 0:
            side = s
        if s != side:
            break
        n += 1
    return n * side


def price_reads(closes):
    """closes: list of (day, close) oldest first (split-adjusted) -> returns."""
    if not closes:
        return {}
    c = [x[1] for x in closes]
    last = c[-1]

    def ret(n):
        return (last / c[-1 - n] - 1.0) if len(c) > n and c[-1 - n] > 0 else None
    hi3 = max(c[-63:]) if c else None
    hi52 = max(c[-252:]) if c else None
    return {"px": last, "px_day": closes[-1][0], "r1d": ret(1), "r5d": ret(5), "r1m": ret(21), "r3m": ret(63),
            "r1y": ret(252), "off3m": (last / hi3 - 1.0) if hi3 else None, "off52w": (last / hi52 - 1.0) if hi52 else None}


def adjust_splits(closes, splits):
    """closes oldest first; splits [[day, factor], ...] (factor = from/to) -> prices before each day times factor."""
    if not splits or not closes:
        return closes
    out = []
    for d, c in closes:
        f = 1.0
        for sd, fac in splits:
            if d < sd:
                f *= fac
        out.append((d, c * f))
    return out


def clean_jumps(closes, limit=0.6):
    """Cut the history before an unexplained one-day move over 60% (an unrecorded split or a bad print)."""
    for i in range(len(closes) - 1, 0, -1):
        a, b = closes[i - 1][1], closes[i][1]
        if a > 0 and b > 0 and abs(math.log(b / a)) > math.log(1 + limit):
            return closes[i:]
    return closes


def ticker_read(t, act, sen, days, px=None):
    """Current read of one ticker from its panel arrays (and price reads if any)."""
    n = len(days)
    a_last = act[-1] if n else NAN
    s_last = sen[-1] if n else NAN
    a5 = mean(tail_vals(act, 5))
    a20 = mean(tail_vals(act, 20))
    a60 = mean(tail_vals(act, 60))
    a252 = mean(tail_vals(act, 252))
    z = own_z(sen)
    surge = (a5 / a60) if (a5 and a60) else None

    def ago(k):
        if n > k and sen[n - 1 - k] == sen[n - 1 - k] and s_last == s_last:
            return s_last - sen[n - 1 - k]
        return None
    s20 = mean(tail_vals(sen, 20))
    s60 = mean(tail_vals(sen, 60))
    px = px or {}
    st = state(s_last if s_last == s_last else None, z, surge, px.get("r1m"), px.get("off3m"))
    return {"t": t, "act": a_last if a_last == a_last else None, "act5": a5, "act20": a20, "act60": a60,
            "act252": a252, "surge": surge, "sen": s_last if s_last == s_last else None, "chg5": ago(5),
            "chg20": ago(20), "sen20": s20, "sen60": s60, "z": z, "pct": own_pct(sen), "streak": streak(sen),
            "state": st, "flow": (s_last * a20 * 100.0) if (s_last == s_last and a20) else None,
            "r1d": px.get("r1d"), "r5d": px.get("r5d"), "r1m": px.get("r1m"), "r3m": px.get("r3m"),
            "r1y": px.get("r1y"), "off3m": px.get("off3m"), "off52w": px.get("off52w"), "px": px.get("px")}


def daily_states(act, sen, closes_by_day, days, start):
    """State of one ticker on every day from index start (for the research of what came next). Same rules as
    ticker_read, computed with running sums so a whole history costs one pass."""
    from collections import deque
    n = len(days)
    pa, pc, ps, ps2, pcs = [0.0], [0], [0.0], [0.0], [0]
    for k in range(n):
        a, s = act[k], sen[k]
        pa.append(pa[-1] + (a if a == a else 0.0))
        pc.append(pc[-1] + (1 if a == a else 0))
        ps.append(ps[-1] + (s if s == s else 0.0))
        ps2.append(ps2[-1] + (s * s if s == s else 0.0))
        pcs.append(pcs[-1] + (1 if s == s else 0))

    def amean(i0, i1):
        i0 = max(0, i0)
        c = pc[i1] - pc[i0]
        return (pa[i1] - pa[i0]) / c if c else None
    cl = [closes_by_day.get(d) for d in days]
    dq = deque()          # rolling max of the last 64 closes (positions)
    out = []
    for i in range(n):
        c = cl[i]
        while dq and dq[0] < i - 63:
            dq.popleft()
        if c:
            while dq and cl[dq[-1]] <= c:
                dq.pop()
            dq.append(i)
        if i < start:
            continue
        s = sen[i]
        if s != s:
            out.append(None)
            continue
        i0 = max(0, i - Z_WINDOW)
        cnt = pcs[i] - pcs[i0]
        z = None
        if cnt >= Z_MIN_OBS:
            m = (ps[i] - ps[i0]) / cnt
            var = (ps2[i] - ps2[i0] - cnt * m * m) / (cnt - 1)
            z = (s - m) / math.sqrt(var) if var > 1e-12 else None
        a5, a60 = amean(i - 4, i + 1), amean(i - 59, i + 1)
        r1m = (c / cl[i - 21] - 1.0) if (c and i >= 21 and cl[i - 21]) else None
        off3m = (c / cl[dq[0]] - 1.0) if (c and dq) else None
        out.append(state(s, z, (a5 / a60) if (a5 and a60) else None, r1m, off3m))
    return out


def forward_stats(rets):
    xs = sorted(x for x in rets if isnum(x))
    if not xs:
        return {"n": 0}
    n = len(xs)
    med = xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2
    return {"n": n, "median": r(med * 100, 2), "mean": r(sum(xs) / n * 100, 2),
            "up": r(sum(1 for x in xs if x > 0) / n * 100, 1)}


def bucket_label(z):
    if not isnum(z):
        return None
    if z <= -1.5:
        return "Heavy selling (z -1.5 or lower)"
    if z <= -0.5:
        return "Selling (z -1.5 to -0.5)"
    if z < 0.5:
        return "Normal (z -0.5 to 0.5)"
    if z < 1.5:
        return "Buying (z 0.5 to 1.5)"
    return "Heavy buying (z 1.5 or higher)"


BUCKETS = ["Heavy selling (z -1.5 or lower)", "Selling (z -1.5 to -0.5)", "Normal (z -0.5 to 0.5)",
           "Buying (z 0.5 to 1.5)", "Heavy buying (z 1.5 or higher)"]


def market_research(weeks, zs, price_by_week, horizons=((4, "1 month"), (13, "3 months"), (52, "1 year"))):
    """What the market (price_by_week: week -> close) did after weeks in each retail z bucket."""
    idx = {w: i for i, w in enumerate(weeks)}
    pw = [price_by_week.get(w) for w in weeks]
    out = []
    for b in BUCKETS:
        row = {"bucket": b}
        for h, label in horizons:
            rets = []
            for i, z in enumerate(zs):
                if bucket_label(z) != b or i + h >= len(weeks):
                    continue
                a, c = pw[i], pw[i + h]
                if a and c:
                    rets.append(c / a - 1.0)
            row[label] = forward_stats(rets)
        out.append(row)
    base = {}
    for h, label in horizons:
        rets = [pw[i + h] / pw[i] - 1.0 for i in range(len(weeks) - h) if pw[i] and pw[i + h]]
        base[label] = forward_stats(rets)
    del idx
    return {"buckets": out, "all_weeks": base}
