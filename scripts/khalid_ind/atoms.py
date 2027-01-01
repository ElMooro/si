"""atoms - the readings an indicator may be made of, each with its plain name and where it comes from.

An indicator here is never code: it is a short list of parts, and a part is one reading (or two, as a ratio or a gap), one way of
looking at it (its level, its change over some days, how far it is off its high) and which way his notes say is the bad or the
good way. That keeps every indicator readable, lets a machine write new ones safely, and lets the words be made from the formula."""
from __future__ import annotations

from bisect import bisect_left, bisect_right

import numpy as np

# name: (series ids tried in order, plain name, unit: "price" = change in percent, "rate" = change in points, days before it is stale)
ATOMS = {
    "spx": (("px:SPY",), "the S&P 500", "price", 8), "ndx": (("px:QQQ",), "the Nasdaq 100", "price", 8),
    "small": (("px:IWM",), "US small companies", "price", 8), "eem": (("px:EEM",), "emerging markets", "price", 8),
    "hsi": (("px:HSI",), "Hong Kong stocks", "price", 12), "nikkei": (("px:N225",), "Japanese stocks", "price", 12),
    "dax": (("px:GDAXI",), "German stocks", "price", 12),
    "banks": (("px:XLF",), "bank and finance stocks", "price", 8), "staples": (("px:XLP",), "staples stocks", "price", 8),
    "cyclical": (("px:XLY",), "discretionary stocks", "price", 8), "industry": (("px:XLI",), "industrial stocks", "price", 8),
    "utilities": (("px:XLU",), "utility stocks", "price", 8), "semis": (("px:SMH",), "chip stocks", "price", 8),
    "energy": (("px:XLE",), "energy stocks", "price", 8), "homes": (("px:VNQ",), "real estate stocks", "price", 8),
    "abroad": (("px:EFA",), "developed markets outside the US", "price", 8), "tech": (("px:XLK",), "technology stocks", "price", 8), "health": (("px:XLV",), "health care stocks", "price", 8), "materials": (("px:XLB",), "materials stocks", "price", 8),
    "junk": (("px:HYG",), "high yield bonds", "price", 8), "corporate": (("px:LQD",), "company bonds", "price", 8), "embond": (("px:EMB",), "emerging market bonds", "price", 8), "gas": (("px:NATGAS",), "natural gas", "price", 8),
    "bond": (("px:IEF",), "7 to 10 year Treasuries", "price", 8), "longbond": (("px:TLT",), "long Treasuries", "price", 8),
    "gold": (("px:GOLD",), "gold", "price", 8), "silver": (("px:SILVER",), "silver", "price", 8),
    "copper": (("px:COPPER",), "copper", "price", 8), "oil": (("px:OIL",), "oil", "price", 8), "btc": (("px:BTC",), "bitcoin", "price", 8),
    "dxy": (("px:DXY",), "the dollar index", "price", 8), "jpy": (("fred:DEXJPUS",), "yen per dollar", "price", 12),
    "eur": (("fred:DEXUSEU",), "the euro", "price", 12), "gbp": (("fred:DEXUSUK",), "the pound", "price", 12), "mortgage": (("fred:MORTGAGE30US",), "the 30-year mortgage rate", "rate", 16),
    "lending": (("fred:DRTSCILM",), "banks tightening business loans", "rate", 120), "business": (("fred:BUSLOANS",), "business loans", "price", 25), "aud": (("fred:DEXUSAL",), "the Australian dollar", "price", 12), "krw": (("fred:DEXKOUS",), "won per dollar", "price", 12),
    "cny": (("fred:DEXCHUS",), "yuan per dollar", "price", 12), "chf": (("fred:DEXSZUS",), "Swiss francs per dollar", "price", 12),
    "y3m": (("fred:DGS3MO",), "the 3-month Treasury yield", "rate", 8), "y2": (("fred:DGS2",), "the 2-year Treasury yield", "rate", 8),
    "y5": (("fred:DGS5",), "the 5-year Treasury yield", "rate", 8), "y10": (("fred:DGS10",), "the 10-year Treasury yield", "rate", 8),
    "y30": (("fred:DGS30",), "the 30-year Treasury yield", "rate", 8), "fed": (("fred:DFF",), "the Fed's rate", "rate", 8),
    "real10": (("fred:DFII10",), "the 10-year real yield", "rate", 8), "hopes": (("fred:T10YIE",), "expected inflation", "rate", 8),
    "hy": (("ice:BAMLH0A0HYM2",), "the high yield spread", "rate", 10), "ccc": (("ice:BAMLH0A3HYC",), "the CCC spread", "rate", 10),
    "ig": (("ice:BAMLC0A0CM",), "the investment grade spread", "rate", 10), "baa": (("fred:BAA10Y",), "the Baa company bond spread", "rate", 10),
    "cp": (("gap:cp_bill",), "commercial paper over Treasury bills", "rate", 20),
    "vix": (("fred:VIXCLS",), "the VIX", "rate", 8), "vix3m": (("fred:VXVCLS",), "the 3-month VIX", "rate", 8),
    "bondvol": (("calc:bondvol",), "swings in the 10-year yield", "rate", 10), "fxvol": (("calc:fxvol",), "swings in the dollar", "rate", 10),
    "swings": (("calc:swings",), "the S&P 500's daily swings", "rate", 10),
    "fedassets": (("fred:WALCL",), "the Fed's balance sheet", "price", 16), "tga": (("fred:WTREGEN",), "the Treasury's cash at the Fed", "price", 16),
    "rrp": (("fred:RRPONTSYD",), "cash parked at the Fed", "price", 16), "reserves": (("fred:WRESBAL",), "bank reserves", "price", 16),
    "netliq": (("calc:netliq",), "Fed money left in markets", "price", 16),
    "claims": (("fred:ICSA",), "new jobless claims", "price", 20), "credit": (("fred:TOTBKCR",), "bank credit", "price", 25),
    "jobless": (("fred:UNRATE:12m",), "the jobless rate's change on a year", "rate", 60), "jobless3": (("fred:UNRATE:3m",), "the jobless rate's 3-month change", "rate", 60),
    "jobs": (("fred:PAYEMS:3m",), "job growth over 3 months", "rate", 60), "cpi": (("fred:CPIAUCSL:12m",), "inflation", "rate", 60),
    "corecpi": (("fred:CPILFESL:12m",), "core inflation", "rate", 60), "permits": (("fred:PERMIT:12m",), "building permits on a year", "rate", 60),
    "starts": (("fred:HOUST:12m",), "housing starts on a year", "rate", 60), "output": (("fred:INDPRO:12m",), "factory output on a year", "rate", 60),
    "orders": (("fred:NEWORDER:12m",), "capital goods orders on a year", "rate", 60), "mood": (("fred:UMCSENT:12m",), "consumer mood on a year", "rate", 60),
    "sales": (("fred:RSAFS:12m",), "retail sales on a year", "rate", 60), "m2": (("fred:M2SL:12m",), "the money supply on a year", "rate", 60),
    # added on Dec 28 2026 for the second round over his notes: things he comes back to that had no reading here yet
    "bund": (("fred:IRLTLT01DEM156N",), "Germany's 10-year yield", "rate", 110), "bund3": (("fred:IR3TIB01DEM156N",), "Germany's 3-month rate", "rate", 110), "jgb": (("fred:IRLTLT01JPM156N",), "Japan's 10-year yield", "rate", 110),
    "btp": (("fred:IRLTLT01ITM156N",), "Italy's 10-year yield", "rate", 110), "unemp": (("fred:UNRATE",), "the jobless rate", "rate", 75), "margin": (("fred:BOGZ1FL663067003Q",), "money borrowed to buy stocks", "price", 330),
    "cape": (("jh:cape",), "the S&P 500's price against ten years of earnings", "rate", 130), "above200": (("jh:above200",), "the share of S&P 500 stocks above their 200-day average", "rate", 10),
    "highs": (("jh:highs",), "S&P 500 stocks at new highs minus new lows, two weeks", "rate", 10), "fails": (("jh:fails",), "Treasuries not delivered on time", "price", 25), "repogap": (("jh:repogap",), "repo rates over the Fed's rate, a week's average", "rate", 12),
    "swap": (("fred:SWPT",), "the Fed's dollar loans to other central banks", "rate", 16), "window": (("fred:WLCFLPCL",), "banks borrowing at the Fed's window", "rate", 16), "auction": (("jh:auction",), "demand at Treasury note and bond auctions, three months", "rate", 40),
    "bids": (("jh:bids",), "how close together auction bids are, two months", "rate", 40), "custody": (("fred:WMTSECL1",), "Treasuries the Fed holds for foreign governments", "price", 20), "hideout": (("fred:WRMFNS",), "money funds of private savers", "price", 60),
    "deposits": (("fred:DPSACBW027SBOG",), "bank deposits", "price", 30), "mxn": (("fred:DEXMXUS",), "pesos per dollar", "price", 16), "brl": (("fred:DEXBZUS",), "Brazilian real per dollar", "price", 16),
    "zar": (("fred:DEXSFUS",), "South African rand per dollar", "price", 16), "inr": (("fred:DEXINUS",), "rupees per dollar", "price", 16), "y1": (("fred:DGS1",), "the 1-year Treasury yield", "rate", 8), "eth": (("px:ETH",), "Ether", "price", 8),
    "profits": (("fred:CP",), "company profits", "price", 330),
    # added on Jan 1 2027 from the chart lessons of his videos: all US stocks read at once (crowd.py)
    "crowdlead": (("jh:lead",), "last quarter's leaders now 15 percent or more under their high", "rate", 10), "crowdfail": (("jh:fail",), "fresh breakouts back under where they started", "rate", 10), "crowdsell": (("jh:sell",), "stocks whose volume goes to down days", "rate", 10),
    "crowdsplit": (("jh:split",), "US stocks at one-year highs and at one-year lows at the same time", "rate", 10),
    # added on Dec 31 2026: things his notes name that had no reading here yet
    "unpaid": (("fred:DRALACBS",), "loans behind on their payments", "rate", 260), "homeprice": (("fred:CSUSHPINSA",), "US home prices", "price", 150), "factoryprice": (("fred:PPIACO:12m",), "factory prices on a year", "rate", 60),
    "toplike": (("calc:toplike",), "how closely the S&P 500's last year matches a past top", "rate", 8), "bondlink": (("calc:bondlink",), "stocks and Treasuries moving together, 6 months", "rate", 10), "dollarlink": (("calc:dollarlink",), "stocks and the dollar moving together, 6 months", "rate", 10)}
OPS = ("level", "pct", "chg", "off_high", "off_low", "vs_avg")
SPAN = {5: "a week", 10: "two weeks", 21: "a month", 42: "2 months", 63: "3 months", 126: "6 months", 189: "9 months", 252: "a year", 504: "2 years"}


def split(x):
    """'copper/gold' -> (copper, '/', gold); 'y10-y3m' -> (y10, '-', y3m); 'dxy' -> (dxy, None, None)."""
    for s in "/-":
        if s in x:
            a, b = x.split(s)
            return a, s, b
    return x, None, None


def unit(x):
    a, s, _ = split(x)
    return "price" if s == "/" else ATOMS[a][2]


def good(p):
    """a part this file knows how to work out."""
    try:
        a, s, b = split(p["x"])
        if a not in ATOMS or (s and (b not in ATOMS or b == a)) or p["op"] not in OPS or p["want"] not in (1, -1):
            return False
        if s == "/" and (ATOMS[a][2] != "price" or ATOMS[b][2] != "price"):
            return False
        if s == "-" and (ATOMS[a][2] != "rate" or ATOMS[b][2] != "rate"):
            return False
        if p["op"] == "level":
            return unit(p["x"]) == "rate" and "n" not in p
        if p["n"] not in SPAN:
            return False
        return p["op"] in {"price": ("pct", "off_high", "off_low", "vs_avg"), "rate": ("chg", "off_high", "off_low", "vs_avg")}[unit(p["x"])]
    except (KeyError, TypeError, ValueError, AttributeError):
        return False


def name(x):
    a, s, b = split(x)
    if not s:
        return ATOMS[a][1]
    return ("%s against %s" if s == "/" else "%s minus %s") % (ATOMS[a][1], ATOMS[b][1])


def words(p):
    """the part in plain words, made from the formula alone."""
    nm, up = name(p["x"]), p["want"] > 0
    if p["op"] == "level":
        return "%s, %s" % (nm, "high" if up else "low")
    s = SPAN[p["n"]]
    if p["op"] in ("pct", "chg"):
        return "%s, %s over %s" % (nm, "rising" if up else "falling", s)
    if p["op"] == "off_high":
        return "%s, %s its high of %s" % (nm, "close to" if up else "far below", s)
    if p["op"] == "off_low":
        return "%s, %s its low of %s" % (nm, "well above" if up else "close to", s)
    return "%s, %s its average of %s" % (nm, "above" if up else "below", s)


def key(p):
    return "%s|%s|%s|%+d" % (p["x"], p["op"], p.get("n", ""), p["want"])


# ---- working them out ---------------------------------------------------------------------------------------------------------
class Desk:
    """every reading on one calendar (the S&P 500's trading days), as it was known on each day."""

    def __init__(self, series, days):
        self.S, self.days, self._a, self._p = series, np.asarray(days), {}, {}

    def atom(self, a):
        if a not in self._a:
            ids, _, _, stale = ATOMS[a]
            s = next((self.S[i] for i in ids if i in self.S), None)
            self._a[a] = np.full(len(self.days), np.nan) if s is None else s.at(self.days, stale)
        return self._a[a]

    def raw(self, x):
        a, s, b = split(x)
        u = self.atom(a)
        if s:
            v = self.atom(b)
            with np.errstate(all="ignore"):
                u = u / np.where(v > 0, v, np.nan) if s == "/" else u - v
        return u

    def value(self, p):
        """the part's own reading (percent, points or level), before it is placed against its past."""
        k = (p["x"], p["op"], p.get("n"))
        if k not in self._p:
            x, n = self.raw(p["x"]), p.get("n")
            rate = unit(p["x"]) == "rate"
            if p["op"] == "level":
                y = x
            elif p["op"] in ("pct", "chg"):
                b = np.append(np.full(n, np.nan), x[:-n])
                with np.errstate(all="ignore"):
                    y = x - b if rate else (x / np.where(b > 0, b, np.nan) - 1) * 100
            else:
                b = rolling(x, n, {"off_high": "max", "off_low": "min", "vs_avg": "mean"}[p["op"]])
                with np.errstate(all="ignore"):
                    y = x - b if rate else (x / np.where(b > 0, b, np.nan) - 1) * 100
            self._p[k] = y
        return self._p[k]

    def place(self, p):
        """0 to 100: where today's reading stands among all its days so far (no look ahead), turned so that high = what the note describes."""
        r = place(self.value(p))
        return r if p["want"] > 0 else 100 - r


LEARN = 504                      # two years of readings before a part may speak


def rolling(x, n, how):
    """the highest, lowest or average reading of the last n days; at least four fifths of them must be known."""
    ok = np.isfinite(x)
    c = np.append(0, np.cumsum(ok))
    lo = np.maximum(np.arange(len(x)) - n + 1, 0)
    k = c[1:] - c[lo]
    if how == "mean":
        t = np.append(0, np.cumsum(np.where(ok, x, 0)))
        out = (t[1:] - t[lo]) / np.maximum(k, 1)
    else:
        big = np.inf if how == "min" else -np.inf
        w = np.lib.stride_tricks.sliding_window_view(np.append(np.full(n - 1, big), np.where(ok, x, big)), n)
        out = w.min(1) if how == "min" else w.max(1)
    return np.where(k >= int(n * .8), out, np.nan)


def place(y):
    """where each day's value stands among all values up to that day, 0 to 100 (ties share their place)."""
    i = np.flatnonzero(np.isfinite(y))
    out = np.full(len(y), np.nan)
    if len(i) < LEARN:
        return out
    v = y[i]
    seen, r = [], np.empty(len(v))
    for j, z in enumerate(v.tolist()):
        a, b = bisect_left(seen, z), bisect_right(seen, z)
        r[j] = (a + b) / 2 + 1                 # b - a earlier days had the same value
        seen.insert(b, z)
    r = r / np.arange(1, len(v) + 1) * 100
    r[:LEARN - 1] = np.nan
    out[i] = r
    return out


def blend(desk, g):
    """-> (the gauge 0..100 each day, the parts' places). 'avg' = how many of the things he names are there; 'all' = the weakest of
    them, for notes that say it only counts when all come together. At least two thirds of the parts must be known."""
    P = np.array([desk.place(p) for p in g["parts"]])
    n = np.isfinite(P).sum(0)
    need = max(2, int(np.ceil(len(P) * (1 if g.get("how") == "all" else 2 / 3)))) if len(P) > 1 else 1
    with np.errstate(all="ignore"):
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            m = np.nanmin(P, 0) if g.get("how") == "all" else np.nanmean(P, 0)
    return place(np.where(n >= need, m, np.nan)), P


def extras(series, make):
    """readings worked out from others: swings of the 10-year yield and of the dollar (they go back to 1985, the MOVE index only to
    2002), and the Fed's money left in markets. make(id, points) puts one in."""
    def swing(sid, out, logs):
        s = series.get(sid)
        if s is None or len(s.v) < 300:
            return
        d = np.diff(np.log(s.v)) * 100 if logs else np.diff(s.v)
        c = np.cumsum(np.append(0, d * d))
        make(out, [(int(t), float(v)) for t, v in zip(s.t[21:], np.sqrt((c[21:] - c[:-21]) / 21 * 252))])
    swing("fred:DGS10", "calc:bondvol", False)
    swing("px:DXY", "calc:fxvol", True)
    if "calc:swings" not in series:
        swing("px:SPY", "calc:swings", True)
    def link(out, x, y, n=126):
        """how closely two prices' daily moves went together over the last n days, -1 to 1."""
        p, q = series.get(x), series.get(y)
        if p is None or q is None:
            return
        t = np.intersect1d(p.t, q.t)
        if len(t) < 600:
            return
        u, v = (np.diff(np.log(z.at(t))) for z in (p, q))
        S = lambda z: np.cumsum(np.append(0, z))[n:] - np.cumsum(np.append(0, z))[:-n]  # noqa: E731
        with np.errstate(all="ignore"):
            r = (S(u * v) - S(u) * S(v) / n) / np.sqrt((S(u * u) - S(u) ** 2 / n) * (S(v * v) - S(v) ** 2 / n))
        make(out, [(int(d), float(z)) for d, z in zip(t[n:], r) if np.isfinite(z)])
    spx = series.get("px:SPY")
    if spx is not None and len(spx.v) > 1500:
        import tools
        make("calc:toplike", [(int(d), float(z)) for d, z in zip(spx.t, tools.likeness(spx.v)) if np.isfinite(z)])
    link("calc:bondlink", "px:SPY", "px:IEF")
    link("calc:dollarlink", "px:SPY", "px:DXY")
    a, b, c = (series.get("fred:" + k) for k in ("WALCL", "WTREGEN", "RRPONTSYD"))
    if a is not None and b is not None:
        t = a.t
        r = np.nan_to_num(c.at(t, 40)) * 1000 if c is not None else 0          # reverse repo in billions, the others in millions
        make("calc:netliq", [(int(x), float(v)) for x, v in zip(t, a.v - b.at(t, 40) - r) if np.isfinite(v)])
