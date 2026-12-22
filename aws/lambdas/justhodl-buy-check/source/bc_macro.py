"""bc_macro - Khalid's market rules for the buy checklist, read on any day since 1996 with only what was published by then.

His words (2026-12-21 16:59 and 17:12 UTC) and how each rule reads them:
  spx     "analyze sp500 trend ... start with the 3M trend first and go down to 1 Month if needs to. Sp500 have to be in an uptrend.
          No sp500 down trend No sp500 sideways" - the chart's trend on 3-month bars (last 12); when that reads sideways, the trend
          on monthly bars (last 12) decides. Passes only when it reads ascending.
  dxy     "DXY has to be in a downtrend or sideways. Definitely not in an uptrend" - the same 3M-then-1M read; passes unless ascending.
  credit  "credit spread especially ice boa semiworst. Spreads have to be in a downtrend and narrowing. Never ever spreading or
          spiking" - ICE BofA US high yield semi-annual yield to worst lower than 3 months ago, the high yield spread no wider than
          3 months ago, and the spread not up 0.5 points or more in the last month.
  rates   "10 year us treasury and treausury Auctions they have to be calm. And us10y have to be dropping in a clear down trend" -
          the 10-year yield at least 0.15 points under 3 months ago and under its 6-month average, not up 0.25 points or more in
          a month, and the last 10-year and 30-year auctions calm (demand no weaker than their last 12 auctions' usual range).
  fed     "fred balance sheet and fred liquidity and us securities held outright all of it has to be expanding" - the Fed's total
          assets, net liquidity (assets minus the Treasury's account and reverse repos) and securities held outright all higher
          than 13 weeks ago (published weekly since December 2002).
  repo    "sofr overnight repo market: repo market has to be calm" - the overnight rate (SOFR from April 2018, fed funds before)
          no more than 0.05 points over the top of the Fed's range (its target before December 2008) and no day in the last
          month more than 0.15 points over it.
  infl    "inflation has to be contained no crazy inflation above 3%" - the latest published CPI no more than 3.0% above a year
          earlier.
  ciss    "CiSS sovereign systematic risk for usa, japan, europe" - the ECB's systemic stress indexes (US, euro area and euro area
          sovereign stress) under their 1999-2010 75th percentile and not up 0.10 in 3 months; Japan has no CISS at the ECB, so
          Japan reads from the Nikkei (not 15% or more under its 3-month high) and the yen (not moved 5% or more in a month).
  world   "frontier markets and emerging markets: they have to be expanding. Never contracting ... Same for developed markets:
          spain, france, netherlands, finland" - emerging and frontier groups up over 13 weeks with at least half their markets
          over their 40-week averages; Spain, France, the Netherlands and Finland each up over 13 weeks and over its 40-week
          average.
  mfg     "check manufacturing, industrial production" - industrial production and manufacturing output (the latest published
          month) higher than 6 months earlier.
  jobs    "unemployment yoy percentage change especially in las Vegas and California african American men unemployment yoy
          percentage change" - the unemployment rate of the US, California, Las Vegas and Black men (20 and over), each as a
          3-month average against the same 3 months a year earlier; fails when any of them is up 10% or more.
  crisis  "check all signs for black swans and financial crisis and make sure no signs for such a thing exists" - the Chicago
          Fed's financial conditions index at or under zero (not tighter than usual), the VIX under 30, the St. Louis Fed's stress
          index under 1; on the live read also the crisis score under its alarm line and no canary war room alarm.
  junk    "analyze how junk and high yield bonds are doing they must going up and sideways. Never dumping" - the ICE BofA US
          high yield total return index (HYG / JNK where the index is not read): fails when it fell 2% or more in 4 weeks or
          in 13 weeks.
  angel   "analyze fallen angel bond etfs" - the fallen angel fund ANGL (from 2012; FALN shown beside it), before that the ICE
          BofA BB high yield total return index (most fallen angels land at BB): the same 2% test.
  lei     "analyze USA leading index it shouls be going up. never flat sideways or dumping" - the Conference Board's index is
          not free, so the OECD composite leading indicator for the US (amplitude adjusted, as the OECD publishes it now, so
          older months are revised figures): passes when up 0.10 or more in 3 months and up on the latest month.
  cycle   "analyze the business cycle and growth" - real GDP up on the latest quarter and on a year, and the real-time Sahm
          recession rule under 0.50; on the live read also the global business cycle engine not in contraction.
  fails   "analyze us treasury Fails to deliver and fails to receives" - primary dealers' Treasury fails (to deliver plus to
          receive, New York Fed weekly, from 2013 in this form): fails when the last 4 weeks average 1.5 times or more the
          median of the 52 weeks before them.
Every rule is True, False or None (no data on that day, e.g. the Fed's weekly series before 2003). The gate is open when no rule
is False and at least 8 rules can be read.
"""
from __future__ import annotations

import bisect
import math
from datetime import date, datetime, timedelta, timezone

import bc_tech as T

ORDER = ["spx", "dxy", "credit", "junk", "angel", "rates", "fed", "repo", "fails", "infl", "ciss", "world", "lei", "cycle", "mfg", "jobs", "crisis"]
NUM = {"spx": 1, "dxy": 2, "credit": 3, "rates": 4, "fed": 5, "repo": 6, "infl": 7, "ciss": 8, "world": 8.5, "mfg": 14, "jobs": 14.5, "crisis": 17, "junk": 3.1, "angel": 3.2, "fails": 6.1, "lei": 8.6, "cycle": 8.7}
LABELS = {"spx": "S&P 500 in an uptrend (3-month trend, monthly when sideways)", "dxy": "Dollar index (DXY) falling or sideways",
          "credit": "Credit spreads narrowing, never spiking (ICE BofA high yield)", "rates": "US 10-year yield in a clear downtrend, auctions calm",
          "fed": "Fed balance sheet, liquidity and securities held outright expanding", "repo": "SOFR and the overnight repo market calm",
          "infl": "Inflation contained (CPI 3% or less)", "ciss": "Systemic stress (CISS) calm: US, Japan, Europe",
          "world": "Emerging, frontier and four developed markets expanding", "mfg": "Manufacturing and industrial production expanding",
          "jobs": "Unemployment not rising: US, California, Las Vegas, Black men",
          "crisis": "No sign of a black swan or financial crisis", "junk": "Junk bonds rising or sideways, never dumping (ICE BofA high yield)",
          "angel": "Fallen angel bonds rising or sideways, never dumping", "lei": "US leading index rising (OECD leading indicator)",
          "cycle": "Business cycle and growth: economy growing, no recession signal", "fails": "Treasury fails to deliver and receive not rising"}
MIN_READ = 11
LAG = {"daily": 1, "weekly_fed": 1, "nfci": 5, "monthly": 45}


def d2i(s):
    return date.fromisoformat(str(s)[:10]).toordinal()


def i2d(i):
    return date.fromordinal(i).isoformat()


class Series:
    """dated values, readable as of a day: a value dated d is known from d + lag days."""

    def __init__(self, pts, lag=1, max_age=None):
        pts = sorted((d2i(p[0]), float(p[1])) for p in pts or [] if p and p[1] is not None and T.fin(float(p[1])))
        self.d = [p[0] for p in pts]
        self.v = [p[1] for p in pts]
        self.lag = lag
        self.max_age = max_age      # days after which the last value is no longer a reading (a market whose feed died)

    def __bool__(self):
        return bool(self.d)

    def idx(self, day):
        """index of the last value known on day (ordinal), or -1."""
        i = bisect.bisect_right(self.d, day - self.lag) - 1
        return -1 if i >= 0 and self.max_age and day - self.d[i] > self.max_age else i

    def at(self, day):
        i = self.idx(day)
        return self.v[i] if i >= 0 else None

    def at_date(self, day, back_days):
        """the value known on day, dated on or before (its own date - back_days)."""
        i = self.idx(day)
        if i < 0:
            return None
        j = bisect.bisect_right(self.d, self.d[i] - back_days) - 1
        return self.v[j] if j >= 0 else None

    def window(self, day, days):
        i = self.idx(day)
        if i < 0:
            return []
        j = bisect.bisect_left(self.d, self.d[i] - days)
        return self.v[j:i + 1]

    def first(self):
        return i2d(self.d[0]) if self.d else None

    def last_date(self):
        return i2d(self.d[-1]) if self.d else None


class Bars:
    """daily OHLC bars with the 3-month and monthly bars as they stood on any day (the current period partial)."""

    def __init__(self, bars):
        self.b = sorted([x for x in bars or [] if x and T.fin(x.get("close")) and x["close"] > 0], key=lambda x: x["time"])
        self.days = [x["time"] // 86400 + 719163 for x in self.b]  # ordinal day
        self.q = T.resample(self.b, "Q")
        self.m = T.resample(self.b, "M")

    def __bool__(self):
        return len(self.b) > 60

    def upto(self, day):
        return bisect.bisect_right(self.days, day - 1) - 1  # bars known on day: closed the day before

    def frame(self, agg, i):
        """the resampled bars ending at daily index i (the bar holding day i is cut there)."""
        t = self.b[i]["time"]
        k = bisect.bisect_right([x["time"] for x in agg], t) - 1
        out = agg[:k]
        start = agg[k]["time"]
        j0 = bisect.bisect_left([x["time"] for x in self.b], start)
        part = self.b[j0:i + 1]
        if part:
            out = out + [{"time": part[0]["time"], "open": part[0]["open"], "high": max(x["high"] for x in part), "low": min(x["low"] for x in part),
                          "close": part[-1]["close"], "volume": 0, "end": part[-1]["time"]}]
        return out

    def big_trend(self, day):
        i = self.upto(day)
        if i < 260:
            return None
        q = T.trend_of(self.frame(self.q, i), 12, 1)
        m = T.trend_of(self.frame(self.m, i), 12, 1)
        if q and q["dir"] != "Sideways":
            return {"dir": q["dir"], "tf": "3M", "q": q["dir"], "m": m["dir"] if m else None, "chg_q": q["chg"], "chg_m": m["chg"] if m else None}
        if m:
            return {"dir": m["dir"], "tf": "1M", "q": q["dir"] if q else None, "m": m["dir"], "chg_q": q["chg"] if q else None, "chg_m": m["chg"]}
        return None

    def close_at(self, day):
        i = self.upto(day)
        return self.b[i]["close"] if i >= 0 else None


def chg(s, day, back):
    a, b = s.at(day), s.at_date(day, back)
    return a - b if a is not None and b is not None else None


def pct(s, day, back):
    a, b = s.at(day), s.at_date(day, back)
    return a / b - 1 if a is not None and b is not None and b else None


def r(ok, why, val=None):
    return {"ok": ok, "why": why, "val": val or {}}


def f2(v, d=2):
    return "n/a" if v is None or not T.fin(v) else ("%+." + str(d) + "f") % v


class Macro:
    """every input as a readable series; rule(id, day) answers one rule on one day."""

    def __init__(self, inp):
        lagm = LAG["monthly"]
        self.spx = Bars(inp.get("spx_bars"))
        self.dxy = Bars(inp.get("dxy_bars"))
        F = inp.get("fred") or {}
        mk = lambda sid, lag=1: Series(F.get(sid), lag)  # noqa: E731
        self.ytw, self.oas = mk("BAMLH0A0HYM2SYTW"), mk("BAMLH0A0HYM2")
        self.y10 = mk("DGS10")
        self.walcl, self.wsho, self.tga, self.rrp = mk("WALCL"), mk("WSHOSHO"), mk("WTREGEN"), mk("RRPONTSYD")
        for s in (self.tga, self.rrp):               # FRED gives the reverse repo in $ billions and the balance sheet in $ millions
            if s.v and max(s.v) < 20000:
                s.v = [1000.0 * v for v in s.v]
        self.sofr, self.dff, self.tar, self.taru = mk("SOFR"), mk("DFF"), mk("DFEDTAR"), mk("DFEDTARU")
        self.cpi, self.core = mk("CPIAUCSL", lagm), mk("CPILFESL", lagm)
        self.ip, self.ipman = mk("INDPRO", lagm), mk("IPMAN", lagm)
        self.nfci, self.stl, self.vix = mk("NFCI", LAG["nfci"]), mk("STLFSI4", 7), mk("VIXCLS")
        self.jpy = mk("DEXJPUS")
        self.hytr, self.bbtr = mk("BAMLHYH0A0HYM2TRIV"), mk("BAMLHYH0A1BBTRIV")
        self.gdp, self.sahm = mk("GDPC1", 120), mk("SAHMREALTIME", 35)
        self.cli = Series(inp.get("cli_us"), 45)
        B_ = inp.get("bond_funds") or {}
        self.hyg, self.jnk, self.angl, self.faln = (Bars(B_.get(k)) for k in ("HYG", "JNK", "ANGL", "FALN"))
        self.fails = Series(inp.get("fails"), 9)     # [(week, $bn deliver + receive)], published about a week after the week
        self.jobs = [("US", mk("UNRATE", 35)), ("California", mk("CAUR", 50)), ("Las Vegas", mk("LASV832URN", 60)), ("Black men", mk("LNS14000031", 35))]
        C = inp.get("ciss") or {}
        self.ciss = {k: Series(v, 1) for k, v in C.items()}
        self.ciss_cut = {}
        for k, s in self.ciss.items():
            early = sorted(v for d, v in zip(s.d, s.v) if d <= date(2010, 12, 31).toordinal())
            self.ciss_cut[k] = early[int(0.75 * (len(early) - 1))] if len(early) > 200 else None
        self.auctions = inp.get("auctions") or {}   # {"10y": [(date, btc, dealer_share)], "30y": [...]}
        W = inp.get("world") or {}                   # {"groups": {"emerging": {sym: [(date, close)]}, "frontier": {...}}, "dev": {"ES": [...], ...}}
        self.groups = {g: {s: Series(p, 1, 21) for s, p in (m or {}).items()} for g, m in (W.get("groups") or {}).items()}
        self.dev = {c: Series(p, 1, 21) for c, p in (W.get("dev") or {}).items()}
        self.nikkei = Series(inp.get("nikkei"), 1)
        self.live = inp.get("live") or {}            # today's engine reads (crisis score, canary war room, auction desk, repo barometer)

    # ---------------------------------------------------------------- the rules
    def spx_rule(self, day):
        t = self.spx.big_trend(day)
        if not t:
            return r(None, "no S&P 500 history")
        return r(t["dir"] == "Ascending", "%s on %s bars (3-month %s, monthly %s)" % (t["dir"].lower(), "3-month" if t["tf"] == "3M" else "monthly",
                 (t["q"] or "n/a").lower(), (t["m"] or "n/a").lower()), t)

    def dxy_rule(self, day):
        t = self.dxy.big_trend(day)
        if not t:
            return r(None, "no dollar index history")
        return r(t["dir"] != "Ascending", "%s on %s bars (3-month %s, monthly %s)" % (t["dir"].lower(), "3-month" if t["tf"] == "3M" else "monthly",
                 (t["q"] or "n/a").lower(), (t["m"] or "n/a").lower()), dict(t, level=self.dxy.close_at(day)))

    def credit_rule(self, day):
        y3, o3, o1 = chg(self.ytw, day, 91), chg(self.oas, day, 91), chg(self.oas, day, 30)
        if y3 is None and o3 is None:
            return r(None, "no ICE BofA high yield data")
        parts = []
        ok = True
        if y3 is not None:
            ok = ok and y3 < 0
            parts.append("yield to worst %.2f%% (%s pts in 3 months)" % (self.ytw.at(day), f2(y3)))
        if o3 is not None:
            ok = ok and o3 <= 0 and (o1 is None or o1 < 0.5)
            parts.append("spread %.2f%% (%s in 3 months, %s in a month)" % (self.oas.at(day), f2(o3), f2(o1)))
        return r(ok, "; ".join(parts), {"ytw": self.ytw.at(day), "ytw_3m": y3, "oas": self.oas.at(day), "oas_3m": o3, "oas_1m": o1})

    def auction_calm(self, day):
        out, ok, seen = [], True, 0
        for term in ("10y", "30y"):
            rows = [x for x in self.auctions.get(term) or [] if d2i(x[0]) < day]
            if len(rows) < 13:
                continue
            seen += 1
            last, prev = rows[-1], rows[-13:-1]
            bt = [x[1] for x in prev if T.fin(x[1])]
            ds = [x[2] for x in prev if T.fin(x[2])]
            mu_b = sum(bt) / len(bt) if bt else None
            sd_b = math.sqrt(sum((v - mu_b) ** 2 for v in bt) / max(1, len(bt) - 1)) if bt else None
            mu_d = sum(ds) / len(ds) if ds else None
            sd_d = math.sqrt(sum((v - mu_d) ** 2 for v in ds) / max(1, len(ds) - 1)) if ds else None
            calm_b = not (T.fin(last[1]) and mu_b is not None) or last[1] >= mu_b - sd_b
            calm_d = not (T.fin(last[2]) and mu_d is not None) or last[2] <= mu_d + sd_d
            ok = ok and calm_b and calm_d
            out.append({"term": term, "date": last[0], "btc": last[1], "btc_usual": mu_b, "dealers": last[2], "dealers_usual": mu_d, "calm": calm_b and calm_d})
        return (ok if seen else None), out

    def rates_rule(self, day):
        y, c3, c1 = self.y10.at(day), chg(self.y10, day, 91), chg(self.y10, day, 30)
        if y is None or c3 is None:
            return r(None, "no 10-year yield")
        avg = self.y10.window(day, 182)
        a6 = sum(avg) / len(avg) if avg else None
        down = c3 <= -0.15 and a6 is not None and y < a6 and (c1 is None or c1 < 0.25)
        calm, au = self.auction_calm(day)
        ok = down and calm is not False
        why = "10-year %.2f%% (%s pts in 3 months, %s in a month, 6-month average %.2f%%)" % (y, f2(c3), f2(c1), a6 or 0)
        if au:
            why += "; auctions " + ", ".join("%s %s (bid-to-cover %.2f vs %.2f usual)" % (a["term"], "calm" if a["calm"] else "weak", a["btc"] or 0, a["btc_usual"] or 0) for a in au)
        return r(ok, why, {"y10": y, "chg_3m": c3, "chg_1m": c1, "avg_6m": a6, "auctions": au, "auctions_calm": calm})

    def fed_rule(self, day):
        a, s = self.walcl.at(day), self.wsho.at(day)
        if a is None or s is None:
            return r(None, "Fed weekly balance sheet published from December 2002")
        a3, s3 = chg(self.walcl, day, 91), chg(self.wsho, day, 91)
        t, rp = self.tga.at(day), self.rrp.at(day)
        net = a - (t or 0) - (rp or 0)
        t0, rp0, a0 = self.tga.at_date(day, 91), self.rrp.at_date(day, 91), self.walcl.at_date(day, 91)
        net3 = net - (a0 - (t0 or 0) - (rp0 or 0)) if a0 is not None else None
        ok = all(v is not None and v > 0 for v in (a3, s3, net3))
        return r(ok, "total assets %s, net liquidity %s, securities held outright %s in 13 weeks" % (bn(a3), bn(net3), bn(s3)),
                 {"assets": a, "assets_13w": a3, "net_liq": net, "net_liq_13w": net3, "held": s, "held_13w": s3})

    def repo_rule(self, day):
        top = self.taru.at(day) if self.taru.at(day) is not None and day >= date(2008, 12, 16).toordinal() else self.tar.at(day)
        rate_s = self.sofr if self.sofr and day >= date(2018, 4, 10).toordinal() else self.dff
        name = "SOFR" if rate_s is self.sofr else "fed funds"
        x = rate_s.at(day)
        if x is None or top is None:
            return r(None, "no overnight rate or Fed range")
        win = rate_s.window(day, 30)
        mx = max(win) if win else x
        ok = x - top <= 0.05 and mx - top <= 0.15
        return r(ok, "%s %.2f%% vs top of the Fed's range %.2f%% (highest in a month %.2f%%)" % (name, x, top, mx), {"rate": x, "name": name, "top": top, "max_1m": mx})

    def infl_rule(self, day):
        y = pct(self.cpi, day, 360)
        if y is None:
            return r(None, "no CPI")
        c = pct(self.core, day, 360)
        i = self.cpi.idx(day)
        return r(y <= 0.03, "CPI %.1f%% over a year, core %.1f%% (month of %s)" % (100 * y, 100 * (c or 0), i2d(self.cpi.d[i])[:7]), {"cpi_yoy": y, "core_yoy": c})

    def ciss_rule(self, day):
        parts, ok, n = [], True, 0
        names = {"US": "US", "U2": "euro area", "SOV": "euro area sovereign"}
        for k in ("US", "U2", "SOV"):
            s = self.ciss.get(k)
            if not s:
                continue
            v, c3 = s.at(day), chg(s, day, 91)
            cut = self.ciss_cut.get(k)
            if v is None:
                continue
            n += 1
            calm = (cut is None or v <= cut) and (c3 is None or c3 < 0.10)
            ok = ok and calm
            parts.append("%s %.2f%s (%s in 3 months)" % (names[k], v, (" vs %.2f line" % cut) if cut else "", f2(c3)))
        nk = self.nikkei
        if nk:
            w = nk.window(day, 91)
            v = nk.at(day)
            if v and w:
                dd = v / max(w) - 1
                yj = pct(self.jpy, day, 30) if self.jpy else None
                calm = dd > -0.15 and (yj is None or abs(yj) < 0.05)
                ok = ok and calm
                n += 1
                parts.append("Japan: Nikkei %+.0f%% from its 3-month high, yen %s in a month" % (100 * dd, "n/a" if yj is None else "%+.1f%%" % (100 * yj)))
        if not n:
            return r(None, "no CISS")
        return r(ok, "; ".join(parts))

    def group_read(self, g, day):
        m = self.groups.get(g) or {}
        rets, above, n = [], 0, 0
        for s in m.values():
            v, b = s.at(day), s.at_date(day, 91)
            w = s.window(day, 280)
            if v is None or b is None or len(w) < 30:
                continue
            n += 1
            rets.append(v / b - 1)
            if v > sum(w) / len(w):
                above += 1
        if n < 2:
            return None
        return {"ret_13w": sum(rets) / n, "above": above / n, "n": n, "ok": sum(rets) / n > 0 and above * 2 >= n}

    def world_rule(self, day):
        parts, ok, read = [], True, 0
        for g, name in (("emerging", "emerging"), ("frontier", "frontier")):
            x = self.group_read(g, day)
            if not x:
                continue
            read += 1
            ok = ok and x["ok"]
            parts.append("%s %+.1f%% in 13 weeks, %d%% over 40-week avg" % (name, 100 * x["ret_13w"], round(100 * x["above"])))
        for c, name in (("ES", "Spain"), ("FR", "France"), ("NL", "Netherlands"), ("FI", "Finland")):
            s = self.dev.get(c)
            if not s:
                continue
            v, b, w = s.at(day), s.at_date(day, 91), s.window(day, 280)
            if v is None or b is None or len(w) < 30:
                continue
            read += 1
            up = v / b - 1 > 0 and v > sum(w) / len(w)
            ok = ok and up
            parts.append("%s %+.1f%%%s" % (name, 100 * (v / b - 1), "" if v > sum(w) / len(w) else " (under 40-week avg)"))
        if not read:
            return r(None, "no world index data")
        return r(ok, "; ".join(parts))

    def mfg_rule(self, day):
        a, b = pct(self.ip, day, 180), pct(self.ipman, day, 180)
        if a is None:
            return r(None, "no industrial production")
        ok = a > 0 and (b is None or b > 0)
        i = self.ip.idx(day)
        return r(ok, "industrial production %+.1f%%, manufacturing %s in 6 months (month of %s)" % (100 * a, "n/a" if b is None else "%+.1f%%" % (100 * b), i2d(self.ip.d[i])[:7]),
                 {"ip_6m": a, "mfg_6m": b})

    def jobs_rule(self, day):
        parts, ok, n, val = [], True, 0, {}
        for name, s in self.jobs:
            i = s.idx(day)
            if i < 14:
                continue
            now = sum(s.v[i - 2:i + 1]) / 3.0
            j = bisect.bisect_right(s.d, s.d[i] - 360) - 1
            if j < 2:
                continue
            ago = sum(s.v[j - 2:j + 1]) / 3.0
            if not ago:
                continue
            y = now / ago - 1
            n += 1
            ok = ok and y < 0.10
            val[name] = {"rate": s.v[i], "avg3": now, "yoy": y, "month": i2d(s.d[i])[:7]}
            parts.append("%s %.1f%% (%+.0f%% on a year)" % (name, s.v[i], 100 * y))
        if not n:
            return r(None, "no unemployment data")
        return r(ok, "; ".join(parts), val)

    def crisis_rule(self, day, live=False):
        nf, vx, st = self.nfci.at(day), self.vix.at(day), self.stl.at(day)
        if nf is None and vx is None:
            return r(None, "no stress data")
        ok = (nf is None or nf <= 0) and (vx is None or vx < 30) and (st is None or st < 1)
        parts = ["Chicago Fed conditions %s" % f2(nf), "VIX %s" % ("n/a" if vx is None else "%.1f" % vx), "St. Louis stress %s" % f2(st)]
        val = {"nfci": nf, "vix": vx, "stlfsi": st}
        if live:
            cs = self.live.get("crisis_score") or {}
            if T.fin(cs.get("score")):
                hit = cs["score"] >= (cs.get("alarm_at") or 85)
                ok = ok and not hit
                parts.append("crisis score %.0f (alarm %s)" % (cs["score"], cs.get("alarm_at") or 85))
                val["crisis_score"] = cs
            cw = self.live.get("canary") or {}
            if cw.get("band"):
                alarm = any(w in str(cw["band"]).upper() for w in ("HIGH", "CRISIS", "SEVERE", "CRITICAL", "ALARM"))    # its own top two bands
                ok = ok and not alarm
                parts.append("canary war room %s" % str(cw["band"]).lower())
                val["canary"] = cw
        return r(ok, "; ".join(parts), val)


    # ---------------------------------------------------------------- bonds that are not Treasuries, leading index, cycle, fails
    @staticmethod
    def dump_read(name, s, day):
        """a price or total return line: dumping = down 2% or more over 4 weeks or over 13 weeks."""
        a, m1, m3 = s.at(day), s.at_date(day, 28), s.at_date(day, 91)
        if a is None or m1 is None or m3 is None:
            return None
        c1, c3 = a / m1 - 1, a / m3 - 1
        return {"ok": c1 > -0.02 and c3 > -0.02, "c1": c1, "c3": c3,
                "txt": "%s %+.1f%% in 4 weeks, %+.1f%% in 13 weeks" % (name, 100 * c1, 100 * c3)}

    @staticmethod
    def bars_line(b):
        return Series([(i2d(d), x["close"]) for d, x in zip(b.days, b.b)], 1) if b else Series([])

    def junk_rule(self, day):
        x = self.dump_read("ICE BofA high yield total return", self.hytr, day)
        if not x:
            x = self.dump_read("HYG", self.bars_line(self.hyg), day) or self.dump_read("JNK", self.bars_line(self.jnk), day)
        if not x:
            return r(None, "no high yield bond history")
        extra = []
        for nm, b in (("HYG", self.hyg), ("JNK", self.jnk)):
            y = self.dump_read(nm, self.bars_line(b), day) if b else None
            if y and nm not in x["txt"][:4]:
                extra.append("%s %+.1f%% in 13 weeks" % (nm, 100 * y["c3"]))
        return r(x["ok"], x["txt"] + ("; " + ", ".join(extra) if extra else ""), {"c1": x["c1"], "c3": x["c3"]})

    def angel_rule(self, day):
        x = self.dump_read("ANGL", self.bars_line(self.angl), day)
        if not x:
            x = self.dump_read("BB high yield total return (before ANGL)", self.bbtr, day)
        if not x:
            return r(None, "no fallen angel history")
        y = self.dump_read("FALN", self.bars_line(self.faln), day) if self.faln else None
        return r(x["ok"], x["txt"] + ("; FALN %+.1f%% in 13 weeks" % (100 * y["c3"]) if y else ""), {"c1": x["c1"], "c3": x["c3"]})

    def lei_rule(self, day):
        i = self.cli.idx(day)
        if i < 3:
            return r(None, "no OECD leading indicator for the US")
        v, m1, m3 = self.cli.v[i], self.cli.v[i - 1], self.cli.v[i - 3]
        ok = v - m3 >= 0.10 and v - m1 > 0
        return r(ok, "OECD leading indicator %.2f (%s on the month, %s in 3 months; month of %s)" % (v, f2(v - m1), f2(v - m3), i2d(self.cli.d[i])[:7]),
                 {"cli": v, "d1": v - m1, "d3": v - m3})

    def cycle_rule(self, day, live=False):
        i, sh = self.gdp.idx(day), self.sahm.at(day)
        if i < 4 and sh is None:
            return r(None, "no GDP or Sahm rule data")
        ok, parts, val = True, [], {}
        if i >= 4:
            q, y = self.gdp.v[i] / self.gdp.v[i - 1] - 1, self.gdp.v[i] / self.gdp.v[i - 4] - 1
            ok = ok and q > 0 and y > 0
            parts.append("real GDP %+.1f%% annualized on the quarter, %+.1f%% on a year (quarter of %s)" % (100 * ((1 + q) ** 4 - 1), 100 * y, i2d(self.gdp.d[i])[:7]))
            val.update(gdp_q=q, gdp_y=y)
        if sh is not None:
            ok = ok and sh < 0.5
            parts.append("Sahm rule %.2f (recession signal at 0.50)" % sh)
            val["sahm"] = sh
        g = (self.live or {}).get("cycle") if live else None
        if g and g.get("phase"):
            bad = any(w in str(g["phase"]).upper() for w in ("CONTRACT", "RECESS"))
            ok = ok and not bad
            parts.append("global business cycle engine: %s" % str(g["phase"]).replace("_", " ").lower())
            val["global"] = g
        return r(ok, "; ".join(parts), val)

    def fails_rule(self, day):
        i = self.fails.idx(day)
        if i < 56:
            return r(None, "no primary dealer fails history (New York Fed, from 2013)")
        last4 = self.fails.v[i - 3:i + 1]
        prior = sorted(self.fails.v[i - 55:i - 3])
        avg, med = sum(last4) / 4, prior[len(prior) // 2]
        ok = med <= 0 or avg < 1.5 * med
        return r(ok, "Treasury fails $%.0fbn a week over the last 4 weeks vs $%.0fbn usual in the year before (%.1fx; week of %s)" % (avg, med, avg / med if med else 0, i2d(self.fails.d[i])),
                 {"avg4": avg, "median52": med})

    def rule(self, rid, day, live=False):
        if rid == "crisis":
            return self.crisis_rule(day, live)
        if rid == "cycle":
            return self.cycle_rule(day, live)
        return getattr(self, rid + "_rule")(day)

    def all(self, day, live=False):
        out = {}
        for rid in ORDER:
            try:
                out[rid] = self.rule(rid, day, live)
            except Exception as e:  # noqa: BLE001
                out[rid] = r(None, "could not be read (%s)" % type(e).__name__)
        return out


def gate(rules):
    vals = [x["ok"] for x in rules.values()]
    read = [v for v in vals if v is not None]
    return {"open": bool(read) and len(read) >= MIN_READ and all(read), "pass": sum(1 for v in read if v), "fail": sum(1 for v in read if v is False),
            "read": len(read), "of": len(vals), "failed": [k for k, x in rules.items() if x["ok"] is False]}


def bn(v):
    if v is None or not T.fin(v):
        return "n/a"
    return ("%+.0fbn" % (v / 1000.0)) if abs(v) >= 1000 else ("%+.0fm" % v)  # FRED H.4.1 series are in millions


def fridays(start="1996-01-05", end=None):
    d = date.fromisoformat(start)
    e = date.fromisoformat(end) if end else datetime.now(timezone.utc).date()
    out = []
    while d <= e:
        out.append(d)
        d += timedelta(days=7)
    return out
