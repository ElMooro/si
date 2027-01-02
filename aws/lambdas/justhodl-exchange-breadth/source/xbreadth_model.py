"""Pure parts of justhodl-exchange-breadth: per-exchange advance/decline, volume and new-high/new-low counts, and
the percent of stocks above their own N-day averages for the whole US market and the Nasdaq Composite, from the
whole-market day files (Polygon grouped daily).  No I/O here: the engine feeds days in order.

Who is on which exchange comes from today's Nasdaq Trader symbol directory (nasdaqtraded.txt), so a stock that has
since delisted is not counted on earlier dates; everything here is JustHodl's own count, labelled as such.
"""
from __future__ import annotations

from collections import deque
import re

VERSION = "1.1.0"
WINDOWS = {"FD": 5, "TW": 20, "FI": 50, "OH": 100, "OF": 150, "TH": 200}
YEAR = 252                      # sessions in the 52-week window, today included
GAP = 5                         # a stock missing more sessions than this starts its history again
EXCH = {"N": "NY", "Q": "NQ", "A": "AM"}      # directory listing code -> TradingView USI suffix
US_CODES = {"N", "Q", "A", "P", "Z", "V"}
NOT_COMPOSITE = re.compile(r"\b(warrants?|rights?|units?|preferred|notes?|debentures?|due \d{4}|trust preferred|"
                           r"subordinated|depositary shares,? each representing)\b", re.I)

# TradingView id -> (group, measure).  Groups: NY / NQ / AM (listing exchange), US (every listed issue),
# MM (every US stock with close >= $1 and volume >= 50,000 that day, the rule of JustHodl's market internals),
# NC (Nasdaq Composite: Nasdaq-listed common stock and ADRs).
IDS = {}
for _g in ("NY", "NQ", "AM", "US"):
    for _m in ("ADVN", "DECL", "UNCH", "ADVDEC", "YRHI", "YRLO", "TVOL", "UPVOL", "DNVOL"):
        IDS["USI:%s.%s" % (_m, _g)] = (_g, _m)
# v1.1.0 (Khalid 2026-12-20 "fill every single one", named by TradingView's own symbol search): exchange-traded funds as a
# group ("ET", the directory's ETF flag), stocks closing at the day's high / low, new 5-day / 1-month / 3-month / 6-month
# closing highs and new year-to-date closing highs / lows.
NEW_MEASURES = ("ATHI", "ATLO", "PCTHI", "PCTLO", "HIWK", "HIMO", "HIQT", "HIHY", "YTDHI", "YTDLO")
HIGH_WINDOWS = {"HIWK": 5, "HIMO": 21, "HIQT": 63, "HIHY": 126}
for _g in ("NY", "NQ", "AM", "US"):
    for _m in NEW_MEASURES:
        IDS["USI:%s.%s" % (_m, _g)] = (_g, _m)
for _m in ("ADVN", "DECL", "UNCH", "ADVDEC", "YRHI", "YRLO", "TVOL", "UPVOL", "DNVOL") + NEW_MEASURES:
    IDS["USI:%s.ET" % _m] = ("ET", _m)
IDS.update({"USI:TVOL": ("NY", "TVOL"), "USI:UVOL": ("NY", "UPVOL"), "USI:DVOL": ("NY", "DNVOL"),
            "USI:VOLD": ("NY", "VOLD"), "USI:VOLDQ": ("NQ", "VOLD")})
for _suf in WINDOWS:
    IDS["INDEX:MM%s" % _suf] = ("MM", _suf)
    IDS["INDEX:NC%s" % _suf] = ("NC", _suf)

GROUP_NAME = {"ET": "exchange-traded funds listed in the US (the symbol directory's ETF flag)", "NY": "NYSE-listed issues", "NQ": "Nasdaq-listed issues", "AM": "NYSE American-listed issues",
              "US": "US-listed issues (NYSE, Nasdaq, NYSE American, NYSE Arca, Cboe BZX, IEX)",
              "MM": "US stocks with a close of $1 or more and 50,000+ shares traded that day",
              "NC": "Nasdaq Composite stocks (Nasdaq-listed common stock and ADRs, today's listings)"}
MEASURE_NAME = {"ADVN": ("advancing issues", "issues"), "DECL": ("declining issues", "issues"),
                "UNCH": ("unchanged issues", "issues"), "ADVDEC": ("advancing minus declining issues", "issues"),
                "YRHI": ("issues at a new 52-week high", "issues"), "YRLO": ("issues at a new 52-week low", "issues"),
                "TVOL": ("total volume", "shares"), "UPVOL": ("volume in advancing issues", "shares"),
                "DNVOL": ("volume in declining issues", "shares"), "VOLD": ("up volume minus down volume", "shares"),
                "ATHI": ("issues closing at the day's high", "issues"), "ATLO": ("issues closing at the day's low", "issues"),
                "PCTHI": ("percent of issues closing at the day's high", "percent"), "PCTLO": ("percent of issues closing at the day's low", "percent"),
                "HIWK": ("issues at a new 5-day closing high", "issues"), "HIMO": ("issues at a new 1-month closing high", "issues"),
                "HIQT": ("issues at a new 3-month closing high", "issues"), "HIHY": ("issues at a new 6-month closing high", "issues"),
                "YTDHI": ("issues at a new year-to-date closing high", "issues"), "YTDLO": ("issues at a new year-to-date closing low", "issues")}


def name_of(tv_id):
    g, m = IDS[tv_id]
    if m in WINDOWS:
        return "Percent of %s above their %d-day average (JustHodl count)" % (GROUP_NAME[g], WINDOWS[m])
    return "%s: %s (JustHodl count)" % (GROUP_NAME[g][0].upper() + GROUP_NAME[g][1:], MEASURE_NAME[m][0])


def unit_of(tv_id):
    m = IDS[tv_id][1]
    return "percent" if m in WINDOWS else MEASURE_NAME[m][1]


def parse_etfs(text):
    """US-listed exchange-traded funds in nasdaqtraded.txt (ETF column Y), test issues left out."""
    lines = [ln for ln in (text or "").splitlines() if ln.count("|") >= 7]
    if not lines:
        return frozenset()
    head = lines[0].split("|")
    out = set()
    for ln in lines[1:]:
        r = dict(zip(head, ln.split("|")))
        if r.get("Symbol") and r.get("ETF") == "Y" and r.get("Test Issue") != "Y" and r.get("Listing Exchange") in US_CODES:
            out.add(r["Symbol"])
    return frozenset(out)


def directory_symbol(t):
    """Polygon spells a preferred BACpL and a warrant GWH.WS; the Nasdaq Trader directory BAC$L and GWH.W."""
    t = str(t or "")
    m = re.fullmatch(r"([A-Z]+)p([A-Z]?)", t)
    if m:
        return m.group(1) + "$" + m.group(2)
    if t.endswith(".WS"):
        return t[:-3] + ".W"
    return t


def parse_directory(text):
    """{symbol: (listing code, in Nasdaq Composite)} from nasdaqtraded.txt (pipe separated, header first)."""
    lines = [ln for ln in (text or "").splitlines() if ln.count("|") >= 7]
    if not lines:
        return {}
    head = lines[0].split("|")
    out = {}
    for ln in lines[1:]:
        r = dict(zip(head, ln.split("|")))
        sym, code = r.get("Symbol") or "", r.get("Listing Exchange") or ""
        if not sym or r.get("Test Issue") == "Y" or code not in US_CODES:
            continue
        comp = code == "Q" and r.get("ETF") == "N" and not NOT_COMPOSITE.search(r.get("Security Name") or "") \
            and "$" not in sym and "." not in sym
        out[sym] = (code, comp)
    return out


def groups_of(directory, ticker, etfs=frozenset()):
    sym = directory_symbol(ticker)
    e = directory.get(sym)
    if not e:
        return ()
    code, comp = e
    g = ["US"]
    if code in EXCH:
        g.append(EXCH[code])
    if comp:
        g.append("NC")
    if sym in etfs:
        g.append("ET")
    return tuple(g)


class Tracker:
    """Feed sessions oldest first with day(date, {ticker: (high, low, close, volume)}); read .series afterwards:
    {group: {measure: {date: value}}}.  SMAs include the day's close; a stock counts toward an N-day test once it has
    N sessions, toward a 52-week high/low once it has 252 (today included).  A new high is a close above the highest
    close of the prior 251 sessions (TradingView counts intraday highs; JustHodl uses closes, as its market internals
    do), likewise lows.  Advance/decline compare with the stock's previous session."""

    def __init__(self, directory, etfs=frozenset()):
        self.dir = directory
        self.etfs = etfs
        self.ext = {}            # v1.1.0: ticker -> [{window: deque[(ord, c)] prior closes}, year, ytd prior max, ytd prior min, last year]
        self.state = {}          # ticker -> [last ordinal, deque closes(200), sums{w}, hi deque[(ord, c)], lo deque, n]
        self.ord = -1
        self.groups = {}
        self.series = {}
        self.splits = {}         # ticker -> {date: factor}: confirmed in the engine before a day is fed

    def _g(self, t):
        g = self.groups.get(t)
        if g is None:
            g = self.groups[t] = groups_of(self.dir, t, self.etfs)
        return g

    def rescale(self, t, factor):
        """A split confirmed on today's session: put the stock's history on the new share basis."""
        s = self.state.get(t)
        if not s:
            return
        s[1] = deque((c * factor for c in s[1]), maxlen=200)
        s[2] = {w: v * factor for w, v in s[2].items()}
        s[3] = deque((o, c * factor) for o, c in s[3])
        s[4] = deque((o, c * factor) for o, c in s[4])
        s[6] *= factor
        x = self.ext.get(t)
        if x:
            x[0] = {w: deque((o, c * factor) for o, c in q) for w, q in x[0].items()}
            x[2] = None if x[2] is None else x[2] * factor
            x[3] = None if x[3] is None else x[3] * factor
            x[4] = None if x[4] is None else x[4] * factor

    def _ext(self, t, o, date, c, fresh):
        """Prior-session closing highs over 5 / 21 / 63 / 126 sessions and this year's prior high / low; returns
        ({measure: True/False}) for today's close, then adds today's close."""
        x = self.ext.get(t)
        yr = date[:4]
        if x is None or fresh:
            x = self.ext[t] = [{w: deque() for w in HIGH_WINDOWS.values()}, yr, None, None, None, 0]
        res = {}
        n = x[5]
        for m, w in HIGH_WINDOWS.items():
            q = x[0][w]
            while q and q[0][0] <= o - w - 1:
                q.popleft()
            if n >= w:
                res[m] = bool(q) and c > q[0][1]
        if x[1] != yr:
            x[1], x[2], x[3] = yr, None, None
        if x[2] is not None:
            res["YTDHI"] = c > x[2]
            res["YTDLO"] = c < x[3]
        for w, q in x[0].items():
            while q and q[-1][1] <= c:
                q.pop()
            q.append((o, c))
        x[2] = c if x[2] is None else max(x[2], c)
        x[3] = c if x[3] is None else min(x[3], c)
        x[4] = c
        x[5] = n + 1
        return res

    def last_close(self, t):
        s = self.state.get(t)
        return (s[0], s[6]) if s else (None, None)

    def day(self, date, rows):
        self.ord += 1
        o = self.ord
        acc = {}
        for t, (h, lo, c, v) in rows.items():
            if not c or c <= 0:
                continue
            v = v or 0.0
            g = self._g(t)
            mm = c >= 1 and v >= 50000
            if not g and not mm:
                s = self.state.get(t)
                self._advance(t, s, o, c)
                continue
            s = self.state.get(t)
            prev = s[6] if s and s[0] == o - 1 else None
            fresh = s is None or o - s[0] > GAP + 1
            s = self._advance(t, s, o, c)
            ex = self._ext(t, o, date, c, fresh)
            athi = h > 0 and c >= h * (1 - 1e-6)
            atlo = lo > 0 and c <= lo * (1 + 1e-6)
            n = s[5]
            ch = 0 if prev is None else (1 if c > prev else (-1 if c < prev else 2))
            full = n >= YEAR and bool(s[3]) and bool(s[4])
            hi = full and c > s[3][0][1]
            lo_ = full and c < s[4][0][1]
            for grp in g:
                a = acc.get(grp)
                if a is None:
                    a = acc[grp] = [0, 0, 0, 0.0, 0.0, 0.0, 0, 0, 0]
                a[5] += v
                if ch == 1:
                    a[0] += 1; a[3] += v
                elif ch == -1:
                    a[1] += 1; a[4] += v
                elif ch == 2:
                    a[2] += 1
                if full:
                    a[8] += 1
                    if hi:
                        a[6] += 1
                    if lo_:
                        a[7] += 1
                xa = acc.get(grp + "+")
                if xa is None:
                    xa = acc[grp + "+"] = {"N": 0, "ATHI": 0, "ATLO": 0, "HIWK": [0, 0], "HIMO": [0, 0], "HIQT": [0, 0], "HIHY": [0, 0],
                                           "YTDHI": [0, 0], "YTDLO": [0, 0]}
                xa["N"] += 1
                xa["ATHI"] += athi
                xa["ATLO"] += atlo
                for m, val in ex.items():
                    xa[m][1] += 1
                    xa[m][0] += val
            for grp in (("NC", "MM") if "NC" in g and mm else ("NC",) if "NC" in g else ("MM",) if mm else ()):
                b = acc.get(grp + "#")
                if b is None:
                    b = acc[grp + "#"] = {w: [0, 0] for w in WINDOWS.values()}
                for w, sm in s[2].items():
                    if n >= w:
                        b[w][1] += 1
                        if c * w > sm:
                            b[w][0] += 1
        out = self.series
        for grp, a in acc.items():
            if grp.endswith("+"):
                d = out.setdefault(grp[:-1], {})
                if a["N"]:
                    d.setdefault("ATHI", {})[date] = a["ATHI"]
                    d.setdefault("ATLO", {})[date] = a["ATLO"]
                    d.setdefault("PCTHI", {})[date] = round(100.0 * a["ATHI"] / a["N"], 2)
                    d.setdefault("PCTLO", {})[date] = round(100.0 * a["ATLO"] / a["N"], 2)
                for m in ("HIWK", "HIMO", "HIQT", "HIHY", "YTDHI", "YTDLO"):
                    k, e = a[m]
                    if e:
                        d.setdefault(m, {})[date] = k
                continue
            if grp.endswith("#"):
                d = out.setdefault(grp[:-1], {})
                for suf, w in WINDOWS.items():
                    k, e = a[w]
                    if e:
                        d.setdefault(suf, {})[date] = round(100.0 * k / e, 2)
                continue
            d = out.setdefault(grp, {})
            if a[0] + a[1] + a[2]:
                for m, val in (("ADVN", a[0]), ("DECL", a[1]), ("UNCH", a[2]), ("ADVDEC", a[0] - a[1]),
                               ("UPVOL", a[3]), ("DNVOL", a[4]), ("VOLD", a[3] - a[4])):
                    d.setdefault(m, {})[date] = val
            d.setdefault("TVOL", {})[date] = a[5]
            if a[8]:
                d.setdefault("YRHI", {})[date] = a[6]
                d.setdefault("YRLO", {})[date] = a[7]

    def _advance(self, t, s, o, c):
        """Add today's close to the stock's history (a fresh history after a gap) and return its state, with the
        52-week windows holding the PRIOR sessions only (s[3][0] / s[4][0] = prior max / min) until the next day."""
        if s is None or o - s[0] > GAP + 1:
            s = [o, deque(maxlen=200), {w: 0.0 for w in WINDOWS.values()}, deque(), deque(), 0, c]
            self.state[t] = s
        else:
            # move yesterday's close into the prior-session max/min windows
            pc, po = s[6], s[0]
            hq, lq = s[3], s[4]
            if s[5] > 0:
                while hq and hq[-1][1] <= pc:
                    hq.pop()
                hq.append((po, pc))
                while lq and lq[-1][1] >= pc:
                    lq.pop()
                lq.append((po, pc))
            while hq and hq[0][0] <= o - YEAR:
                hq.popleft()
            while lq and lq[0][0] <= o - YEAR:
                lq.popleft()
        closes, sums = s[1], s[2]
        for w in sums:
            if len(closes) >= w:
                sums[w] -= closes[-w]
            sums[w] += c
        closes.append(c)
        s[0], s[5], s[6] = o, s[5] + 1, c
        return s
