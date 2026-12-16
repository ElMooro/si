"""Pure parts of justhodl-exchange-breadth: per-exchange advance/decline, volume and new-high/new-low counts, and
the percent of stocks above their own N-day averages for the whole US market and the Nasdaq Composite, from the
whole-market day files (Polygon grouped daily).  No I/O here: the engine feeds days in order.

Who is on which exchange comes from today's Nasdaq Trader symbol directory (nasdaqtraded.txt), so a stock that has
since delisted is not counted on earlier dates; everything here is JustHodl's own count, labelled as such.
"""
from __future__ import annotations

from collections import deque
import re

VERSION = "1.0.0"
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
IDS.update({"USI:TVOL": ("NY", "TVOL"), "USI:UVOL": ("NY", "UPVOL"), "USI:DVOL": ("NY", "DNVOL"),
            "USI:VOLD": ("NY", "VOLD"), "USI:VOLDQ": ("NQ", "VOLD")})
for _suf in WINDOWS:
    IDS["INDEX:MM%s" % _suf] = ("MM", _suf)
    IDS["INDEX:NC%s" % _suf] = ("NC", _suf)

GROUP_NAME = {"NY": "NYSE-listed issues", "NQ": "Nasdaq-listed issues", "AM": "NYSE American-listed issues",
              "US": "US-listed issues (NYSE, Nasdaq, NYSE American, NYSE Arca, Cboe BZX, IEX)",
              "MM": "US stocks with a close of $1 or more and 50,000+ shares traded that day",
              "NC": "Nasdaq Composite stocks (Nasdaq-listed common stock and ADRs, today's listings)"}
MEASURE_NAME = {"ADVN": ("advancing issues", "issues"), "DECL": ("declining issues", "issues"),
                "UNCH": ("unchanged issues", "issues"), "ADVDEC": ("advancing minus declining issues", "issues"),
                "YRHI": ("issues at a new 52-week high", "issues"), "YRLO": ("issues at a new 52-week low", "issues"),
                "TVOL": ("total volume", "shares"), "UPVOL": ("volume in advancing issues", "shares"),
                "DNVOL": ("volume in declining issues", "shares"), "VOLD": ("up volume minus down volume", "shares")}


def name_of(tv_id):
    g, m = IDS[tv_id]
    if m in WINDOWS:
        return "Percent of %s above their %d-day average (JustHodl count)" % (GROUP_NAME[g], WINDOWS[m])
    return "%s: %s (JustHodl count)" % (GROUP_NAME[g][0].upper() + GROUP_NAME[g][1:], MEASURE_NAME[m][0])


def unit_of(tv_id):
    m = IDS[tv_id][1]
    return "percent" if m in WINDOWS else MEASURE_NAME[m][1]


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


def groups_of(directory, ticker):
    e = directory.get(directory_symbol(ticker))
    if not e:
        return ()
    code, comp = e
    g = ["US"]
    if code in EXCH:
        g.append(EXCH[code])
    if comp:
        g.append("NC")
    return tuple(g)


class Tracker:
    """Feed sessions oldest first with day(date, {ticker: (high, low, close, volume)}); read .series afterwards:
    {group: {measure: {date: value}}}.  SMAs include the day's close; a stock counts toward an N-day test once it has
    N sessions, toward a 52-week high/low once it has 252 (today included).  A new high is a close above the highest
    close of the prior 251 sessions (TradingView counts intraday highs; JustHodl uses closes, as its market internals
    do), likewise lows.  Advance/decline compare with the stock's previous session."""

    def __init__(self, directory):
        self.dir = directory
        self.state = {}          # ticker -> [last ordinal, deque closes(200), sums{w}, hi deque[(ord, c)], lo deque, n]
        self.ord = -1
        self.groups = {}
        self.series = {}
        self.splits = {}         # ticker -> {date: factor}: confirmed in the engine before a day is fed

    def _g(self, t):
        g = self.groups.get(t)
        if g is None:
            g = self.groups[t] = groups_of(self.dir, t)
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
            s = self._advance(t, s, o, c)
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
