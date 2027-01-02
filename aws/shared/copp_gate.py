"""copp_gate -- the one switch every engine asks before it suggests buying a stock or a fund.

Khalid, 2027-01-02: "Never ever should khalid engine or any engine suggest to buy any stock when sp500 index is in a decline in copp",
then the same for "that stock sector etf", for the stock itself, and "never suggest buying a stock or etf whdn Dxy rising in Coppock".

Copp = the Coppock button of his chart: weekly closes, the change over 14 months plus the change over 11 months, averaged over ten
months with the newest counting most. copp() below is jh-fred-units.js ("cop") line for line; the tests hold the two together.

THE RULE, for every line alike: Copp is rising once it stood higher than four weeks earlier on three Fridays in a row, falling once it
stood lower on three Fridays in a row; in between it stays what it was. Only finished weeks count.

A stock may be suggested only while   S&P 500 rising, its sector's fund rising, its own rising, the dollar index not rising.
A fund that holds stocks:             S&P 500 rising, its own rising, the dollar index not rising.
Any other fund (bonds, gold, ...):    its own rising, the dollar index not rising.
Treasury bill and other cash funds, coins, currencies, futures, single bonds: not covered, always allowed.
No reading, a stale reading, or a name with under two years of prices: closed, and `why` says so.

    import copp_gate
    g = copp_gate.load(s3)                  # data/copp-gate.json + data/copp-gate/names.json, once per process and quarter hour
    v = g.of("AAPL")                        # {"open": bool, "spx": "falling", "sector": ..., "own": ..., "dxy": ..., "by": [...], "why": "..."}
    if v["open"]: ...suggest it...   else: show it as WATCH with v["why"]
    g.label("AAPL", "STRONG BUY")           # -> "STRONG BUY" while open, "WATCH" while closed
    buys, watch = g.split(rows)             # rows with a ticker under t / ticker / symbol
Documents: copp_gate_docs.py holds the list of every document that suggests buying, and closes them as they are written."""
import datetime as _dt
import gzip
import json
import math
import os
import time

VERSION = "1.0.0"
BUCKET = os.environ.get("COPP_GATE_BUCKET") or "justhodl-dashboard-live"
KEY, NAMES = "data/copp-gate.json", "data/copp-gate/names.json"
BACK, FRIDAYS = 4, 3                       # the rule: against four weeks earlier, three Fridays in a row
SLACK_DAYS = 9                             # a week's reading holds until the Sunday after the next Friday, then it is stale
SECTOR_FUND = {"Technology": "XLK", "Financial Services": "XLF", "Healthcare": "XLV", "Energy": "XLE", "Industrials": "XLI",
               "Consumer Cyclical": "XLY", "Consumer Defensive": "XLP", "Utilities": "XLU", "Basic Materials": "XLB",
               "Real Estate": "XLRE", "Communication Services": "XLC"}
SECTOR_NAME = {"XLK": "Technology", "XLF": "Financials", "XLV": "Health care", "XLE": "Energy", "XLI": "Industrials", "XLY": "Consumer discretionary",
               "XLP": "Consumer staples", "XLU": "Utilities", "XLB": "Materials", "XLRE": "Real estate", "XLC": "Communication"}
WORD = {"r": "rising", "f": "falling", "y": "too new", None: "no reading"}
DAY0 = _dt.date(1970, 1, 1).toordinal()


# ------------------------------------------------------------------ the arithmetic (pure) ------------------------------------------
def day_number(iso):
    return _dt.date.fromisoformat(iso[:10]).toordinal() - DAY0


def iso(day):
    return _dt.date.fromordinal(int(day) + DAY0).isoformat()


def monday(day):
    return day - (day + 3) % 7             # 1970-01-01 was a Thursday


def weekly(rows, today=None):
    """[(iso day or day number, close)] in order -> [(Monday, last close of that week)], finished weeks only: a week is finished once its
    Friday is over. today = iso day, UTC."""
    out = {}
    for d, c in rows:
        if c is None or not c > 0:
            continue
        d = day_number(d) if isinstance(d, str) else int(d)
        out[monday(d)] = float(c)
    stop = day_number(today) if today else None
    return [(m, c) for m, c in sorted(out.items()) if stop is None or m + 4 < stop]


def _round(x):
    return math.floor(x + 0.5)             # JavaScript's Math.round


def _index(days):
    return {d: i for i, d in enumerate(days)}


def _back(days, at, k, months):
    """the newest week on or before this many months ago, at most ten days off, as the chart looks it up"""
    target = days[k] - _round(months * 30.44)
    m = monday(target)
    for d in (m, m - 7):
        if target - d <= 10 and d in at:
            i = at[d]
            return i if i < k else None
    return None


def copp(weeks):
    """[(Monday, close)] -> [(Monday, Copp)]"""
    days = [d for d, _ in weeks]
    at, sv = _index(days), []
    for i, (d, x) in enumerate(weeks):
        a, b = _back(days, at, i, 14), _back(days, at, i, 11)
        if a is not None and b is not None:
            sv.append((d, (x / weeks[a][1] - 1) * 100 + (x / weeks[b][1] - 1) * 100))
    days = [d for d, _ in sv]
    at, out = _index(days), []
    for i in range(len(sv)):
        k, tot = i, 10 * sv[i][1]
        for w in range(9, 0, -1):
            k = _back(days, at, i, 10 - w)
            if k is None:
                break
            tot += w * sv[k][1]
        if k is not None:
            out.append((sv[i][0], tot / 55))
    return out


def states(vals):
    """values in week order -> 'r' / 'f' / None for each"""
    out, now, run, last = [], None, 0, None
    for i, v in enumerate(vals):
        if i < BACK:
            out.append(None)
            continue
        q = "r" if v > vals[i - BACK] else "f"
        run, last = (run + 1 if q == last else 1), q
        if run >= FRIDAYS:
            now = q
        out.append(now)
    return out


def reading(rows, today=None):
    """One line's reading from its daily closes: {s, since, w, v, v4, prev, n}. since = the Friday the present direction was confirmed."""
    c = copp(weekly(rows, today))
    st = states([v for _, v in c])
    if not c or st[-1] is None:
        return {"s": None, "n": len(c)}
    k = len(st) - 1
    while k > 0 and st[k - 1] == st[-1]:
        k -= 1
    return {"s": st[-1], "since": iso(c[k][0] + 4), "whole": bool(k and st[k - 1]), "w": iso(c[-1][0] + 4), "v": round(c[-1][1], 2),
            "v4": round(c[-1 - BACK][1], 2), "prev": round(c[-2][1], 2), "n": len(c)}


def switches(rows, today=None):
    """every change of direction: [[Friday, 'r' | 'f', Copp]]"""
    c = copp(weekly(rows, today))
    st = states([v for _, v in c])
    return [[iso(c[i][0] + 4), st[i], round(c[i][1], 2)] for i in range(len(c)) if st[i] and (i == 0 or st[i] != st[i - 1])]


# ------------------------------------------------------------------ the switch ------------------------------------------------------
def _day(s):
    d = _dt.date.fromisoformat(s)
    return "%s %d, %d" % (d.strftime("%b"), d.day, d.year)


TICKER_KEYS = ("ticker", "symbol", "t", "sym", "tk", "id")


def ticker_of(row):
    for k in TICKER_KEYS:
        v = row.get(k)
        if isinstance(v, str) and v:
            return v
    return None


class Gate:
    """head = data/copp-gate.json, names = data/copp-gate/names.json. Either may be missing: then everything covered is closed."""

    def __init__(self, head=None, names=None, now=None):
        self.head, self.rows = head or {}, (names or {}).get("rows") or {}
        self.now = now or time.time()
        m = self.head.get("market") or {}
        self.spx, self.dxy = m.get("spx") or {}, m.get("dxy") or {}
        self.sectors = {r["t"]: r for r in self.head.get("sectors") or []}
        until = self.head.get("good_until")
        self.stale = not until or _dt.datetime.fromtimestamp(self.now, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M") > until[:16]

    @staticmethod
    def key(t):
        t = str(t or "").strip().upper().lstrip("$")
        if ":" in t:
            t = t.split(":")[-1]
        return t.replace("-", ".") if len(t) > 2 and t[-2] in "-." and t[-1].isalpha() else t

    def find(self, t):
        k = self.key(t)
        return self.rows.get(k) or self.rows.get(k.replace(".", "-")) or self.rows.get(k.replace(".", ""))

    def of(self, t, kind=None):
        """kind: 'stock', 'fund' (holds stocks), 'other' (any other fund), 'cash' or 'outside' (coins, currencies, futures, bonds). Left out =
        as the list knows the name; a name the list doesn't know counts as a stock without a reading."""
        row = self.find(t)
        k = {"s": "stock", "f": "fund", "o": "other", "c": "cash"}.get(row[0]) if row else kind or "stock"
        if kind in ("cash", "outside"):
            k = kind
        if k in ("cash", "outside"):
            return {"t": t, "k": k, "open": True, "by": [], "why": ""}
        v = {"t": t, "k": k, "open": False, "spx": WORD.get(self.spx.get("s")), "dxy": WORD.get(self.dxy.get("s"))}
        if k not in ("stock", "fund"):
            v["spx"] = None
        own = row[2] if row else None
        v["own"] = WORD.get(own)
        v["own_since"] = row[3] if row and len(row) > 3 else None
        fund = row[1] if row else None
        if k == "stock":
            v["fund"], sec = fund, self.sectors.get(fund) or {}
            v["sector"] = WORD.get(sec.get("s")) if fund else "unknown"
        by, say = [], []
        if self.stale:
            by.append("stale")
            say.append("the Copp reading is missing or too old")
        else:
            if k in ("stock", "fund") and self.spx.get("s") != "r":
                by.append("spx")
                say.append("the S&P 500's Copp is falling since " + _day(self.spx["since"]) if self.spx.get("s") == "f" else "the S&P 500 has no Copp reading")
            if self.dxy.get("s") != "f":
                by.append("dxy")
                say.append("the dollar's Copp is rising since " + _day(self.dxy["since"]) if self.dxy.get("s") == "r" else "the dollar has no Copp reading")
            if k == "stock" and v["sector"] != "rising":
                by.append("sector")
                say.append("its sector is not known" if not fund else "its sector's Copp (%s) is falling since %s" % (fund, _day(sec["since"])) if sec.get("s") == "f"
                           else "its sector (%s) has no Copp reading" % fund)
            if own != "r":
                by.append("own")
                say.append("its own Copp is falling" + (" since " + _day(row[3]) if row and row[3] else "") if own == "f" else
                           "it has under two years of prices, too few for Copp" if own == "y" else "it has no Copp reading")
        v["by"], v["open"] = by, not by
        v["why"] = ("Watch, not a buy: " + "; ".join(say) + ".") if by else ""
        return v

    def open(self, t, kind=None):
        return self.of(t, kind)["open"]

    def label(self, t, text, kind=None, closed="WATCH"):
        """a buy label as it may be shown"""
        return text if self.open(t, kind) else closed

    def brief(self, t, kind=None):
        """what a row carries beside a closed or open name: small, for documents and pages"""
        v = self.of(t, kind)
        return {k: v[k] for k in ("open", "spx", "sector", "own", "dxy", "by", "why") if v.get(k) not in (None, "")} if "by" in v else v

    def split(self, rows, kind=None, get=ticker_of):
        """-> (rows that may be suggested, rows to watch); every row gets `copp`"""
        buys, watch = [], []
        for r in rows or []:
            b = self.brief(get(r), kind(r) if callable(kind) else kind)
            (buys if b["open"] else watch).append({**r, "copp": b})
        return buys, watch

    def market(self):
        """the market's half in one line, for the head of a page or a document"""
        by = []
        if self.stale:
            return {"open": False, "by": ["stale"], "why": "Stock and fund buys are closed: the Copp reading is missing or too old."}
        if self.spx.get("s") != "r":
            by.append(("spx", "the S&P 500's Copp is falling since " + _day(self.spx["since"]) if self.spx.get("s") else "the S&P 500 has no Copp reading"))
        if self.dxy.get("s") != "f":
            by.append(("dxy", "the dollar's Copp is rising since " + _day(self.dxy["since"]) if self.dxy.get("s") else "the dollar has no Copp reading"))
        return {"open": not by, "by": [b for b, _ in by], "why": ("Stock%s buys are closed: " % (" and fund" if any(b == "dxy" for b, _ in by) else "") + "; ".join(s for _, s in by) + ".") if by else
                "The market's half is open: the S&P 500's Copp is rising and the dollar's is not. A name still needs its sector and its own Copp rising."}


_held = {"at": 0.0, "gate": None}


def _get(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def load(s3=None, fresh=False):
    """the stored switch; never raises. Nothing readable = closed."""
    if _held["gate"] is not None and not fresh and time.time() - _held["at"] < 900:
        return _held["gate"]
    head = names = None
    try:
        if s3 is None:
            import boto3
            s3 = boto3.client("s3", region_name="us-east-1")
        head = _get(s3, KEY)
        names = _get(s3, NAMES)
    except Exception as exc:  # noqa: BLE001 - no reading is an answer: closed
        print("[copp-gate] reading not available (%s): stock buys stay closed" % type(exc).__name__)
    _held.update(at=time.time(), gate=Gate(head, names))
    return _held["gate"]
