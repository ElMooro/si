"""Dark-pool weekly: FINRA's OTC transparency weekly summary folded into per-stock series. Pure - no I/O.

FINRA publishes, a week at a time and two to four weeks late, what traded away from the exchanges:
  ATS_W_SMBL       a symbol's week in alternative trading systems (the dark pools), all venues together
  OTC_W_SMBL       a symbol's week in other off-exchange trading (wholesalers and internalisers)
  ATS_W_SMBL_FIRM  the same week by venue
  ATS_W_FIRM / OTC_W_FIRM   a venue's or a firm's week, all symbols together
by tier: T1 (S&P 500, Russell 1000 and chosen funds), T2 (other listed stocks), OTCE (unlisted).

The file gives shares, trades and dollars. It gives no side: a week's dollars in dark pools are dollars TRADED there,
not bought or sold. What is compared is a stock's week against its own earlier weeks, and against all its volume.
"""
from collections import Counter
from datetime import date, timedelta
import math

SCHEMA = "dark-pool-weekly.v1"
VERSION = "1.0.0"
TIERS = ("T1", "T2", "OTCE")
LISTED = ("T1", "T2")
SYMBOL_TYPES = {"ATS_W_SMBL": 0, "OTC_W_SMBL": 3}        # where a row's three figures sit in a week's six
FIRM_TYPES = {"ATS_W_FIRM": "ats", "OTC_W_FIRM": "otc"}
VENUE_TYPE = "ATS_W_SMBL_FIRM"
VENUE_WEEKS = 4                # a stock's venues are summed over its newest four reported weeks
KEEP_WEEKS = 104
BOARD = 60
MIN_BOARD_USD = 2.5e7          # a stock is ranked from $25 million a week in dark pools
PRIOR = 4                      # weeks a week is held against


def num(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def week_of(text):
    t = str(text or "")[:10]
    return t if len(t) == 10 and t[4] == "-" and t[7] == "-" else None


def row_of(obj):
    """A row as FINRA gave it, whatever envelope the bank kept it in. None when it is not a weekly summary row."""
    if isinstance(obj, dict) and "summaryTypeCode" not in obj:
        for key in ("row", "record", "data", "r"):
            if isinstance(obj.get(key), dict):
                obj = obj[key]
                break
    if not isinstance(obj, dict) or not obj.get("summaryTypeCode") or not week_of(obj.get("weekStartDate")):
        return None
    return obj


def days_apart(a, b):
    return (date.fromisoformat(a) - date.fromisoformat(b)).days


class Fold:
    """Everything the documents need, taken from the rows one at a time."""

    def __init__(self):
        self.rows = Counter()              # (tier, type) -> rows seen
        self.newest = {}                   # (tier, type) -> newest week
        self.oldest = {}
        self.sym = {}                      # symbol -> {"n": name, "tier": tier, "w": {week: [ats sh, ats $, ats trades, otc sh, otc $, otc trades]}}
        self.firm = {}                     # (kind, tier, name) -> {week: [sh, $, trades]}
        self.venue = {}                    # tier -> week -> symbol -> {venue: [sh, $]}
        self.tier_week = {}                # (tier, kind) -> week -> [sh, $, trades]
        self.updated = ""

    def add(self, row):
        row = row_of(row)
        if row is None:
            return False
        tier, kind, wk = str(row.get("tierIdentifier") or ""), str(row["summaryTypeCode"]), week_of(row["weekStartDate"])
        key = (tier, kind)
        self.rows[key] += 1
        if wk > self.newest.get(key, ""):
            self.newest[key] = wk
        if wk < self.oldest.get(key, "9999"):
            self.oldest[key] = wk
        up = str(row.get("lastUpdateDate") or "")[:10]
        if up > self.updated:
            self.updated = up
        sh, usd, tr = num(row.get("totalWeeklyShareQuantity")) or 0.0, num(row.get("totalNotionalSum")) or 0.0, num(row.get("totalWeeklyTradeCount")) or 0.0
        if kind in SYMBOL_TYPES and tier in TIERS:
            sym = str(row.get("issueSymbolIdentifier") or "").strip().upper()
            if not sym:
                return True
            at = SYMBOL_TYPES[kind]
            tw = self.tier_week.setdefault((tier, "ats" if at == 0 else "otc"), {}).setdefault(wk, [0.0, 0.0, 0.0])
            tw[0] += sh
            tw[1] += usd
            tw[2] += tr
            if tier not in LISTED:
                return True
            s = self.sym.get(sym)
            if s is None:
                s = self.sym[sym] = {"n": str(row.get("issueName") or "")[:80], "tier": tier, "w": {}}
            elif wk >= max(s["w"], default=""):
                s["tier"], s["n"] = tier, str(row.get("issueName") or s["n"])[:80]
            w = s["w"].get(wk)
            if w is None:
                w = s["w"][wk] = [0.0] * 6
            w[at], w[at + 1], w[at + 2] = sh, usd, tr          # a restated week replaces the one before it
        elif kind in FIRM_TYPES and tier in TIERS:
            name = str(row.get("marketParticipantName") or row.get("MPID") or "").strip()
            if name:
                self.firm.setdefault((FIRM_TYPES[kind], tier, name), {})[wk] = [sh, usd, tr]
        elif kind == VENUE_TYPE and tier in LISTED:
            top = self.newest.get((tier, VENUE_TYPE), wk)
            if days_apart(top, wk) > 7 * (VENUE_WEEKS - 1):
                return True
            sym = str(row.get("issueSymbolIdentifier") or "").strip().upper()
            name = str(row.get("marketParticipantName") or row.get("MPID") or "").strip()
            if sym and name:
                weeks = self.venue.setdefault(tier, {})
                weeks.setdefault(wk, {}).setdefault(sym, {})[name] = [sh, usd]
                for old in [w_ for w_ in weeks if days_apart(top, w_) > 7 * (VENUE_WEEKS - 1)]:
                    del weeks[old]
        return True


def weeks_wanted(fold, n=KEEP_WEEKS):
    """The weeks any listed symbol has, newest first, at most n."""
    seen = set()
    for s in fold.sym.values():
        seen.update(s["w"])
    return sorted(seen, reverse=True)[:n]


def sessions_of(week):
    """The five dates of a week that starts on `week` (a Monday)."""
    d0 = date.fromisoformat(week)
    return [(d0 + timedelta(days=i)).isoformat() for i in range(5)]


def pct(a, b):
    return round(100.0 * a / b, 2) if b and a is not None else None


def series_of(sym, s, volumes, weeks):
    """A stock's weeks, oldest first: [week, ats shares, ats $, ats trades, other off-exchange shares, other $, other
    trades, all dollars it traded that week, dark pools' share of all volume %, all off-exchange share of all volume %].

    The shares of volume are dollars over dollars: FINRA counts shares as they traded and a tape file read after a
    split counts them restated, so shares over shares put NVIDIA's dark pools at a tenth of what they were."""
    out = []
    for wk in sorted(w for w in s["w"] if w in weeks):
        a = s["w"][wk]
        vol = (volumes.get(wk) or {}).get(sym)
        vol_usd = vol[1] if vol else None
        off = a[1] + a[4]
        ok = vol_usd and vol_usd >= off * 0.98        # a week whose tape is smaller than what traded off it is a week the tape file misses a day of
        out.append([wk, round(a[0]), round(a[1]), round(a[2]), round(a[3]), round(a[4]), round(a[5]), round(vol_usd) if vol_usd else None,
                    pct(a[1], vol_usd) if ok else None, min(100.0, pct(off, vol_usd)) if ok else None])
    return out


def stock_row(sym, s, series):
    """The newest week against the four before it."""
    if not series:
        return None
    last = series[-1]
    prior = series[-1 - PRIOR:-1]
    mean = lambda j: (sum(r[j] or 0 for r in prior) / len(prior)) if prior else None      # noqa: E731
    p_usd, p_pct = mean(2), (sum(r[8] for r in prior if r[8] is not None) / max(1, sum(1 for r in prior if r[8] is not None))) if any(r[8] is not None for r in prior) else None
    off_usd = last[2] + last[5]
    return {"t": sym, "n": s["n"], "tier": s["tier"], "wk": last[0], "ats": last[2], "ats_sh": last[1], "ats_tr": last[3], "otc": last[5], "otc_sh": last[4], "off": off_usd,
            "ats_of_off": pct(last[2], off_usd), "vol": last[7], "ats_pct": last[8], "off_pct": last[9],
            "ats_4w": round(p_usd) if p_usd is not None else None, "ats_chg": round(100.0 * (last[2] / p_usd - 1), 1) if p_usd else None,
            "ats_pct_4w": round(p_pct, 2) if p_pct is not None else None, "ats_pct_chg": round(last[8] - p_pct, 2) if last[8] is not None and p_pct is not None else None,
            "trade": round(last[1] / last[3]) if last[3] else None, "weeks": len(series)}


def venues_of(fold, sym, tier):
    """[venue, dollars, shares, share of the stock's dark-pool dollars %] over its newest reported weeks, largest first."""
    tot = {}
    for wk, syms in (fold.venue.get(tier) or {}).items():
        for name, (sh, usd) in (syms.get(sym) or {}).items():
            t = tot.setdefault(name, [0.0, 0.0])
            t[0] += usd
            t[1] += sh
    whole = sum(v[0] for v in tot.values())
    return [[name, round(v[0]), round(v[1]), pct(v[0], whole)] for name, v in sorted(tot.items(), key=lambda kv: -kv[1][0])]


def firms_board(fold, kind, n=40):
    """Venues (kind 'ats') or firms ('otc') by dollars in the newest week they all have, tiers together."""
    newest = min((fold.newest.get((t, k)) for t in LISTED for k, v in FIRM_TYPES.items() if v == kind and (t, k) in fold.newest), default=None)
    if not newest:
        return None, []
    tot, prev = {}, {}
    for (k, tier, name), weeks in fold.firm.items():
        if k != kind or tier not in LISTED:
            continue
        if newest in weeks:
            t = tot.setdefault(name, [0.0, 0.0, 0.0])
            for i in range(3):
                t[i] += weeks[newest][i]
        before = sorted(w for w in weeks if w < newest)[-PRIOR:]
        if before:
            prev[name] = prev.get(name, 0.0) + sum(weeks[w][1] for w in before) / len(before)
    whole = sum(v[1] for v in tot.values())
    rows = [{"name": name, "usd": round(v[1]), "sh": round(v[0]), "trades": round(v[2]), "share": pct(v[1], whole), "trade": round(v[0] / v[2]) if v[2] else None,
             "chg": round(100.0 * (v[1] / prev[name] - 1), 1) if prev.get(name) else None} for name, v in tot.items()]
    return newest, sorted(rows, key=lambda r: -r["usd"])[:n]


def totals(fold, volumes, weeks):
    """Week by week, listed stocks together: [week, dark-pool $, other off-exchange $, dark-pool shares, other shares,
    all dollars, dark pools' share %, off-exchange share %] (dollars over dollars). A week is listed once both tiers have reported it."""
    out = []
    for wk in sorted(weeks):
        have = [t for t in LISTED if wk in (fold.tier_week.get((t, "ats")) or {})]
        if len(have) < len(LISTED):
            continue
        a = [sum(fold.tier_week[(t, "ats")][wk][i] for t in LISTED) for i in range(3)]
        o = [sum((fold.tier_week.get((t, "otc")) or {}).get(wk, [0, 0, 0])[i] for t in LISTED) for i in range(3)]
        vol = sum(v[1] for s, v in (volumes.get(wk) or {}).items() if s in fold.sym) or None
        out.append([wk, round(a[1]), round(o[1]), round(a[0]), round(o[0]), round(vol) if vol else None, pct(a[1], vol), pct(a[1] + o[1], vol)])
    return out


def board(rows, key, n=BOARD, reverse=True, keep=None):
    pool = [r for r in rows if r.get(key) is not None and (keep is None or keep(r))]
    return sorted(pool, key=lambda r: r[key], reverse=reverse)[:n]


def boards(rows):
    big = lambda r: (r["ats"] or 0) >= MIN_BOARD_USD                                    # noqa: E731
    steady = lambda r: big(r) and (r["ats_4w"] or 0) >= MIN_BOARD_USD / 2 and r["weeks"] > PRIOR      # noqa: E731
    return {"largest": board(rows, "ats"), "share": board(rows, "ats_pct", keep=big), "off_share": board(rows, "off_pct", keep=big),
            "rise": board(rows, "ats_chg", keep=steady), "fall": board(rows, "ats_chg", reverse=False, keep=steady),
            "share_rise": board(rows, "ats_pct_chg", keep=steady), "share_fall": board(rows, "ats_pct_chg", reverse=False, keep=steady),
            "blocks": board(rows, "trade", keep=big)}
