"""tb_build - pure logic of the chart's top market band (no network, no S3).

Every function takes plain dicts/lists already read by lambda_function.py and returns band items:
  {"id", "grp", "label", "val", "chg", "chg_txt", "dir", "flash", "as_of", "src", "tip", "href"}
dir is up/down/flat (colour of the change), flash is up/down/None (the item pulses green or red because it is moving far
more than it usually does, is among the biggest movers of the band, or keeps going the same way day after day).
"""
from __future__ import annotations

import copy
import math
from datetime import date, datetime, timedelta, timezone  # noqa: F401

# (id, label, group, quote symbols tried in order, chart symbol). S&P 500 first, always.
INDEXES = [
    ("spx", "S&P 500", "world", ["^GSPC"], "^GSPC"),
    ("hsi", "Hang Seng", "world", ["^HSI"], "^HSI"),
    ("n225", "Nikkei 225", "world", ["^N225"], "^N225"),
    ("ftse", "UK FTSE 100", "world", ["^FTSE"], "^FTSE"),
    ("cac", "France CAC 40", "world", ["^FCHI"], "^FCHI"),
    ("ibex", "Spain IBEX 35", "world", ["^IBEX"], "^IBEX"),
    ("aex", "Netherlands AEX", "world", ["^AEX"], "^AEX"),
    ("em", "Emerging markets (EEM)", "world", ["EEM"], "EEM"),
    ("bkx", "KBW Bank", "industry", ["^BKX"], "^BKX"),
    ("krx", "KBW Regional Bank", "industry", ["^KRX"], "^KRX"),
    ("sox", "Semiconductors (SOX)", "industry", ["^SOX"], "^SOX"),
    ("ndx", "Nasdaq 100", "industry", ["^NDX"], "^NDX"),
    ("dji", "Dow Jones", "industry", ["^DJI"], "^DJI"),
    ("djt", "Dow Transports", "industry", ["^DJT"], "^DJT"),
    ("rut", "Russell 2000", "industry", ["^RUT"], "^RUT"),
    ("nbi", "Nasdaq Biotech", "industry", ["^NBI"], "^NBI"),
    ("hgx", "Homebuilders (HGX)", "industry", ["^HGX"], "^HGX"),
    ("xoi", "Oil producers (XOI)", "industry", ["^XOI"], "^XOI"),
    ("hui", "Gold miners (HUI)", "industry", ["^HUI"], "^HUI"),
    ("uty", "Utilities (UTY)", "industry", ["^UTY"], "^UTY"),
    ("dxy", "Dollar index DXY", "rates", ["DX-Y.NYB"], "DX-Y.NYB"),
]
# US yields: live quote symbol (Yahoo quotes the yield itself), FRED series as the fallback.
YIELDS = [
    ("us02y", "US 2Y", ["2YY=F"], "DGS2", "FRED:DGS2"),
    ("us10y", "US 10Y", ["^TNX"], "DGS10", "FRED:DGS10"),
    ("us30y", "US 30Y", ["^TYX"], "DGS30", "FRED:DGS30"),
]
FLASH_GROUPS = ("world", "industry")


def num(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def r2(x, n=2):
    return None if x is None else round(x, n)


def pct(a, b):
    a, b = num(a), num(b)
    if a is None or b in (None, 0):
        return None
    return (a / b - 1.0) * 100.0


def direction(chg, eps=0.005):
    if chg is None:
        return "flat"
    return "up" if chg > eps else ("down" if chg < -eps else "flat")


def fmt_level(v):
    if v is None:
        return "n/a"
    a = abs(v)
    if a >= 1000:
        return "{:,.0f}".format(v) if a >= 10000 else "{:,.1f}".format(v)
    return "{:,.2f}".format(v)


def fmt_pct(v, nd=2):
    return "n/a" if v is None else ("%+.*f%%" % (nd, v))


def fmt_bp(v):
    return "n/a" if v is None else ("%+.1f bp" % v)


def fmt_usd_bn(v):
    if v is None:
        return "n/a"
    a, sg = abs(v), ("-" if v < 0 else "")
    if a >= 1000:
        return "%s$%.2fT" % (sg, a / 1000.0)
    if a >= 1:
        return "%s$%.1fB" % (sg, a)
    return "%s$%.0fM" % (sg, a * 1000.0)


def short_date(iso):
    try:
        d = date.fromisoformat(str(iso)[:10])
    except ValueError:
        return str(iso)
    return "%s %d" % (d.strftime("%b"), d.day)


def item(id_, grp, label, val, chg=None, chg_txt=None, as_of=None, src=None, tip=None, href=None, d=None, sym=None):
    """href: a page to open; sym: a symbol the chart opens in place (the band calls the chart's own symbol switch)."""
    if sym and not href:
        href = "/chart.html#s=" + sym
    return {"sym": sym, "id": id_, "grp": grp, "label": label, "val": val, "chg": r2(chg, 3) if chg is not None else None,
            "chg_txt": chg_txt if chg_txt is not None else fmt_pct(chg), "dir": d or direction(chg),
            "flash": None, "as_of": as_of, "src": src, "tip": tip, "href": href}


# ----------------------------------------------------------------------------------------------------------------- history
def daily_stats(closes):
    """closes: [[iso date, close], ...] oldest first. Returns sigma of daily % changes (last 60) and the streak (+n up days
    in a row / -n down days in a row, counted from the newest close)."""
    c = [(d, num(v)) for d, v in (closes or []) if num(v)]
    rets = [pct(c[i][1], c[i - 1][1]) for i in range(1, len(c))]
    rets = [x for x in rets if x is not None][-60:]
    sigma = None
    if len(rets) >= 20:
        m = sum(rets) / len(rets)
        sigma = math.sqrt(sum((x - m) ** 2 for x in rets) / (len(rets) - 1))
    streak = 0
    for x in reversed(rets):
        if x > 0 and streak >= 0:
            streak += 1
        elif x < 0 and streak <= 0:
            streak -= 1
        else:
            break
    return {"sigma": r2(sigma, 4), "streak": streak, "last": c[-1][0] if c else None}


# ------------------------------------------------------------------------------------------------------------------ quotes
def index_items(quotes, stats):
    """quotes: {symbol: {"price", "chg_pct", "time" (iso)}}; stats: {symbol: daily_stats(...)}."""
    out = []
    for id_, label, grp, syms, chart in INDEXES:
        sym = next((s for s in syms if (quotes.get(s) or {}).get("price") is not None), None)
        if not sym:
            continue
        q = quotes[sym]
        chg = num(q.get("chg_pct"))
        it = item(id_, grp, label, fmt_level(num(q.get("price"))), chg, as_of=q.get("time"), src=q.get("src"),
                  sym=chart)
        st = stats.get(sym) or {}
        it["sigma"] = st.get("sigma")
        it["streak"] = st.get("streak", 0)
        it["tip"] = "%s %s, %s today" % (label, it["val"], fmt_pct(chg))
        if st.get("sigma"):
            it["tip"] += "; a usual day moves %.2f%%" % st["sigma"]
        if st.get("streak") and abs(st["streak"]) >= 2:
            it["tip"] += "; %d %s days in a row before today" % (abs(st["streak"]), "up" if st["streak"] > 0 else "down")
        out.append(it)
    return out


def _days_old(iso, now):
    """Days between a quote's time (ISO) and now (ISO); None when either is missing."""
    try:
        a = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
        b = datetime.fromisoformat(str(now).replace("Z", "+00:00"))
        if a.tzinfo is None:
            a = a.replace(tzinfo=timezone.utc)
        if b.tzinfo is None:
            b = b.replace(tzinfo=timezone.utc)
        return (b - a).total_seconds() / 86400.0
    except (TypeError, ValueError):
        return None


def yield_items(quotes, fred, now=None, stale_days=3.5):
    """Live yield when a quote younger than stale_days answers; otherwise the newest daily close. A row is
    [date, value] or [date, value, source] (Treasury's par yields via FMP can be a day newer than FRED's copy)."""
    out = []
    for id_, label, syms, sid, chart in YIELDS:
        sym = None
        for s in syms:
            q = quotes.get(s) or {}
            if q.get("price") is None:
                continue
            old = _days_old(q.get("time"), now) if now else None
            if old is not None and old > stale_days:
                continue                      # e.g. the 2-year yield future stops quoting between contracts
            sym = s
            break
        if sym:
            q = quotes[sym]
            v, prev = num(q["price"]), num(q.get("prev"))
            if prev is None and num(q.get("chg_pct")) is not None:
                prev = v / (1 + num(q["chg_pct"]) / 100.0)
            bp = None if prev is None else (v - prev) * 100.0
            it = item(id_, "rates", label, "%.3f%%" % v, bp, fmt_bp(bp), as_of=q.get("time"), src=q.get("src"),
                      sym=chart, d=direction(bp, 0.05))
            it["tip"] = "%s yield %.3f%%, %s on the day" % (label, v, fmt_bp(bp))
            out.append(it)
            continue
        rows = sorted([(r[0], num(r[1]), (r[2] if len(r) > 2 else "FRED " + sid)) for r in (fred.get(sid) or [])
                       if num(r[1]) is not None])
        if len(rows) >= 2:
            (d1, v1, src), (_d0, v0, _s0) = rows[-1], rows[-2]
            bp = (v1 - v0) * 100.0
            it = item(id_, "rates", label, "%.2f%%" % v1, bp, fmt_bp(bp), as_of=d1, src=src,
                      sym=chart, d=direction(bp, 0.05))
            it["tip"] = "%s yield %.2f%% at the close of %s (%s), %s on the day" % (label, v1, short_date(d1), src, fmt_bp(bp))
            out.append(it)
    return out


# --------------------------------------------------------------------------------------------------------------------- flash
def mark_flash(items, top_n=3):
    """Indexes moving far more than they usually do flash. z = today's % change / its usual daily move (sigma of the last
    60 days). Flash when |z| >= 2; or |z| >= 1.25 and among the 3 biggest |z| of the band; or the move keeps a run of 3+
    days the same way going and |z| >= 1. Without a usual move: |chg| >= 2%, or among the top 3 with |chg| >= 1%."""
    pool = [it for it in items if it.get("grp") in FLASH_GROUPS and it.get("chg") is not None]
    for it in pool:
        s = it.get("sigma")
        it["z"] = r2(it["chg"] / s, 2) if s else None
    ranked = sorted(pool, key=lambda it: -abs(it["z"] if it.get("z") is not None else it["chg"]))
    top = {id(it) for it in ranked[:top_n]}
    for it in pool:
        chg, z, streak = it["chg"], it.get("z"), it.get("streak") or 0
        dirn = "up" if chg > 0 else ("down" if chg < 0 else None)
        if not dirn:
            continue
        on = False
        if z is not None:
            same_way = (streak > 0 and chg > 0) or (streak < 0 and chg < 0)
            on = abs(z) >= 2 or (abs(z) >= 1.25 and id(it) in top) or (same_way and abs(streak) >= 3 and abs(z) >= 1)
        else:
            on = abs(chg) >= 2 or (id(it) in top and abs(chg) >= 1)
        if on:
            it["flash"] = dirn
    return items


# ----------------------------------------------------------------------------------------------------- documents in system
def frontier_item(world):
    """Average day change of the frontier markets in the world indices engine (closes, newest day)."""
    mk = [m for m in (world or {}).get("markets") or [] if m.get("group") == "frontier" and not m.get("stale")]
    if not mk:
        return None
    newest = max(m.get("date") or "" for m in mk)
    try:
        floor = (date.fromisoformat(newest) - timedelta(days=4)).isoformat()
    except ValueError:
        floor = newest
    day = [num((m.get("ch") or {}).get("1D")) for m in mk if (m.get("date") or "") >= floor]
    day = [x for x in day if x is not None]
    if not day:
        return None
    avg = sum(day) / len(day)
    up = sum(1 for x in day if x > 0)
    it = item("frontier", "world", "Frontier markets", "%d markets" % len(day), avg, as_of=newest,
              src="JustHodl world indices (each market's own index)", href="/world-indices.html")
    it["tip"] = "Average of the latest day change of %d frontier stock markets (newest close %s; each market's own index); %d rose, %d fell" % (
        len(day), short_date(newest), up, len(day) - up)
    it["sigma"] = None
    return it


def btp_bund_item(gm):
    rows = {c.get("iso3"): c for c in (gm or {}).get("countries") or []}
    it_, de = (rows.get("ITA") or {}).get("bond") or {}, (rows.get("DEU") or {}).get("bond") or {}
    yi, yd = num(it_.get("y10")), num(de.get("y10"))
    if yi is None or yd is None:
        return None
    spread = num(it_.get("vs_bund_bp"))
    if spread is None:
        spread = (yi - yd) * 100.0
    ci, cd = num((it_.get("chg") or {}).get("1D")), num((de.get("chg") or {}).get("1D"))
    chg = None if ci is None or cd is None else ci - cd
    as_of = min(x for x in (it_.get("date"), de.get("date")) if x) if (it_.get("date") or de.get("date")) else None
    it = item("btpbund", "rates", "BTP-Bund", "%.0f bp" % spread, chg, fmt_bp(chg), as_of=as_of,
              src="Bond war room (Italy and Germany 10-year)", href="/global-markets.html", d=direction(chg, 0.05))
    it["tip"] = "Italy 10Y %.2f%% minus Germany 10Y %.2f%% = %.0f bp at the close of %s; %s on the day (wider = more stress)" % (
        yi, yd, spread, short_date(as_of), fmt_bp(chg))
    return it


def fred_level_item(id_, label, rows, sid, href, unit="%", nd=2, rel=False, tip_extra=""):
    """Latest level and day change. A row is [date, value] (FRED) or [date, value, source] (a newer official copy,
    e.g. the New York Fed's own SOFR release)."""
    rows = sorted([(r[0], num(r[1]), (r[2] if len(r) > 2 else "FRED " + sid)) for r in (rows or []) if num(r[1]) is not None])
    if len(rows) < 2:
        return None
    (d1, v1, src), (_d0, v0, _s0) = rows[-1], rows[-2]
    bp = (v1 - v0) * 100.0
    rel_pct = pct(v1, v0)
    if rel:
        it = item(id_, "rates", label, "%.*f%s" % (nd, v1, unit), rel_pct, "%s (%s)" % (fmt_pct(rel_pct), fmt_bp(bp)),
                  as_of=d1, src=src, href=href, d=direction(bp, 0.05))
    else:
        it = item(id_, "rates", label, "%.*f%s" % (nd, v1, unit), bp, fmt_bp(bp), as_of=d1, src=src, href=href,
                  d=direction(bp, 0.05))
    it["tip"] = "%s %.*f%s on %s (%s), %s vs the day before%s" % (label, nd, v1, unit, short_date(d1), src,
                                                                fmt_pct(rel_pct) if rel else fmt_bp(bp), tip_extra)
    return it


def fed_balance_items(walcl):
    """WALCL is weekly (Wednesday level); the Fed publishes no daily balance sheet, so 'day' shows the latest weekly move."""
    rows = [(d, num(v)) for d, v in (walcl or []) if num(v) is not None]
    if len(rows) < 53:
        return []
    d1, v1 = rows[-1]
    parts = []
    for lab, back in (("1W", 1), ("1M", 4), ("3M", 13), ("6M", 26), ("1Y", 52)):
        parts.append((lab, pct(v1, rows[-1 - back][1])))
    total = v1 / 1e6  # millions -> trillions
    w = parts[0][1]
    it = item("fedbs", "fed", "Fed balance sheet", "$%.2fT" % total, w,
              " ".join("%s %s" % (lab, fmt_pct(p)) for lab, p in parts), as_of=d1, src="FRED WALCL (H.4.1, weekly)",
              href="/liquidity.html")
    it["tip"] = ("Fed total assets $%.3fT on %s. Changes: week %s, month %s, quarter %s, half year %s, year %s. "
                 "The Fed reports its balance sheet weekly, so there is no daily figure." % (
                     total, short_date(d1), *[fmt_pct(p) for _l, p in parts]))
    it["parts"] = {lab: r2(p, 3) for lab, p in parts}
    return [it]


def fed_buying_items(tb):
    """Fed Treasury buying from the treasury buyers engine: its own outright purchases (NY Fed operations) and its add-ons
    at Treasury auctions (it rolls maturing holdings into new issues)."""
    if not tb:
        return []
    ops = [o for o in tb.get("fed_operations") or [] if o.get("direction", "purchase") == "purchase" and num(o.get("accepted_bn")) is not None]
    adds = [a for a in tb.get("recent_auctions") or [] if num(a.get("fed_addon_bn"))]
    days = sorted({o["date"] for o in ops} | {a["auction_date"] for a in adds})
    out = []
    if days:
        day = days[-1]
        op_amt = sum(num(o["accepted_bn"]) for o in ops if o["date"] == day)
        add_rows = [a for a in adds if a["auction_date"] == day]
        add_amt = sum(num(a["fed_addon_bn"]) for a in add_rows)
        bits = []
        if op_amt:
            bits.append("%s in its own bill purchases" % fmt_usd_bn(op_amt))
        for a in add_rows:
            bits.append("%s at the %s %s auction" % (fmt_usd_bn(num(a["fed_addon_bn"])), a.get("term") or "", (a.get("class") or "").lower()))
        it = item("fedbuy", "fed", "Fed bought Treasuries", fmt_usd_bn(op_amt + add_amt), None, short_date(day), as_of=day,
                  src="NY Fed operations + Treasury auction results", href="/treasury-buyers.html", d="up")
        it["tip"] = "On %s the Fed bought %s: %s." % (short_date(day), fmt_usd_bn(op_amt + add_amt), "; ".join(bits))
        it["day_bn"], it["ops_bn"], it["addons_bn"] = r2(op_amt + add_amt), r2(op_amt), r2(add_amt)
        out.append(it)
    fed = tb.get("fed") or {}
    ytd = num(fed.get("bought_ytd_bn"))
    as_of = fed.get("as_of")
    if ytd is not None:
        yr = (as_of or "")[:4]
        later = sum(num(o["accepted_bn"]) for o in ops if as_of and o.get("date", "") > as_of and o["date"][:4] == yr)
        it = item("fedytd", "fed", "Fed purchases this year", fmt_usd_bn(ytd + later), None, "so far %s" % yr,
                  as_of=max([as_of] + [o["date"] for o in ops if o.get("date", "") > (as_of or "")]) if as_of else None,
                  src="NY Fed operations", href="/treasury-buyers.html", d="up")
        it["tip"] = "Outright Treasury purchases in the Fed's own operations in %s: %s (%s to %s plus %s since). Auction add-ons, last 13 weeks: %s." % (
            yr, fmt_usd_bn(ytd + later), fmt_usd_bn(ytd), short_date(as_of), fmt_usd_bn(later), fmt_usd_bn(num(fed.get("addons_13w_bn"))))
        out.append(it)
    b4, b13 = num(fed.get("bought_4w_bn")), num(fed.get("bought_13w_bn"))
    a4, a13 = num(fed.get("addons_4w_bn")), num(fed.get("addons_13w_bn"))
    if None not in (b4, b13, a4, a13) and b13 > b4 and a13 >= a4:
        cur = b4 + a4
        prior = (b13 - b4 + a13 - a4) / 9.0 * 4.0
        ch = pct(cur, prior)
        state = "ACCELERATING" if ch is not None and ch > 5 else ("DECELERATING" if ch is not None and ch < -5 else "STEADY")
        it = item("fedpace", "fed", "Fed buying pace", state, ch, fmt_pct(ch, 1), as_of=as_of, src="NY Fed + Treasury",
                  href="/treasury-buyers.html")
        it["tip"] = ("Last 4 weeks to %s the Fed took %s (own purchases %s + auction add-ons %s) vs %s in an average 4 weeks of the 9 "
                     "weeks before: %s, so it is %s." % (short_date(as_of), fmt_usd_bn(cur), fmt_usd_bn(b4), fmt_usd_bn(a4),
                                                        fmt_usd_bn(prior), fmt_pct(ch, 1), state.lower()))
        out.append(it)
    return out


def auction_item(desk, today_iso):
    t = (desk or {}).get("today") or {}
    aucs = t.get("auctions") or []
    if not t.get("date"):
        return None
    grades = ["%s %s %s" % (a.get("term") or "", (a.get("type") or "").lower(), a.get("grade") or "?") for a in aucs]
    order = {"A": 4, "B": 3, "C": 2, "D": 1, "F": 0}
    gs = [order.get(str(a.get("grade") or "")[:1]) for a in aucs]
    gs = [g for g in gs if g is not None]
    d = "flat"
    if gs:
        avg = sum(gs) / len(gs)
        d = "up" if avg >= 3 else ("down" if avg < 2 else "flat")
    val = ", ".join(grades) if grades else "no auctions"
    dated = t["date"] != today_iso
    it = item("auction", "fed", "Treasury auctions" + ("" if not dated else " (last)"), val, None,
              short_date(t["date"]), as_of=t["date"], src="Treasury auction results, graded by the auction desk",
              href="/auctions.html", d=d)
    read = (t.get("verdict") or {}).get("read") or {}
    it["tip"] = "Auctions of %s: %s. Grade A = strong demand, C = normal, F = weak (bid-to-cover, indirect and dealer shares vs the same term's past). %s" % (
        short_date(t["date"]), val, read.get("what_it_means") or "")
    return it


def fails_items(ftd):
    out = []
    dl = (ftd or {}).get("dealers") or {}
    allc = next((c for c in dl.get("classes") or [] if c.get("key") == "all"), None)
    if allc:
        wk = (allc.get("deliver") or {}).get("week") or dl.get("as_of")
        for k, lab in (("deliver", "Fails to deliver"), ("receive", "Fails to receive")):
            s = allc.get(k) or {}
            v = num(s.get("usd_mn"))
            if v is None:
                continue
            avg = num(s.get("average_usd_mn"))
            ch = pct(v, avg)
            it = item("fails_" + k, "plumbing", lab, fmt_usd_bn(v / 1000.0), ch, "%s vs avg" % fmt_pct(ch, 0), as_of=wk,
                      src="NY Fed primary dealer statistics (weekly)", href="/fails-to-deliver.html",
                      d="down" if (ch or 0) > 25 else ("up" if (ch or 0) < -25 else "flat"))
            it["tip"] = "Primary dealers' %s, all securities, week of %s: %s (Treasuries %s). Usual week %s." % (
                lab.lower(), short_date(wk), fmt_usd_bn(v / 1000.0),
                fmt_usd_bn((num(((next((c for c in dl.get("classes") or [] if c.get("key") == "treasury"), {}) or {}).get(k) or {}).get("usd_mn")) or 0) / 1000.0),
                fmt_usd_bn((avg or 0) / 1000.0))
            out.append(it)
    hd = (ftd or {}).get("headline") or {}
    v = num(hd.get("usd"))
    if v is not None:
        ch = num(hd.get("usd_change_pct"))
        it = item("ftd_stocks", "plumbing", "Stock fails to deliver (SEC)", fmt_usd_bn(v / 1e9), ch, as_of=ftd.get("as_of"),
                  src="SEC fails-to-deliver file", href="/fails-to-deliver.html", d=direction(-(ch or 0)))
        it["tip"] = "US stock and ETF fails to deliver on %s: %s across %s securities, %s vs the settlement day before (SEC publishes twice a month, about two weeks late)." % (
            short_date(ftd.get("as_of")), fmt_usd_bn(v / 1e9), "{:,}".format(int(hd.get("securities") or 0)), fmt_pct(ch, 1))
        out.append(it)
    return out


def payout_drops(rows, group_key="g2", gap=4.5):
    """Tickers of funds whose fall is far below their own group's median move on the day: in December that is nearly
    always a year-end distribution (the price drops by the payout), not selling."""
    by = {}
    for t in rows:
        by.setdefault(t.get(group_key) or "", []).append(num(t["c"]))
    med = {}
    for g, v in by.items():
        v = sorted(v)
        med[g] = v[len(v) // 2] if len(v) >= 5 else None
    out = set()
    for t in rows:
        m = med.get(t.get(group_key) or "")
        if m is not None and num(t["c"]) < 0 and num(t["c"]) - m < -gap:
            out.add(t["t"])
    return out


def movers_items(tiles, kind, n=3, label_of=None):
    """Top n up and top n down by day change. kind 'stock' (S&P 500 market map) or 'etf' (ETF map; funds whose drop looks
    like a distribution are left out)."""
    rows = [t for t in tiles or [] if num(t.get("c")) is not None and t.get("t")]
    if kind == "etf":
        skip = payout_drops(rows)
        rows = [t for t in rows if t["t"] not in skip]
    rows.sort(key=lambda t: -num(t["c"]))
    out = []
    name = "S&P 500 stock" if kind == "stock" else "ETF"
    for t, lab in [(t, "up") for t in rows[:n] if num(t["c"]) > 0] + [(t, "down") for t in rows[::-1][:n] if num(t["c"]) < 0]:
        c = num(t["c"])
        it = item("%s_%s_%s" % (kind, lab, t["t"]), "movers", t["t"], fmt_pct(c), c, "", sym=t["t"])
        it["chg_txt"] = "top %s %s" % (name, "gainer" if lab == "up" else "loser")
        nm = t.get("n") or ""
        it["tip"] = "%s%s %s on the day" % (t["t"], (" (" + nm + ")") if nm else "", fmt_pct(c))
        out.append(it)
    return out


def etf_flow_items(funds, n=3, min_funds=200):
    """Biggest ETF creations and redemptions (dollars) on the newest day that at least min_funds funds reported.
    Leveraged and inverse funds are left out."""
    cols = (funds or {}).get("columns") or []
    if not cols:
        return []
    rows = [dict(zip(cols, r)) for r in funds.get("rows") or []]
    rows = [r for r in rows if not r.get("lev") and num(r.get("w1")) is not None and r.get("as_of")]
    counts = {}
    for r in rows:
        counts[r["as_of"]] = counts.get(r["as_of"], 0) + 1
    days = sorted(d for d, k in counts.items() if k >= min_funds)
    if not days:
        return []
    day = days[-1]
    dr = sorted((r for r in rows if r["as_of"] == day), key=lambda r: -num(r["w1"]))
    out = []
    for r, lab in [(r, "in") for r in dr[:n] if num(r["w1"]) > 0] + [(r, "out") for r in dr[::-1][:n] if num(r["w1"]) < 0]:
        v = num(r["w1"]) / 1e9
        it = item("flow_%s_%s" % (lab, r["t"]), "flows", r["t"], fmt_usd_bn(v), None,
                  "%s %s" % ("inflow" if lab == "in" else "outflow", short_date(day)), as_of=day,
                  src="Fund issuers' daily shares outstanding (ETF universe)", sym=r["t"],
                  d="up" if lab == "in" else "down")
        it["tip"] = "%s (%s): %s of %s on %s, from the change in shares outstanding; %d funds reported that day." % (
            r["t"], r.get("name") or "", fmt_usd_bn(abs(v)), "new money in" if lab == "in" else "money out", short_date(day), counts[day])
        out.append(it)
    return out


def build(parts, now):
    """parts: dict of item lists by section; returns the document. Order: S&P 500 first, then world, industry, rates,
    Fed, plumbing, flows, movers."""
    order = ["indexes", "frontier", "rates", "fed", "plumbing", "flows", "movers"]
    items = []
    for k in order:
        items.extend(copy.deepcopy(x) for x in parts.get(k) or [] if x)
    # frontier sits right after emerging markets
    fr = [x for x in items if x["id"] == "frontier"]
    if fr:
        items = [x for x in items if x["id"] != "frontier"]
        at = next((i + 1 for i, x in enumerate(items) if x["id"] == "em"), next((i for i, x in enumerate(items) if x["grp"] != "world"), len(items)))
        items[at:at] = fr
    spx = [x for x in items if x["id"] == "spx"]
    items = spx + [x for x in items if x["id"] != "spx"]
    mark_flash(items)
    for x in items:
        for k in ("sigma", "streak", "z"):
            if k in x and x[k] is None:
                x.pop(k)
    return {"schema": "top-band.v1", "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "n": len(items),
            "flashing": [x["id"] for x in items if x.get("flash")], "items": items}
