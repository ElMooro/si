"""Every US-listed fund's flows and holdings from the warehouse. Pure: rows in, rows out.

A fund's flow on a day = the shares it created or redeemed x its NAV. Four sources say it, in this order:

  issuer   the fund's own shares outstanding and NAV, kept by justhodl-etf-bank (iShares, State Street, Invesco,
           ProShares, Direxion). A day's flow needs that day and the session before.
  etfg     ETF Global's daily file (through Massive), kept by the Polygon bank: shares, NAV and the flow itself.
  copy     the issuer's own net assets as FMP carries them from the issuer's page, over FMP's NAV (to the cent), kept
           by justhodl-etf-assets: the series that remains for a fund no issuer file covers when ETF Global's feed
           has stopped. A day's flow smaller than the rounding in the NAV is held until it shows (series_copy); a
           fund whose page pairs an old figure with a new NAV is told and not read from it (copy_sound), nor is
           one whose figure is a whole fund's and not the listed class's (copy_same: told by ETF Global while it
           is there, and remembered).
  fmp      FMP's shares for the fund, which it refreshes every few days: an estimate, dated when FMP changed it.

A fund is read from ONE source - the issuer's own once it reaches back 21 days, ETF Global's while it is current,
the copy when ETF Global's is not - never from two joined; a fund none covers is estimated from the last and says
so. Share splits are taken out. Windows are sums of the fund's own last 1 / 5 / 20 / 60 reported
days. Nothing is netted between funds that hold each other, and a leveraged fund's flow is its own dollars, not the
exposure it carries.
"""
from collections import Counter
from datetime import date
import heapq
import math
import re

SCHEMA = "etf-universe.v1"
VERSION = "1.3.2"
WINDOWS = (1, 5, 20, 60, 126, 252)    # sessions: a day, a week, a month, a quarter, half a year, a year (2026-12-17: 126 and 252 for the heat map)
STALE_DAYS = 6               # a fund whose newest day is older than this against the market's newest day is not ranked
SHARE_NOISE = 100            # shares: since 2026-12-14 iShares' file gives shares outstanding to fractions of a share
                             # (113400000.12, then .86); real moves are creation units of 5,000 shares and more
GAP_DAYS = 5                 # two ledger days further apart than this are not one session apart: no flow is made of them
KEEP_DAYS = 130              # days of a fund's series published
TOP_HOLDINGS, TOP_FUNDS = 100, 60
ALL_LINES = 5000              # lines of a fund kept for the holdings desk


ISSUER_WORDS = {"ishares": "iShares", "invesco": "Invesco", "proshares": "ProShares", "direxion": "Direxion", "state": "SSgA", "spdr": "SSgA", "vanguard": "Vanguard",
                "first": "First Trust", "ft": "First Trust", "global": "Global X", "schwab": "Charles Schwab", "jpmorgan": "JPMorgan", "fidelity": "Fidelity",
                "wisdomtree": "WisdomTree", "vaneck": "Van Eck", "dimensional": "Dimensional Fund Advisors", "avantis": "American Century Investments", "ark": "ARK",
                "innovator": "Innovator Capital Management", "pacer": "Pacer Financial", "franklin": "Franklin Templeton Investments", "goldman": "Goldman Sachs",
                "pgim": "PGIM Investments", "xtrackers": "DWS", "graniteshares": "GraniteShares", "roundhill": "Roundhill Investments", "amplify": "Amplify",
                "simplify": "Simplify Asset Management", "defiance": "Defiance ETFs", "calamos": "Calamos Advisors", "pimco": "PIMCO", "t.": "T. Rowe Price"}


def issuer_of(name):
    """The fund family from the first word of a fund's name, in ETF Global's spelling of the family; else None."""
    words = str(name or "").replace("\u00ae", "").split()
    return ISSUER_WORDS.get(words[0].lower()) if words else None


def days_between(a, b):
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def num(x):
    """A finite number or None: a file's 'NaN' or 'inf' is not a figure."""
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


TICKER = re.compile(r"^[A-Z0-9]{1,6}(?:[.\-/][A-Z0-9]{1,4}){0,2}$")


def id_shaped(word):
    """A word shaped like a securities identifier: nine characters ending in a digit, or twelve starting with two
    letters, with three digits or more."""
    bare = re.sub(r"[^0-9A-Za-z]", "", str(word or "")).upper()
    digits = sum(ch.isdigit() for ch in bare)
    return (len(bare) == 9 and bare[-1].isdigit() and digits >= 3) or (len(bare) == 12 and bare[:2].isalpha() and bare[-1].isdigit() and digits >= 3)


def no_ids(text):
    """A name without identifier-shaped words (a holdings file names a swap or a bond by its identifier)."""
    return " ".join(w for w in str(text or "").split() if not id_shaped(w))


def ticker_of(asset):
    """A holdings line's ticker, or None: a file's 'asset' is a ticker for a share and an identifier or a description
    for a swap, a bond or cash - those lines keep their name and carry no ticker."""
    a = str(asset or "").strip().upper()
    return a if TICKER.match(a) and not id_shaped(a) else None


def share_of(flow, assets):
    """A flow as a percent of the fund's assets before or after it, whichever is larger: money that left is held
    against what the fund had, money that came against what it has. Between -100 and 100."""
    if flow is None or not assets or assets <= 0:
        return None
    return round(100.0 * flow / max(assets, assets - flow), 3)


def series_etfg(rows):
    """{date: [flow, shares, nav]} from ETF Global's rows of one fund; of two rows for a day the later-processed wins."""
    out, proc = {}, {}
    for r in rows:
        d = str(r.get("effective_date") or "")
        f, sh, nav = num(r.get("fund_flow")), num(r.get("shares_outstanding")), num(r.get("nav"))
        if len(d) != 10 or f is None:
            continue
        p = str(r.get("processed_date") or "")
        if d not in out or p >= proc[d]:
            out[d], proc[d] = [f, sh, nav], p
    return out


def series_issuer(rows):
    """{date: [flow, shares, nav]} from a ledger's rows [date, nav, shares, net assets], newest first: the shares that
    appeared or went since the ledger's day before, at that day's NAV. The oldest day has no flow; nor has a day whose
    day before is more than GAP_DAYS back."""
    out = {}
    for i in range(len(rows) - 1):
        d, nav, sh = rows[i][0], rows[i][1], rows[i][2]
        d0, sh0 = rows[i + 1][0], rows[i + 1][2]
        if not (nav and sh and sh0) or days_between(d0, d) > GAP_DAYS or days_between(d0, d) <= 0:
            continue
        moved = sh - sh0
        if abs(moved) < SHARE_NOISE:       # under a creation unit's smallest step: the file's rounding, not shares made or redeemed
            moved = 0.0
        out[d] = [moved * nav, sh, nav]
    return out


COPY_MIN = 5                 # sessions of the issuer's net assets at FMP from which a fund is read from them when nothing better is current
NAV_STEP = 0.01              # FMP gives a fund's NAV to the cent
SOUND_MIN = 8                # rows from which a copied series can be told sound or not
SAME_NEAR = 0.20             # ETF Global's net assets of a fund and the copy's, days apart at most, are the same fund's within this
APART_OLD = 1.5              # against ETF Global's figure of weeks or months ago
APART_CAP = 1.5              # against FMP's market value of the fund, for a fund ETF Global never listed (measured 2026-11-30: DUHP 19.5bn on the page, 12.4bn there)
NEAR_DAYS = 5


def copy_fits(aum, ref, apart=APART_CAP):
    """Whether a copied net-assets figure is within `apart` times a figure it is held against, either way. With nothing
    to hold it against, it stands."""
    if not aum or not ref:
        return True
    return 1.0 / apart <= aum / ref <= apart


def copy_same(row, etfg, cap, known=None):
    """(read it?, what ETF Global says or None) for a fund's newest copied row [date, nav, shares, net assets].

    An issuer's page can give the WHOLE fund - every share class of a fund whose exchange-traded shares are one class
    of it (measured 2026-11-30: DFAC 85bn there, 49bn at ETF Global). A quotient of that is not the ETF's shares, nor
    its change the ETF's flow. So a copied figure is read only when it is the listed fund's own:
      * ETF Global has the fund on the copy's day, or within NEAR_DAYS of it: the two are within a fifth of each
        other (a day's creations and a few days' prices lie between them; a whole fund is half again as large or
        more), or not. That is a verdict, and it is kept (`known`) for the day ETF Global is gone;
      * else the verdict kept, if there is one;
      * else ETF Global's older figure, within APART_OLD times either way;
      * else (ETF Global never listed the fund) FMP's own market value of it, within APART_CAP times either way.
        FMP's shares lag by weeks, so this turns away some funds that are themselves: they stay the estimate they
        were. It is no yardstick for a fund ETF Global lists (it would have turned away 1,691 funds on 2026-11-30)."""
    day, aum = row[0], row[3]
    if etfg:
        d = day if day in etfg else max(etfg)
        ref = (etfg[d][1] or 0) * (etfg[d][2] or 0)
        if ref:
            if abs(days_between(d, day)) <= NEAR_DAYS:
                verdict = copy_fits(aum, ref, 1.0 + SAME_NEAR)
                return verdict, verdict
            if known is None:
                return copy_fits(aum, ref, APART_OLD), None
    if known is not None:
        return bool(known), None
    return copy_fits(aum, cap), None


def copy_sound(rows):
    """Whether a fund's copied rows are ONE day's figures each: None while fewer than SOUND_MIN rows tell, else True / False.

    Where an issuer's page shows yesterday's net assets beside today's NAV, their quotient moves each day by
    (yesterday's return - today's): a "flow" the market made, not an investor. A sound series has days that do not
    follow that figure (most days no shares move at all); a mixed one follows it day after day. Told on the days the
    figure is large enough to see (a tenth of a percent, and three times the rounding in the NAV): when six in ten of
    them are explained by it, the series is not sound. A fund whose NAV hardly moves cannot be told - nor much hurt."""
    days = sorted(r for r in rows or [] if r and r[1] and r[2])[-40:]
    if len(days) < SOUND_MIN:
        return None
    triples = usable = explained = 0
    for a, b, c in zip(days, days[1:], days[2:]):
        if days_between(a[0], b[0]) > GAP_DAYS or days_between(b[0], c[0]) > GAP_DAYS:
            continue
        triples += 1
        x = (b[1] / a[1] - 1.0) - (c[1] / b[1] - 1.0)
        d = c[2] / b[2] - 1.0
        if abs(x) < max(0.001, 3 * NAV_STEP / c[1]):
            continue
        usable += 1
        explained += abs(d - x) < 0.35 * abs(x)
    if triples < SOUND_MIN - 2:
        return None
    if usable < 4:
        return True
    return explained < 0.6 * usable


def series_copy(rows):
    """{date: [flow, shares, nav]} from justhodl-etf-assets' rows [date, nav, shares, net assets], newest first: the
    issuer's own net assets as FMP carries them, over a NAV given to the cent.

    Half a cent in the NAV moves the quotient by 0.005 / NAV of the fund's shares, on each of two days: a change in
    shares smaller than a cent of NAV is not told apart from no change at all. So the series holds a LEVEL of shares.
    A day moves the level, and has a flow, only when its shares stand further from the level than that band; what a
    day holds back is in the next day that passes. No day shows a flow that is only rounding, and a week's sum is right
    to the band (the error is in the two ends, it does not add up). The oldest day has no flow; nor has a day whose
    day before is more than GAP_DAYS back (the level starts again there)."""
    out, level, prev = {}, None, None
    for r in sorted(rows or []):
        d, nav, sh = r[0], r[1], r[2]
        if not (nav and sh):
            continue
        if level is None or days_between(prev, d) > GAP_DAYS:
            level, prev = sh, d
            continue
        flow = 0.0
        if abs(sh - level) > NAV_STEP / nav * sh:
            flow, level = (sh - level) * nav, sh
        out[d] = [flow, level, nav]
        prev = d
    return out


NICE = sorted({n / m for n in list(range(1, 11)) + [15, 20, 25, 30, 40, 50, 100] for m in list(range(1, 11)) + [15, 20, 25, 30, 40, 50, 100] if n != m})
ASIDE_SHARE, ASIDE_MIN_AUM = 0.6, 5e7      # a day's flow above 60% of a $50 million fund's assets, with no split, is not ranked


def repair(series):
    """(series, notes): share splits taken out of a series {date: [flow, shares, nav]}, impossible days set aside.
    A split shows as shares jumping by a ratio while NAV moves by its inverse (assets unchanged): that day's flow is
    then the shares beyond the split, at the day's NAV - not the whole jump, which a feed that multiplies the change in
    shares by NAV reports as a flow many times the fund. A day whose flow exceeds 60% of the assets the fund had the
    day before, with no split, is kept at zero and noted: it is not a reading to rank a fund on."""
    out, notes, prev = {}, [], None
    for d in sorted(series):
        f, sh, nav = series[d][0], series[d][1], series[d][2]
        if prev and sh and nav and prev[0] and prev[1]:
            r_sh, r_nav = sh / prev[0], nav / prev[1]
            if (r_sh > 1.4 or r_sh < 0.7) and abs(r_sh * r_nav - 1.0) < 0.12:
                k = min(NICE, key=lambda v: abs(v / r_sh - 1.0))
                if abs(k / r_sh - 1.0) > 0.06:
                    k = 1.0 / r_nav
                f = (sh - k * prev[0]) * nav
                notes.append([d, ("share split %g for 1 taken out" % round(k, 4)) if k >= 1 else ("reverse split 1 for %g taken out" % round(1 / k, 4))])
            elif prev[0] * prev[1] >= ASIDE_MIN_AUM and abs(f) > ASIDE_SHARE * prev[0] * prev[1]:
                notes.append([d, "a flow of %.0f%% of the fund's assets in one day: set aside" % (100.0 * abs(f) / (prev[0] * prev[1]))])
                f = 0.0
        out[d] = [f, sh, nav]
        if sh and nav:
            prev = (sh, nav)
    return out, notes


TRIP_UP, TRIP_BACK, TRIP_DAYS, TRIP_MIN_AUM = 0.25, 0.10, 10, 5e7


def round_trips(series, notes):
    """(series, notes): shares created and redeemed again within days are not money that came and left. A fund hands
    low-cost stock out through such a trade (a 'heartbeat': a bank creates shares in kind and redeems them a few days
    on), and nothing is bought or sold in the market for it. Where a fund of $50 million or more sees its shares rise
    by a quarter or more and return to within a tenth of where they started inside ten reported days, the days of the
    trip carry no flow and its last day carries what stayed: the shares beyond the start, at that day's NAV. Sums over
    the whole trip are unchanged. Not applied to a leveraged fund by the caller: its shares do swing like this."""
    days = [d for d in sorted(series) if series[d][1] and series[d][2]]
    out = {d: list(v) for d, v in series.items()}
    notes = list(notes)
    i = 0
    while i < len(days) - 2:
        base, nav0 = out[days[i]][1], out[days[i]][2]
        end, peak = None, base
        if base * nav0 >= TRIP_MIN_AUM:
            for j in range(i + 1, min(i + 1 + TRIP_DAYS, len(days))):
                sh = out[days[j]][1]
                peak = max(peak, sh)
                if peak >= base * (1.0 + TRIP_UP) and sh < peak and sh <= base * (1.0 + TRIP_BACK):
                    end = j
                    break
        if end is None:
            i += 1
            continue
        inside = set(days[i + 1:end + 1])
        for d in inside:
            out[d][0] = 0.0
        out[days[end]][0] = (out[days[end]][1] - base) * out[days[end]][2]
        notes = [n for n in notes if not (n[0] in inside and "set aside" in n[1])]
        notes.append([days[end], "%s shares created from %s and redeemed again by %s (a heartbeat trade): only what stayed is counted" % (
            _short(peak - base), days[i + 1], days[end])])
        i = end
    notes.sort(key=lambda n: n[0])
    return out, notes


def _short(v):
    return ("%.1f billion" % (v / 1e9)) if v >= 1e9 else (("%.1f million" % (v / 1e6)) if v >= 1e6 else "%d" % round(v))


def brief(notes, market_day, days=30):
    """A fund's recent notes in a few words for a table: 'Nov 20 created and redeemed again; Nov 23 a day set aside'."""
    out = []
    for d, text in (notes or [])[-3:]:
        if days_between(d, market_day) > days:
            continue
        what = "created and redeemed again" if "heartbeat" in text else ("a day set aside" if "set aside" in text else ("split taken out" if "split" in text else text[:40]))
        out.append("%s %d %s" % (("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")[int(d[5:7]) - 1], int(d[8:10]), what))
    return "; ".join(out) or None


def clean_ticker(ticker):
    """A ticker as an exchange writes it: a catalogue may print a trademark sign after one."""
    return re.sub(r"[^A-Z0-9.\-]", "", str(ticker or "").upper())


def share_class(ticker):
    """A mutual fund's share class: five letters ending in X. No exchange-traded fund carries such a ticker."""
    t = str(ticker or "")
    return len(t) == 5 and t.isalpha() and t.endswith("X")


def market_day_of(newest_days):
    """The day the universe is read for: the newest day that a tenth of the funds with a dated series (25 at least)
    have reached. One issuer's early file, dated a session that has not traded yet, does not move the day for the
    seven thousand funds beside it. `newest_days` = each fund's newest dated day."""
    counts = Counter(d for d in newest_days if d)
    if not counts:
        return ""
    need = max(25, 0.1 * sum(counts.values()))
    reached = [d for d in counts if sum(n for day, n in counts.items() if day >= d) >= need]
    return max(reached) if reached else max(counts, key=lambda d: (counts[d], d))


def choose(etfg, issuer, market_day, copy=None):
    """(series with its source on every day, source): one source a fund, never two laid together - issuers do not date
    their shares alike (some post a day's creations that day, some the day after), so two sources joined at a seam
    count a day twice or not at all. The issuer's own series when it reaches back 21 days, or when ETF Global's is not
    current; else ETF Global's while it is current; else the issuer's net assets as FMP carries them ("copy") once
    they reach back COPY_MIN sessions and are current - the series that remains when ETF Global's feed has stopped;
    else ETF Global's as it was left; else whatever the issuer, then the copy, has."""
    e_cur = bool(etfg) and days_between(max(etfg), market_day) <= STALE_DAYS
    c_cur = bool(copy) and len(copy) >= COPY_MIN and days_between(max(copy), market_day) <= STALE_DAYS
    if issuer and (len(issuer) >= 21 or not e_cur):
        pick, src = issuer, "issuer"
    elif etfg and e_cur:
        pick, src = etfg, "etfg"
    elif c_cur:
        pick, src = copy, "copy"
    elif etfg:
        pick, src = etfg, "etfg"
    elif issuer:
        pick, src = issuer, "issuer"
    elif copy:
        pick, src = copy, "copy"
    else:
        return {}, None
    return {d: v + [src] for d, v in pick.items()}, src


def read(series, market_day):
    """A fund's reading from its series: newest day, shares, NAV, net assets, the window sums, its run of days in
    one direction, and whether it is current against the market's newest day."""
    days = sorted(series)
    if not days:
        return None
    last = series[days[-1]]
    out = {"as_of": days[-1], "shares": last[1], "nav": last[2], "aum": (last[1] * last[2]) if last[1] and last[2] else None, "source": last[3], "days": len(days),
           "current": days_between(days[-1], market_day) <= STALE_DAYS}
    for n in WINDOWS:
        out["w%d" % n] = sum(series[d][0] for d in days[-n:]) if len(days) >= n else None
    run, sign = 0, 0
    for d in reversed(days):
        f = series[d][0]
        s = 1 if f > 0 else (-1 if f < 0 else 0)
        if s == 0 or (sign and s != sign):
            break
        sign = s
        run += 1
    out["run"] = run * sign
    out["sources"] = {s: sum(1 for d in days[-20:] if series[d][3] == s) for s in ("issuer", "etfg")}
    copied = sum(1 for d in days[-20:] if series[d][3] == "copy")
    if copied:
        out["sources"]["copy"] = copied
    return out


def estimate(rows, market_day):
    """A reading from FMP's ledger [date, price, shares, market value] (a row only when its shares moved, newest
    first): the shares that moved in the last 7 / 30 / 90 days at the newest price. No one-day figure: FMP's date is
    when it refreshed, not when the fund traded."""
    if not rows or not rows[0][1] or not rows[0][2]:
        return None
    px, sh = rows[0][1], rows[0][2]
    out = {"as_of": rows[0][0], "shares": sh, "nav": px, "aum": px * sh, "source": "fmp", "days": len(rows), "current": days_between(rows[0][0], market_day) <= 12,
           "w1": None, "run": 0, "sources": {"fmp": len(rows)}}
    for key, span in (("w5", 7), ("w20", 30), ("w60", 90), ("w126", 182), ("w252", 365)):
        back = next((r for r in rows if days_between(r[0], market_day) >= span), None)
        out[key] = (sh - back[2]) * px if back and len(rows) > 1 else None
    return out


def tag(profile, fmp_name, issuer_from_name):
    """A fund's classification: ETF Global's profile where there is one, else what its name says."""
    p = profile or {}
    lev = str(p.get("leverage_style") or "").lower()
    name = str(p.get("description") or fmp_name or "")
    words = name.lower()
    guess_lev = any(w in words for w in (" 2x", " 3x", "ultra", "leveraged", "inverse", " bear ", " bull ", "-1x", " 1.5x", "short "))
    return {"name": name[:90], "issuer": p.get("issuer") or issuer_from_name or "Other", "cls": p.get("asset_class") or None, "cat": p.get("category") or None,
            "focus": p.get("focus") or None, "region": p.get("region") or None, "dev": p.get("development_class") or None,
            "lev": (lev == "leveraged") if lev else guess_lev, "active": (str(p.get("management_classification") or "").lower() == "active") if p else None,
            "inception": p.get("inception_date") or None, "fee": num(p.get("net_expenses")), "kind": p.get("product_type") or "etf", "tagged": bool(p)}


def grouped(funds, key):
    """[{name, n, aum, w1, w5, w20, in5, out5, top_in, top_out}] over current funds, largest assets first. A fund with no
    reading for a window adds nothing to it."""
    out = {}
    for f in funds:
        if not f.get("current"):
            continue
        k = f.get(key) if key != "lev" else ("Leveraged and inverse" if f.get("lev") else "Unleveraged")
        if key == "active":
            k = None if f.get("active") is None else ("Active" if f["active"] else "Passive")
        if not k:
            k = "Not classified"
        g = out.setdefault(k, {"name": k, "n": 0, "aum": 0.0, "w1": 0.0, "w5": 0.0, "w20": 0.0, "w60": 0.0, "in5": 0, "out5": 0, "names": [], "read": Counter()})
        g["n"] += 1
        g["aum"] += f.get("aum") or 0.0
        for w in ("w1", "w5", "w20", "w60"):
            if f.get(w) is not None:
                g[w] += f[w]
                g["read"][w] += 1
        if (f.get("w5") or 0) > 0:
            g["in5"] += 1
        elif (f.get("w5") or 0) < 0:
            g["out5"] += 1
        g["names"].append((f.get("w5") or 0.0, f["t"]))
    rows = []
    for g in out.values():
        names = sorted(g.pop("names"))
        g["top_out"] = [t for v, t in names[:4] if v < 0]
        g["top_in"] = [t for v, t in reversed(names[-4:]) if v > 0]
        read = g.pop("read")
        g["pct5"], g["pct20"] = (share_of(g["w5"], g["aum"]) if read["w5"] else None), (share_of(g["w20"], g["aum"]) if read["w20"] else None)
        g["aum"] = round(g["aum"])
        for k in ("w1", "w5", "w20", "w60"):
            g[k] = round(g[k]) if read[k] else None              # a window no fund of the group has a reading for is not a zero
        rows.append(g)
    return sorted(rows, key=lambda g: -g["aum"])


def board(funds, key, n=60, reverse=True, keep=None):
    pool = [f for f in funds if f.get("current") and f.get(key) is not None and f.get(key) != 0 and (keep is None or keep(f))]
    return sorted(pool, key=lambda f: f[key], reverse=reverse)[:n]


MAX_LINE = 300.0                       # one line over three times the whole fund is a share count in the weight column (HEMI, Dec 31 2026: $3.0B of AutoZone a week)


class Holders:
    """Which funds hold a security, kept small: totals and the largest holders."""

    def __init__(self):
        self.n = 0
        self.shares = 0.0
        self.mv = 0.0
        self.lt = [0.0] * 6                # the fund's 1 / 5 / 20 / 60 / 126 / 252-session flow x its weight in this security
        self.top = []

    def add(self, fund, shares, weight, mv, flows, name=None):
        self.n += 1
        self.shares += shares or 0.0
        self.mv += mv or 0.0
        if flows and weight and abs(weight) <= MAX_LINE:
            for i, f in enumerate(flows):
                if f:
                    self.lt[i] += f * weight / 100.0
        item = (mv or 0.0, fund, shares, weight)
        if len(self.top) < TOP_FUNDS:
            heapq.heappush(self.top, item)
        elif item > self.top[0]:
            heapq.heapreplace(self.top, item)


US_EXCHANGES = frozenset(("nyse", "nasdaq", "nyse arca", "nyse american", "nyse mkt llc", "cboe bzx", "bats", "iex", "txe", "new york stock exchange inc."))


def par_line(row, us_price):
    """A line of FMP's holdings file that is a bond's par amount (or a like count that is not shares) beside the
    issuer's ticker: it is worth a unit less than a fifth of what the stock costs. Nothing else is told from FMP's
    file - its quantities come in other units for some funds and its price for a ticker can be an old company's."""
    q, mv = row.get("q"), row.get("mv")
    return bool(us_price and q and mv and q > 0 and mv > 0 and (mv / q) / us_price < 0.2)


def us_line(row, us_price):
    """Whether a line of a fund's own holdings IS the US-listed security its ticker names.

    An international fund prints a foreign company's home ticker (AIR is Airbus in Paris and AAR Corp in New York), a
    bond fund prints the issuer's ticker beside a par amount, and a currency forward is named like a stock (CNH).
      what the line is, where the file says so: an equity, or it is not the stock;
      where it trades, where the file says so: on a US exchange it is the stock; on another it is not - unless the
        file places the line in the United States and it is worth a share what the US security costs (a US
        exchange the file names in a way not listed here);
      where a file says where a line is placed and not where it trades (one kept before the exchange was): a
        line placed abroad is not counted - a like price does not tell an ADR from a namesake (Roche in Zurich
        is worth a share what Roper is in New York);
      where the file says nothing: only a par amount is told apart (see par_line)."""
    cls = str(row.get("cls") or "").strip().lower()
    if cls and cls != "equity":
        return False
    q, mv = row.get("q"), row.get("mv")
    ratio = (mv / q) / us_price if us_price and q and mv and q > 0 and mv > 0 else None
    near = ratio is not None and 0.9 <= ratio <= 1.1
    exch = str(row.get("exch") or "").strip().lower()
    loc = str(row.get("loc") or "").strip().lower()
    abroad = bool(loc) and loc not in ("united states", "--")
    if exch and exch != "--":
        return exch in US_EXCHANGES or (near and not abroad)
    if abroad:
        return False
    return not par_line(row, us_price)


def us_by_price(row, us_price):
    """Whether a line of a file that says nothing of where a line trades IS the US-listed security its ticker names.

    The issuers' files kept by justhodl-etf-issuers give a line's ticker, shares and worth, some its currency, none its
    exchange. A line is the US security when the file calls it an equity (or calls it nothing), does not place it
    abroad (another currency, a foreign code), and is worth a share between six tenths and five thirds of what the US
    security costs - wide, because Vanguard's file is a month-end; narrow enough that Airbus is not AAR Corp."""
    cls = str(row.get("cls") or "").strip().lower()
    if cls and cls != "equity":
        return False
    if str(row.get("loc") or "").strip():
        return False
    q, mv = row.get("q"), row.get("mv")
    if us_price and q and mv and q > 0 and mv > 0:
        return 0.6 <= (mv / q) / us_price <= 1.67
    return True


LINE_CLASSES = ("US stocks", "Foreign stocks", "Treasuries", "Agency, mortgage and asset-backed", "Municipal bonds", "Corporate and other bonds", "Cash", "Swaps, futures and options",
                "Other funds", "Not told")
_TREASURY = re.compile(r"TREASUR|\bT-?BILLS?\b|\bUST\b|US TREAS|U\.S\. TREAS|^B \d\d/\d\d/\d\d|\bTNOTE\b|\bTIPS\b|\bSTRIPS?\b", re.I)
_AGENCY = re.compile(r"\bFNMA\b|FANNIE|FREDDIE|\bFHLMC\b|\bGNMA\b|GINNIE|FEDERAL NATIONAL MORTGAGE|FEDERAL HOME LOAN|\bUMBS\b|\bFHLB\b|\bMBS\b|\bCMBS\b|\bABS\b|\bCMO\b|MORTGAGE|AGENCY|ASSET[- ]BACKED|\bCLO\b", re.I)
_CASH = re.compile(r"^CASH\b|\bCASH\b.*(COLLATERAL|EQUIVALENT|AND/OR)|PAYABLE|RECEIVABLE|MONEY MARKET|MMKT|LIQUIDITY (FUND|RATE)|^US DOLLARS?$|^U\.?S\.? DOLLAR|^USD( CASH)?$|GOVT? MONEY"
                   r"|OBLIGATIONS FUND|^NET OTHER ASSETS|OTHER ASSETS (AND|LESS) LIABILITIES|^DERIVATIVES? COLLATERAL|^CASH COLLATERAL", re.I)
_DERIV = re.compile(r"\bSWAPS?\b|\bFUTURES?\b|\bFUT\b|\bFORWARDS?\b|\bFX\b|\bOPTIONS?\b|\b\d{1,2}/\d{1,2}/\d{2,4}\s+\$?[\d.,]+\s*[CP]\b|\b(CALL|PUT)\b.*\d", re.I)
_BOND = re.compile(r"\d(\.\d+)?\s?%|\b\d{1,2}/\d{1,2}/\d{2,4}\b|\b20[2-9]\d\b|\bNOTES?\b|\bBONDS?\b|\b144A\b|\bSR\b|\bDEBENTURE|\bPERP\b|\bFRN\b", re.I)


def line_class(row, is_us, ticker_is_fund=False, muni=False):
    """One of LINE_CLASSES for a fund's line: what its file says it is (cls, sub, sector) where it says so, else what
    the line's own words say. is_us: the line is the US-listed security its ticker names. muni: the fund is a
    municipal-bond fund (a file names a municipal bond by its issuer and purpose, not by the word)."""
    cls = str(row.get("cls") or "").strip().lower()
    name = str(row.get("n") or "")
    told = " ".join(str(row.get(k) or "") for k in ("sub", "sector"))
    if cls in ("cash", "money market", "cash and/or derivatives", "cash collateral and margins") or (not cls and _CASH.search(name)):
        return "Cash"
    if cls in ("swaps", "futures", "options", "fx", "forwards", "derivatives") or (cls != "equity" and not is_us and _DERIV.search(name)):
        return "Swaps, futures and options"
    if cls == "funds":
        return "Other funds"
    bond = cls in ("fixed income", "bond", "bonds") or (not cls and not is_us and (_TREASURY.search(name) or row.get("mat") or row.get("cpn") is not None or _BOND.search(name)))
    if bond:
        if _TREASURY.search(told) or _TREASURY.search(name):
            return "Treasuries"
        if _AGENCY.search(told) or _AGENCY.search(name):
            return "Agency, mortgage and asset-backed"
        return "Municipal bonds" if muni else "Corporate and other bonds"
    if is_us:
        return "Other funds" if ticker_is_fund else "US stocks"
    if cls == "equity" or (row.get("t") and not cls):
        return "Foreign stocks"
    return "Not told"


def class_dollars(rows, assets):
    """{class: dollars} of a fund's lines (each row carries its class under 'c'): a line's worth, or its weight of the fund's assets."""
    out = {}
    for r in rows:
        usd = r.get("mv")
        if usd is None and r.get("w") is not None and assets:
            usd = r["w"] / 100.0 * assets
        if usd:
            out[r["c"]] = out.get(r["c"], 0.0) + usd
    return out


def shown(row):
    """(ticker, name) as a fund's line is published: the ticker only when the line is the US-listed security it names,
    so that a line opened from a fund's holdings never opens a namesake; otherwise the file's ticker follows the name."""
    t, n = row.get("t"), row.get("n")
    if row.get("us", True) or not t:
        return t, n
    return None, ("%s (%s)" % (n, t)) if n else t


def held_assets(aum, rows):
    """What a fund's own holdings are worth, when they are whole (weights adding to about 100) and the market value FMP's
    file gives the fund is more than three times that: the file's figure is then not this fund's assets (a fund new to
    the file can carry a share count that is not its own). None when the file's figure stands."""
    weight = sum(r.get("w") or 0.0 for r in rows)
    worth = sum(r.get("mv") or 0.0 for r in rows if (r.get("mv") or 0.0) > 0)
    if not aum or not 90.0 <= weight <= 110.0 or worth <= 0 or aum <= 3.0 * worth:
        return None
    return worth


def top_rows(rows, n=TOP_HOLDINGS):
    """A fund's largest holdings [ticker, name, weight %, shares, market value], largest weight first."""
    return [[*shown(r), r.get("w"), r.get("q"), r.get("mv")] for r in heapq.nlargest(n, rows, key=lambda r: (r.get("w") or 0.0, r.get("mv") or 0.0))]


def all_rows(rows, cap=ALL_LINES):
    """Every line of a fund [ticker, name, weight %, shares, market value, what the line is, 1 if the US security its
    ticker names, the key changes() compares two publications by], largest weight first, at most cap lines (a bond fund's tail of thousands of small lines is cut)."""
    def r6(x):
        return None if x is None else (round(x, 6) if abs(x) < 1e6 else round(x))
    out = heapq.nlargest(cap, rows, key=lambda r: (r.get("w") or 0.0, r.get("mv") or 0.0)) if len(rows) > cap else sorted(rows, key=lambda r: -(r.get("w") or 0.0))
    return [[*shown(r), r6(r.get("w")), r6(r.get("q")), r6(r.get("mv")), r.get("c"), 1 if r.get("us", True) and r.get("t") else 0, str(r.get("t") or r.get("n"))] for r in out]


def share_class_part(doc, assets):
    """The part of a whole fund's portfolio that is the ETF's own, 0 < part <= 1, or 1.0: an issuer whose ETF is one share
    class of a fund (Vanguard) publishes the whole fund's shares and dollars; a line's weight is the same in every class."""
    worth = doc.get("worth") or 0.0
    if doc.get("scope") and assets and worth > 0 and assets < worth:
        return assets / worth
    return 1.0


def changes(rows, prev):
    """What moved between two publications of a fund's holdings: [ticker or name, shares now, shares before, change]
    for the lines whose quantity changed, largest move in shares x price first where a price is known."""
    if not prev or not prev.get("q"):
        return None
    before = prev["q"]
    seen, out = set(), []
    names = Counter(str(r.get("t") or r.get("n")) for r in rows)
    for r in rows:
        k = str(r.get("t") or r.get("n"))
        seen.add(k)
        if names[k] > 1:                     # a bond fund's many lines under one name ("United States Treasury Note/Bond") cannot be told apart: not compared
            continue
        q0 = (before.get(k) or [None])[0]
        q1 = r.get("q")
        if q1 is None or (q0 is not None and abs(q1 - q0) <= max(1e-9, 1e-6 * abs(q0))):
            continue
        d = q1 - (q0 or 0.0)
        usd = d * r["px"] if r.get("px") else (d / q1 * r["mv"] if r.get("mv") and q1 else None)
        out.append([*shown(r), q1, q0, d, usd, "new" if q0 is None else ("added" if d > 0 else "cut")])
    for k, v in before.items():
        if k not in seen and v and v[0]:
            out.append([None, k, 0.0, v[0], -v[0], None, "closed"])
    out.sort(key=lambda x: -abs(x[5] if x[5] is not None else 0.0))
    return {"since": prev.get("as_of"), "lines": out[:60], "n": len(out)}
