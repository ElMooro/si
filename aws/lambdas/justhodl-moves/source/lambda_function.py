"""justhodl-moves 1.2.0: what moved in a way it rarely does, anywhere in the system. The first screen of the phone app.

Khalid, 2026-12-25: "I think the app should be about displaying data and moves more than tools. So like economic calendar,
treasury auctions, repo markets , news. Unusual activity anywhere in the system."

One rule for all kinds (mv_core.py): a move is measured against every other move of the same length in that measure's own record,
and shown when it is rarer than a bar set per kind (mv_list.py). Each card carries how many readings that rests on, the last time
it moved as much, and what the S&P 500 did in the month after moves like it, beside any month. That is history, not a forecast:
the word "pattern" is used only when 20 or more separate cases differ clearly from any month, in the early and the late half.

Reads what the system already keeps, once a day: the private price banks of the risk and asset performance engines (FMP daily
closes and volume), FRED through the data proxy, Treasury's own auction results (FiscalData, no key), the owner's release record
(surprise-index), the fund issuers' share counts (etf-universe), and the auction, repo and Fed desks. Writes data/moves.json and
data/moves/money.json (the Money screen: mv_money.py). Since 1.1.0 also data/moves/board.json with board-history.json (the key numbers:
mv_board.py) and data/moves/maps.json (the heat maps: mv_maps.py), from documents other engines have written the same day. Since 1.2.0 (Khalid, 2027-01-01) the Markets screen's files: world.json (mv_world),
assets.json and fall.json (mv_assets), credit.json with one small file per index (mv_credit), inflows.json and managers.json (mv_inflows), stocks.json, funds.json and economies.json (mv_stocks). No paid source, no AI, no signal logged.
"""
from __future__ import annotations
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
import gzip
import json
import os
import re
import time
import urllib.parse
import urllib.request

import mv_assets as A
import mv_board as B
import mv_core as C
import mv_credit as K
import mv_inflows as I
import mv_stocks as S
import mv_list as L
import mv_maps as H
import mv_money as Y
import mv_rolled as O
import mv_world as W
import mv_yields as T

ENGINE, VERSION = "justhodl-moves", "1.5.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT, MONEY = "data/moves.json", "data/moves/money.json"
BOARD, LONG, MAPS = "data/moves/board.json", "data/moves/board-history.json", "data/moves/maps.json"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
RISK, AP, TR = "risk-engine-bank/v1/%s.json.gz", "asset-performance-bank/v2/%s.json.gz", "asset-returns-bank/%s.json.gz"
TREASURY = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query"
SHOW_DAYS = 10                                 # sessions shown
UA = "JustHodl-Moves/1.0"


def http_json(url, timeout=60, tries=3):
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip"}), timeout=timeout) as r:
                b = r.read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception:  # noqa: BLE001
            if k == tries - 1:
                raise
            time.sleep(2 + 3 * k)


def read(s3, key):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001 - a missing file is a missing measure, named in the output
        return None
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def bank(s3, sym, banks=None):
    """Daily rows of one symbol, from whichever private bank reaches further on."""
    best = []
    for k in banks or (RISK, AP):
        d = read(s3, k % urllib.parse.quote(sym, safe=""))
        r = [x for x in (d or {}).get("rows") or [] if x[1]]
        if r and (not best or (r[-1][0], len(r)) > (best[-1][0], len(best))):
            best = r
    return best


def fred(sid):
    d = http_json(PROXY + "/series?id=" + urllib.parse.quote("fred:" + sid))
    pts = d.get("obs") or d.get("points") or []
    out = []
    for p in pts:
        t, v = (p[0], p[1]) if isinstance(p, (list, tuple)) else (p.get("date") or p.get("t") or p.get("time"), p.get("value", p.get("v")))
        if isinstance(t, (int, float)):
            t = datetime.fromtimestamp(t / (1000 if t > 1e11 else 1), timezone.utc).strftime("%Y-%m-%d")
        try:
            out.append((str(t)[:10], float(v)))
        except (TypeError, ValueError):
            continue
    if not out:
        raise ValueError("no readings")
    return sorted(dict(out).items())


def expiry(d):
    """The third Friday of March, June, September and December: options and futures run out and funds rebalance, so every
    stock trades several times its usual volume. Known in advance, so it is no news."""
    y, m, x = int(d[:4]), int(d[5:7]), int(d[8:10])
    return m % 3 == 0 and 15 <= x <= 21 and date(y, m, x).weekday() == 4


def turn(d):
    """The quarter's end a day belongs to ("2026-4"), None outside. Large investors swap index funds for futures and back around the
    March, June, September and December expiry, so the biggest funds take in and lose tens of billions within days."""
    y, m, x = int(d[:4]), int(d[5:7]), int(d[8:10])
    return f"{y}-{m // 3}" if m % 3 == 0 and x >= 10 else (f"{y}-{(m - 1) // 3}" if m > 1 else f"{y - 1}-4") if m % 3 == 1 and x <= 7 else None


def passing(week, daily):
    """Days whose weekly fund flow is money passing through: it mostly gives back the four weeks before, or it comes at a quarter's
    end and is not half as large again as what the same fund did at the quarter ends before (or there is none to compare with)."""
    out, most = set(), {}
    for d, x in week:
        if turn(d):
            most[turn(d)] = max(most.get(turn(d), 0), abs(x))
    at = {r[0]: i for i, r in enumerate(daily)}
    for d, x in week:
        i, q = at[d], turn(d)
        now, before = sum(r[1] for r in daily[max(0, i - 4):i + 1]), sum(r[1] for r in daily[max(0, i - 24):max(0, i - 4)])
        past = max((v for k, v in most.items() if q and k < q), default=0)
        if (now + before) * (1 if now > 0 else -1) < abs(now) / 2 or (q and abs(x) < 1.5 * past) or (q and not past):
            out.add(d)
    return out


def auctions():
    q = urllib.parse.urlencode({"fields": "auction_date,security_type,security_term,original_security_term,reopening,inflation_index_security,floating_rate,bid_to_cover_ratio,primary_dealer_accepted,indirect_bidder_accepted,comp_accepted,total_accepted,total_tendered,offering_amt,soma_accepted,high_yield,high_investment_rate",
                                "filter": "auction_date:gte:1996-01-01", "sort": "auction_date", "page[size]": 10000, "page[number]": 1})
    d = http_json(TREASURY + "?" + q, timeout=90)
    more = [] if int((d.get("meta") or {}).get("total-pages") or 1) < 2 else http_json(TREASURY + "?" + q.replace("page%5Bnumber%5D=1", "page%5Bnumber%5D=2"), timeout=90)["data"]
    return d["data"] + more


def par(kind, log=print):
    """The Treasury's own yields of this year and the last: out in the evening, a working day before FRED has them."""
    names, out = ({m[0]: m[3] for m in T.REAL} if "real" in kind else {m[0]: m[3] for m in T.MAT}), {}
    for y in (date.today().year - 1, date.today().year):
        u = f"https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/{y}/all?type={kind}&field_tdr_date_value={y}&page&_format=csv"
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=40) as r:
                for k, d in T.table(r.read().decode("utf-8", "replace"), names).items():
                    out.setdefault(k, {}).update(d)
        except Exception as e:  # noqa: BLE001 - FRED still has all but the newest day
            log(f"{kind} {y}: {type(e).__name__}")
    return out


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


SAME = "2001-03-01"                                              # from here the published ratio is the one cover() gives, to the cent (ops 17923)


def cover(r):
    """Bids for each dollar offered, from the Treasury's totals, leaving out what the Fed took on top of the sale. The data set has no ratio before
    late 1999 and another measure (competitive bids only) until early 2001, so the early years are worked out the way the later ones are published."""
    bid, sold, offer = num(r.get("total_tendered")), num(r.get("total_accepted")), num(r.get("offering_amt"))
    return round((bid - max(0, sold - offer)) / offer, 2) if bid and sold and offer else None


def sales(rows):
    """{maturity: {day: what was sold}}, ordinary bills, notes and bonds. Reopened sales belong to the maturity the note was first sold with."""
    by = {}
    for r in rows:
        if r.get("inflation_index_security") == "Yes" or r.get("floating_rate") == "Yes" or r.get("security_type") not in ("Bill", "Note", "Bond"):
            continue
        term = (r.get("security_term") if r["security_type"] == "Bill" else r.get("original_security_term")) or ""
        if not re.fullmatch(r"(4|6|8|13|17|26|52)-Week|(2|3|5|7|10|20|30)-Year", term):
            continue
        sold = num(r.get("comp_accepted")) or num(r.get("total_accepted"))
        pd = num(r.get("primary_dealer_accepted"))
        ind, y = num(r.get("indirect_bidder_accepted")), num(r.get("high_yield")) or num(r.get("high_investment_rate"))
        btc = cover(r) if r["auction_date"] < SAME else num(r.get("bid_to_cover_ratio"))               # announced but not sold yet has none
        if btc:
            by.setdefault(term, {})[r["auction_date"]] = {"btc": btc, "pd": 100 * pd / sold if pd is not None and sold else None, "ind": 100 * ind / sold if ind is not None and sold else None, "size": num(r.get("total_accepted")), "y": y}
    return by


def desk_rows(desk):
    """The auction desk's own sales in the same shape: it reads the Treasury's results the day they come out, while the
    open data set stopped filling in results after October 15, 2026."""
    yn = {True: "Yes"}
    return [{"auction_date": a.get("auction_date"), "security_type": a.get("type"), "security_term": a.get("term"), "original_security_term": a.get("original_term"), "inflation_index_security": yn.get(a.get("tips"), "No"),
             "floating_rate": yn.get(a.get("floating_rate"), "No"), "bid_to_cover_ratio": a.get("btc"), "primary_dealer_accepted": a.get("pd"), "indirect_bidder_accepted": a.get("indirect"), "comp_accepted": a.get("competitive_accepted"),
             "total_accepted": a.get("total_accepted"), "soma_accepted": a.get("soma"), "high_yield": a.get("high_yield")} for a in (desk or {}).get("auctions") or [] if a.get("auction_date")]


def stale(rows, today):
    """True when a measure should have had a newer reading by now: four of its own steps and ten days without one."""
    if len(rows) < 30:
        return False
    a, z = date.fromisoformat(rows[-30][0]), date.fromisoformat(rows[-1][0])
    return (date.fromisoformat(today) - z).days > 4 * (z - a).days / 29 + 10


def auction_measures(by):
    """Per maturity: bids for each dollar sold, and the part dealers were left with, each against the twelve sales before it."""
    out = []
    for term, days in by.items():
        l = sorted(days.items())
        for key, what, unit in (("btc", "bids per dollar sold", "x"), ("pd", "left with the dealers", "%")):
            v = [(d, x[key]) for d, x in l if x[key]]
            rows_ = [(v[i][0], v[i][1] - C.median([y for _, y in v[i - 12:i]])) for i in range(12, len(v))]
            if len(rows_) >= 40:
                out.append({"id": f"auc:{term}:{key}", "term": term, "key": key, "what": what, "unit": unit, "rows": rows_, "raw": dict(v), "size": {d: x["size"] for d, x in l}})
    return out


def release_measures(past):
    out = []
    for name, rows in (past or {}).items():
        if re.search(r"Auction|Speech|Mortgage Rate|Baker Hughes|Redbook", name):
            continue
        r = [(datetime.fromtimestamp(x[0] / (1000 if x[0] > 1e11 else 1), timezone.utc).strftime("%Y-%m-%d") if isinstance(x[0], (int, float)) else str(x[0])[:10], x[1], x[2]) for x in rows if len(x) > 2 and x[1] is not None and x[2] is not None]
        if len(r) >= 40:
            out.append({"id": "rel:" + name, "name": name, "rows": [(d, round(a - e, 6)) for d, a, e in r], "raw": {d: (a, e) for d, a, e in r}})
    return out


def card(m, **k):
    """What the phone needs, no more."""
    out = {"id": m["id"], "grp": m["grp"], "name": m["name"], "day": m["day"], "span": m["span"], "x": None if m["span"] == "record" and m["grp"] == "Markets" else round(m["x"], 4), "v": m["v"], "up": m["up"], "unit": m.get("unit", "%"), "one_in": round(m["one_in"]), "n": m["n"], "last": m["last"], "from": m["from"][:4], "spark": m["spark"], "after": m["after"]}
    if m["grp"] in ("Markets", "Stocks", "Volume"):          # priced by a paid source: the shape of the line leaves the engine, the prices do not
        out.pop("v")
        z = next((x for x in m["spark"] if x), None)
        out["spark"] = [round(100 * x / z, 2) if x is not None else None for x in m["spark"]] if z else []
    for f in ("sym", "tone", "note", "est"):
        if m.get(f) is not None:
            out[f] = m[f]
    return out


def build(src, log=print):
    """src: everything read (see collect). Pure from here on."""
    spx = src["markets"]["^GSPC"]
    after = C.After(spx)
    days = [r[0] for r in spx][-SHOW_DAYS:]
    span, moves, seen = [days[0]], [], 0

    def add(spec, rows, skip=(), **meta):
        nonlocal seen
        if not rows:
            return
        seen += 1
        rec = C.records(spec, rows, span[0], after, spec["year"]) if spec.get("year") else []
        for m in C.find(spec, rows, span, after) + rec:
            if m["day"] in skip:
                continue
            moves.append({**m, **{k: (v(m) if callable(v) else v) for k, v in meta.items()}})
    for sym, chart, name in L.MARKETS:
        add({"id": "mkt:" + sym, "kind": "pct", "horizons": L.D, "bar": L.BAR["Markets"], "least": 750, "year": 252}, src["markets"].get(sym), grp="Markets", name=name, sym=chart, tone=lambda m: 1 if m["up"] else -1)
    for sym, rows in src["stocks"].items():
        add({"id": "stk:" + sym, "kind": "pct", "horizons": L.D, "bar": L.BAR["Stocks"], "least": 750, "floor": 6}, [(r[0], r[1]) for r in rows], grp="Stocks", name=sym, sym=sym, tone=lambda m: 1 if m["up"] else -1)
        vol = [(r[0], r[2]) for r in rows if len(r) > 2 and r[2] and not expiry(r[0])]
        if len(vol) > 800:
            # Shares changing hands against the middle of the 50 sessions before
            ratio = [(vol[i][0], vol[i][1] / (C.median([x[1] for x in vol[i - 50:i]]) or 1)) for i in ([*range(50, len(vol) - SHOW_DAYS - 5, 3), *range(max(50, len(vol) - SHOW_DAYS - 5), len(vol))])]
            chg = {rows[i][0]: (rows[i][1] / rows[i - 1][1] - 1) * 100 for i in range(max(1, len(rows) - 15), len(rows))}
            add({"id": "vol:" + sym, "kind": "level", "horizons": [(0, "volume")], "bar": L.BAR["Volume"] / 3, "least": 250, "mid": 1.0, "floor": 3}, ratio, grp="Volume", name=sym, sym=sym, unit="x", note=lambda m, c=chg: round(c.get(m["day"], 0), 2))
    for sid, name, grp, kind, spans, k, unit, floor in L.FRED:
        rows = [(d, round(v * k, 4)) for d, v in src["fred"].get(sid) or []]
        bad = sid in L.RISES_ARE_BAD
        add({"id": "fred:" + sid, "kind": kind, "horizons": spans, "bar": L.BAR[grp], "least": 200, "floor": floor, "year": 52 if spans is L.W else 252}, rows, grp=grp, name=name, sym="fred:" + sid, unit=unit, tone=None if grp in L.NO_SIDE else (lambda m, b=bad: (-1 if m["up"] else 1) if b else (1 if m["up"] else -1)))
    add({"id": "nyfed:fails", "kind": "pct", "horizons": L.W, "bar": L.BAR["Fed"], "least": 200, "floor": 25, "year": 52}, src.get("fails"), grp="Repo", name="Treasury deliveries that failed", unit="%")
    for a in src["auctions"]:
        add({"id": a["id"], "kind": "level", "horizons": [(0, "auction")], "bar": L.BAR["Auctions"], "least": 40}, a["rows"], grp="Auctions", name=a["term"] + (" bill" if "Week" in a["term"] else " bond" if a["term"] in ("20-Year", "30-Year") else " note") + " auction", unit=a["unit"], note=lambda m, q=a: {"what": q["what"], "got": round(q["raw"][m["day"]], 2), "usual": round(q["raw"][m["day"]] - m["x"], 2), "size": q["size"].get(m["day"])},
            tone=lambda m, q=a: (1 if m["up"] else -1) * (1 if q["key"] == "btc" else -1))
    for a in src["releases"]:
        add({"id": a["id"], "kind": "level", "horizons": [(0, "release")], "bar": L.BAR["Releases"], "least": 40}, a["rows"], grp="Releases", name=a["name"], unit="", est=lambda m, q=a: q["raw"][m["day"]])
    for f in src["funds"]:
        add({"id": "flow:" + f["t"], "kind": "level", "horizons": [(0, "week")], "bar": L.BAR["Flows"], "least": 100, "floor": 3.0}, f["rows"], f.get("skip") or (), grp="Flows", name=f["name"], sym=f["t"], unit="% of the fund", note=lambda m, q=f: q["usd"].get(m["day"]))
    got = C.thin(moves, L.MOST)
    got.sort(key=lambda m: (m["day"], C.score(m)), reverse=True)
    log(f"{seen} measures, {len(moves)} rare readings, {len(got)} cards")
    return {"engine": ENGINE, "version": VERSION, "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "as_of": days[-1], "days": days[::-1], "watched": seen, "bars": L.BAR, "usual": usual(src),
            "how": "Each move is compared with every other move of the same length in that measure's own record. One in 200 means one day in 200 moved as much, that way.", "missing": src.get("missing") or [], "moves": [card(m) for m in got]}


def usual(src):
    """What an ordinary day is for each market: the spread of its daily moves over the last year, and its last session's move.
    The app holds the live price against it. The 10-year yield is in points, all others in per cent."""
    out = []
    for sym, chart, name in L.MARKETS + [("DGS10", "^TNX", "10-year yield")]:
        v = [r[1] for r in ((src["fred"] if sym == "DGS10" else src["markets"]).get(sym) or [])[-253:]]
        d = [b - a if sym == "DGS10" else (b / a - 1) * 100 for a, b in zip(v, v[1:]) if a]
        if len(d) > 120:
            m = sum(d) / len(d)
            out.append({"sym": chart, "name": name, "sd": round((sum((x - m) ** 2 for x in d) / (len(d) - 1)) ** 0.5, 4), "chg": round(d[-1], 4)})
    return out


def collect(s3, log=print):
    miss = []

    def safe(name, f, dflt):
        try:
            return f()
        except Exception as e:  # noqa: BLE001 - one source that fails leaves the rest standing, and is named
            log(f"{name}: {type(e).__name__} {str(e)[:120]}")
            miss.append(name)
            return dflt
    with ThreadPoolExecutor(24) as ex:
        tiles = [t["t"] for t in (read(s3, "data/market-map.json") or {}).get("tiles") or []]
        mk = {m[0]: ex.submit(bank, s3, m[0]) for m in L.MARKETS}
        st = {t: ex.submit(lambda t=t: [r for r in (read(s3, RISK % urllib.parse.quote(t.replace(".", "-"), safe="")) or {}).get("rows") or [] if r[1]]) for t in tiles}
        fu = {t: ex.submit(read, s3, f"data/etf-universe/f/{t}.json") for t in L.FUNDS}
        au = ex.submit(safe, "Treasury auctions", auctions, [])
        desk, buyers = ex.submit(read, s3, "data/auction-desk.json"), ex.submit(read, s3, "data/treasury-buyers.json")
        fails = ex.submit(read, s3, "data/repo-history/NYPD-PD_AFtD_T-A.json")
        own = [ex.submit(par, k) for k in ("daily_treasury_yield_curve", "daily_treasury_real_yield_curve")]
        vix = ex.submit(bank, s3, "^VIX", (RISK, AP, TR))
        pa = ex.submit(safe, "releases", lambda: read(s3, "release-history/us.json.gz"), {})
        markets = {k: [(r[0], r[1]) for r in f.result()] for k, f in mk.items()}
        stocks = {k: f.result() for k, f in st.items()}
        funds = [f.result() for f in fu.values()]
    with ThreadPoolExecutor(5) as ex:
        ids = list(dict.fromkeys([x[0] for x in L.FRED] + ["DFEDTARL", "DFEDTARU"] + B.FRED_MORE))
        fr = dict(zip(ids, ex.map(lambda x: safe("fred:" + x, lambda: fred(x), []), ids)))
    own = [f.result() for f in own]
    log(f"newer than FRED: {T.fresher(fr, *own, [(r[0], r[1]) for r in vix.result()])}")
    dk, fa = desk.result() or {}, fails.result() or {}
    by = safe("Treasury sales", lambda: sales(au.result() + desk_rows(dk)), {})
    rolled = safe("what the Fed took at auctions", lambda: O.build(au.result() + desk_rows(dk), (dk.get("buybacks") or {}).get("operations")), None)
    up = [{"d": a["auction_date"], "t": a["term"], "size": round((a.get("offering") or 0) / 1e9), "kind": a.get("instrument_kind")} for a in (dk.get("calendar") or {}).get("auctions") or []]
    bb = [{"d": o["operation_date"], "bn": round((o.get("accepted") or 0) / 1e9, 2), "offered": round((o.get("offered") or 0) / 1e9, 1), "what": o.get("maturity_bucket"), "kind": o.get("security_type")} for o in ((dk.get("buybacks") or {}).get("operations") or [])[:16]]
    fd = sorted(zip(fa.get("dates") or fa.get("d") or [], fa.get("values") or fa.get("v") or []))
    fl = []
    for d in funds:
        s = [r for r in (d or {}).get("series") or [] if r[1] is not None and r[2] and r[3]]
        week = [(s[i][0], sum(x[1] for x in s[i - 4:i + 1]), s[i][2] * s[i][3]) for i in range(4, len(s))]
        if week:
            fl.append({"t": d["t"], "name": d["name"], "rows": [(a, 100 * f / z) for a, f, z in week], "usd": {a: round(f / 1e6) for a, f, z in week}, "skip": passing([(a, 100 * f / z) for a, f, z in week], s)})
    now = markets["^GSPC"][-1][0] if markets.get("^GSPC") else date.today().isoformat()
    late = [k for k, v in [*markets.items(), *fr.items(), *((f["t"], f["rows"]) for f in fl), ("deliveries that failed", fd), ("Treasury auctions", [(d,) for d in sorted({d for t in by.values() for d in t})])] if v and stale(v, now)]
    miss += [f"{k} is late" for k in late] + [k for k, v in markets.items() if not v] + ([f"{sum(not v for v in stocks.values())} stocks without a record"] if any(not v for v in stocks.values()) else [])
    return {"markets": markets, "stocks": {k: v for k, v in stocks.items() if v}, "fred": fr, "own": own, "auctions": auction_measures(by), "sales": by, "upcoming": up, "buybacks": bb, "buyers": buyers.result(), "fails": [(d, v) for d, v in fd if v is not None], "releases": release_measures(pa.result()), "funds": fl, "rolled": rolled, "missing": miss}


def screens(s3, fred_series, log=print):
    """The key numbers and the heat maps, from documents that stand in the bucket already."""
    keys = {**{"b:" + k: v for k, v in B.DOCS.items()}, **{"m:" + k: v for k, v in H.DOCS.items()}}
    with ThreadPoolExecutor(8) as ex:
        got = dict(zip(keys, ex.map(lambda k: read(s3, k), keys.values())))
    head = {"engine": ENGINE, "version": VERSION, "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    board, long = B.build(fred_series, {k[2:]: v for k, v in got.items() if k[0] == "b"}, date.today().isoformat())
    maps = H.build({k[2:]: v for k, v in got.items() if k[0] == "m"})
    log(f"board {len(board['rows'])} rows, without {board['missing']}; maps {list(maps['maps'])}, without {maps['missing']}")
    return {**head, **board}, {**head, **long}, {**head, **maps}


def quiet(f, *a):
    try:
        return f(*a)
    except Exception as e:  # noqa: BLE001
        print(f"{a}: {type(e).__name__}")
        return None


def markets(s3, log=print, own=None):
    """The Markets screen: {file under data/moves/: document}. One part that can't be made leaves its last file standing, and is named."""
    head = {"engine": ENGINE, "version": VERSION, "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    keys = {"world": W.DOC, "credit": K.DOC, **{"a:" + k: v for k, v in A.DOCS.items()}, **{"i:" + k: v for k, v in I.DOCS.items()}, **{"s:" + k: v for k, v in S.DOCS.items()}}
    with ThreadPoolExecutor(12) as ex:
        got = dict(zip(keys, ex.map(lambda k: read(s3, k), keys.values())))
        # funds from the bank that counts their dividends, everything else and the index from the bank of closes
        line = lambda s: (((read(s3, TR % urllib.parse.quote(s, safe="")) or {}).get("rows") if s.isalpha() and len(s) < 6 else None) or (read(s3, AP % urllib.parse.quote(s, safe="")) or {}).get("rows") or [])          # noqa: E731
        rows = dict(zip(["^GSPC"] + A.WANTED, ex.map(line, ["^GSPC"] + A.WANTED)))
    part = lambda p: {k[2:]: v for k, v in got.items() if k.startswith(p)}                          # noqa: E731
    out, miss = {}, []

    def put(name, f):
        try:
            d = f()
        except Exception as e:  # noqa: BLE001
            log(f"{name}: {type(e).__name__} {str(e)[:160]}")
            d = None
        if d:
            out[name] = {**head, **d}
        else:
            miss.append(name)
    put("world", lambda: W.build(got["world"]))
    put("assets", lambda: A.assets(part("a:"), rows))
    put("fall", lambda: A.hide(part("a:")))
    put("stocks", lambda: S.stocks(part("s:")))
    put("funds", lambda: S.funds(part("s:")))
    put("economies", lambda: S.economies(part("s:")))
    def yields():
        with ThreadPoolExecutor(6) as ex:
            f = dict(zip(T.FRED, ex.map(lambda x: quiet(fred, x), T.FRED)))
        return T.build(f, *(own or [par("daily_treasury_yield_curve"), par("daily_treasury_real_yield_curve")]))
    put("yields", yields)
    flows = I.build(part("i:")) if any(part("i:").values()) else ({}, None)
    put("inflows", lambda: flows[0] if len(flows[0]) > 4 else None)
    put("managers", lambda: flows[1])
    index, each = K.build(got["credit"]) if got["credit"] else (None, {})
    put("credit", lambda: index)
    for k, d in each.items():
        out["credit/" + k] = d
    log(f"markets: {len(out)} files, without {miss}; {len((out.get('assets') or {}).get('rows') or [])} assets, {len((out.get('world') or {}).get('rows') or [])} countries; in and out without {flows[0].get('missing')}")
    return out, miss


def lambda_handler(event=None, context=None):
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", config=Config(max_pool_connections=32))
    t = time.time()
    src = collect(s3)
    doc, money = build(src), {"engine": ENGINE, "version": VERSION, "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), **Y.build(src)}
    if not doc["moves"] and doc["watched"] < 300:
        raise RuntimeError("too little was read to say anything; the last file stays")
    try:
        board, long, maps = screens(s3, src["fred"])
    except Exception as e:  # noqa: BLE001 - the moves do not wait for these: the last files stay, and the log says why
        print(f"screens: {type(e).__name__} {str(e)[:200]}")
        doc["missing"].append("key numbers and maps")
        board = long = maps = None
    try:
        more, miss = markets(s3, own=src.get("own"))
    except Exception as e:  # noqa: BLE001
        print(f"markets: {type(e).__name__} {str(e)[:200]}")
        more, miss = {}, ["the Markets screen"]
    if src.get("rolled"):
        more["rolled"] = {"engine": ENGINE, "version": VERSION, "generated_at": money["generated_at"], **src["rolled"]}
    doc["missing"] += [f"markets: {x}" for x in miss]
    doc["took_s"] = round(time.time() - t, 1)
    if not (event or {}).get("dry"):
        s3.put_object(Bucket=BUCKET, Key=OUT, Body=json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="max-age=300")
        s3.put_object(Bucket=BUCKET, Key=MONEY, Body=json.dumps(money, separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="max-age=300")
        for key, d, ok in ((BOARD, board, board and len(board["rows"]) >= 20), (LONG, long, board and len(board["rows"]) >= 20), (MAPS, maps, maps and len(maps["maps"]) >= 3)):
            if ok:
                s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(d, separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="max-age=300")
        with ThreadPoolExecutor(8) as ex:
            list(ex.map(lambda k: s3.put_object(Bucket=BUCKET, Key=f"data/moves/{k}.json", Body=json.dumps(more[k], separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="max-age=300"), more))
        try:                                               # the repo market and the Fed: small copies of other engines' documents, made once more in the evening
            import phone_fed
            print("the Fed's files:", phone_fed.write(s3, BUCKET, ENGINE, VERSION))
        except Exception as e:  # noqa: BLE001
            print(f"the Fed's files: {type(e).__name__}")
    print(json.dumps({"as_of": doc["as_of"], "watched": doc["watched"], "cards": len(doc["moves"]), "missing": doc["missing"], "took_s": doc["took_s"]}))
    return {"ok": True, "cards": len(doc["moves"]), "doc": doc if (event or {}).get("dry") else None, "money": money if (event or {}).get("dry") else None, **({"board": board, "long": long, "maps": maps, "more": more} if (event or {}).get("dry") else {})}
