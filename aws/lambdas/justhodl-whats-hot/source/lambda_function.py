"""justhodl-whats-hot: one daily list for the front of the desktop and phone apps.

Khalid, 2027-01-01: "In both desktop and mobile app you should highlist hottest themes, hottest etfs, hottest stocks. Etfs and stocks with
biggest inflows and outflows. Stocks and etfs and themes witn biggest mentions".

Reads (never rewrites) the documents other engines publish each morning: themes and stocks by heat (justhodl-theme-heat), money in and out of
every fund (justhodl-etf-universe), prices and size of every fund (justhodl-screen-pack), Reddit mentions (justhodl-retail-sentiment). New here:
who yesterday's headlines named, from GDELT's free files, kept in a private bank, and each count against a usual week.
Writes data/whats-hot.json and data/whats-hot/history.json. Starts nothing, logs no signal, asks no paid source.
"""
import gzip
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import wh_build as B
import wh_names as N
import wh_press as P

try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
VERSION = "1.0.0"
ENGINE = "justhodl-whats-hot"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT, HIST = "data/whats-hot.json", "data/whats-hot/history.json"
BANK = "whats-hot-bank/v1/"
EOD_ROOT = "data/warm/polygon-full/eod/"
SPAN = 7 * B.WEEKS               # days of talk read
RULES = "2027-01-01c"            # change it and every kept day is counted again
CATCH_UP = 3                     # days of headlines one run may fetch


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=32, retries={"max_attempts": 4}))


def read(c, key, default=None):
    try:
        raw = c.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        code = getattr(e, "response", {}).get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404") and default is not None:
            return default
        raise
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def keep(c, key, obj):
    c.put_object(Bucket=BUCKET, Key=BANK + key, Body=gzip.compress(json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode(), 6), ContentType="application/gzip", CacheControl="no-store")


def put(c, key, obj):
    c.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode(), ContentType="application/json", CacheControl="max-age=900")


def days_back(end, n):
    e = date.fromisoformat(end)
    return [(e - timedelta(days=n - 1 - k)).isoformat() for k in range(n)]


def press_bank(c, want, last):
    """the kept days of headlines, and the missing ones of the last ten days fetched, newest first"""
    have = {}

    def one(d):
        return d, read(c, BANK + "press/" + d + ".json.gz", {})
    with ThreadPoolExecutor(16) as pool:
        for d, doc in pool.map(one, want):
            if doc:
                have[d] = doc
    got = []
    for d in reversed(days_back(last, 10)):
        if d in have and have[d].get("files", 0) >= 80 or len(got) >= CATCH_UP:
            continue
        doc = press_fetch(d)
        if doc and doc["files"] >= 40 and doc["files"] > have.get(d, {}).get("files", 0):
            keep(c, "press/" + d + ".json.gz", doc)
            have[d] = doc
            got.append(d)
    return have, got


def press_fetch(d, workers=6):
    with ThreadPoolExecutor(workers) as pool:
        parts = list(pool.map(P.fetch, P.stamps(d)))
    n = sum(1 for p in parts if p is not None)
    return {"day": d, "files": n, "rows": P.one_day(parts)}


def reddit_bank(c, doc):
    bank = read(c, BANK + "reddit.json.gz", {"days": {}})
    at = str((doc.get("collection") or {}).get("completed_at") or "")[:10]
    d = B.reddit_day(doc)
    if d and at and at not in bank["days"]:
        bank["days"][at] = d
        keep(c, "reddit.json.gz", bank)
    out = {}
    for k, v in bank["days"].items():                                      # the list of words grows: every kept day is read by today's
        m = {t: n for t, n in v["m"].items() if t not in B.REDDIT_WORDS}
        out[k] = {"n": sum(m.values()), "m": m}
    return out


def traded(c, tickers):
    """{ticker: (dollars traded a session, oldest first, change over five sessions)} from the daily bank of every US listing"""
    import polygon_bankfirst as bankfirst
    def one(t):
        key = EOD_ROOT + "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in t)[:80] + ".json.gz"
        try:
            doc = read(c, key) or {}
            rows = [r for r in doc.get("rows") or [] if isinstance(r, list) and len(r) >= 6 and r[4]][-273:]
        except Exception:  # noqa: BLE001 - a fund the bank doesn't hold is ranked without attention, so not at all
            return t, None
        splits = [(str(d)[:10], float(f)) for d, f in doc.get("later_splits") or [] if f]
        return t, ([float(r[4]) * float(r[5] or 0) for r in rows], B.week_change([(bankfirst._row_date(r[0]).isoformat(), float(r[4])) for r in rows[-6:]], splits))
    with ThreadPoolExecutor(16) as pool:
        return {t: v for t, v in pool.map(one, tickers) if v and v[0]}


def examples(counts, days, key, n=3):
    """headlines about it: those that name few others first, then the newest, one a site"""
    pool, out, sites = [], [], set()
    for i, d in enumerate(reversed(days)):
        for site, title, url, many in (counts.get(d) or {}).get("x", {}).get(key, []):
            pool.append((min(many, 4), i, site, title, url, d))
    for _, _, site, title, url, d in sorted(pool, key=lambda z: z[:2]):
        if site not in sites and len(out) < n:
            sites.add(site)
            out.append({"d": d, "site": site, "t": title, "u": url})
    return out


def run(event=None):
    event = event or {}
    t0 = time.time()
    c = s3()
    now = datetime.now(timezone.utc)
    keys = ["data/theme-heat.json", "data/theme-heat/moves.json", "data/theme-heat/hot-stocks.json", "data/etf-universe/funds.json", "data/screen/funds.json", "data/screen/names.json", "data/retail-sentiment.json"]
    with ThreadPoolExecutor(7) as pool:
        heat, moves, hots, uni, scr, nam, reddit_doc = pool.map(lambda k: read(c, k), keys)
    try:
        twits = {B.canon(t) for t in read(c, "data/stocktwits.json").get("trending_equities") or []}
    except Exception:  # noqa: BLE001 - only a mark beside a name
        twits = set()

    # names, largest first
    names = {}
    for t, n in nam["names"]:
        names.setdefault(B.canon(t), n)
    for doc in (moves, hots):
        for t, r in doc["rows"].items():
            names.setdefault(B.canon(t), r[0])
    universe = B.dicts(uni)
    universe.sort(key=lambda f: -(f["aum"] or 0))
    fund_names = {f["t"]: f["name"] for f in universe if f["t"] not in names}
    by_fund = {f["t"]: f for f in universe}
    screen = B.dicts(scr)
    by_screen = {f["t"]: f for f in screen}
    W = heat["weights"]

    # hottest
    themes, n_themes = B.themes_hot(heat)
    B.theme_weeks(themes, moves)
    stocks = B.stocks_hot(hots)
    field = B.fund_field(screen)
    bars = traded(c, sorted({f["t"] for f in field} | {"SPY"}))
    for t, (_, w) in bars.items():                                        # the screen's week is seven days on the calendar; the stocks' is five sessions
        if t in by_screen:
            by_screen[t]["w1"] = w
    etfs, n_etfs = B.funds_hot(field, by_fund, {t: v[0] for t, v in bars.items()}, W)
    theme_name = {t["id"]: t["name"] for t in heat["themes"]}
    sp = by_screen.get("SPY") or {}
    spu = by_fund.get("SPY") or {}
    bench = {"t": "SPY", "name": "S&P 500", "d": sp.get("d1"), "w": sp.get("w1"), "m": sp.get("m1"), "q": sp.get("m3"), "y": sp.get("y1"), "flow_d": spu.get("w1"), "flow_w": spu.get("w5"), "flow_m": spu.get("w20"), "aum": spu.get("aum")}

    # money
    fund_money, left = B.fund_flows(universe, by_screen)
    rest = {r["t"] for io in ("in", "out") for r in fund_money["w"][io]} - set(bars)
    more = traded(c, sorted(rest))
    for io in ("in", "out"):
        for r in fund_money["w"][io]:
            r["chg"] = (bars.get(r["t"]) or more.get(r["t"]) or (None, None))[1]
    stock_money = B.stock_flows(moves)
    cur = [f for f in universe if f["current"]]
    cover = {"current": len(cur), "of": len(universe), "assets_share": round(100.0 * sum(f["aum"] or 0 for f in cur) / max(1.0, sum(f["aum"] or 0 for f in universe)), 1), "left_out": len(left)}

    # talk
    last = (now.date() - timedelta(days=1)).isoformat()
    press_days = days_back(last, SPAN)
    press, fetched = press_bank(c, press_days, last)
    while press_days and press_days[-1] not in press and len(press_days) > SPAN - 4:          # yesterday can't be had yet: the week ends a day earlier
        press_days = days_back((date.fromisoformat(press_days[-1]) - timedelta(days=1)).isoformat(), SPAN)
        if press_days[-1] < days_back(last, 4)[0]:
            break
    finder, fund_finder = N.Finder(names), N.Funds(fund_names)
    kept = read(c, BANK + "counts.json.gz", {"rules": None, "days": {}})
    if kept.get("rules") != RULES:
        kept = {"rules": RULES, "days": {}}
    fresh = [d for d in press if d not in kept["days"] or d in fetched]
    for d in fresh:
        kept["days"][d] = P.count(press[d]["rows"], finder, fund_finder)
    recent = set(days_back(last, 9))
    for d, v in kept["days"].items():
        if d not in recent:
            v.pop("x", None)
    counts = kept["days"]
    if fresh and not event.get("dry"):
        keep(c, "counts.json.gz", kept)
    reddit = reddit_bank(c, reddit_doc)
    r_last = max(reddit) if reddit else last
    reddit_days = days_back(r_last, SPAN)

    def sums(kind):
        return B.week_sums([counts.get(d) for d in press_days], lambda d: d[kind], lambda d: d["n"])

    def reds(pick):
        return B.week_sums([reddit.get(d) for d in reddit_days], lambda d: {k: v for k, v in d["m"].items() if pick(k)}, lambda d: d["n"])
    ps, rs = sums("s"), reds(lambda k: k in names)
    pf, rf = sums("f"), reds(lambda k: k in fund_names)
    pt = sums("t")
    week = press_days[-7:]

    def extra(kind):
        return lambda k: {"st": 1} if k in twits else {}
    chg = lambda t: (moves["rows"].get(t) or [None] * 3)[2]                                       # noqa: E731
    m_stocks = B.mention_rows(sorted(set(ps[0][-1]) | set(rs[0][-1])), lambda k: names.get(k, k), [("news", ps[0], ps[1]), ("reddit", rs[0], rs[1])], extra("s"))
    m_funds = B.mention_rows(sorted(set(pf[0][-1]) | set(rf[0][-1])), lambda k: fund_names.get(k, k), [("news", pf[0], pf[1]), ("reddit", rf[0], rf[1])], extra("f"))
    member = {i: set(B.canon(x) for x in (v.get("stocks") or []) + (v.get("funds") or [])) for i, v in (moves.get("themes") or {}).items()}
    all_red = reds(lambda k: True)[0][-1]
    m_themes = B.mention_rows(sorted(k for k in pt[0][-1] if k != "sp500" and k in theme_name), lambda k: theme_name[k], [("news", pt[0], pt[1])], lambda k: {"reddit": sum(all_red.get(x, 0) for x in member.get(k, ()))})
    spy_red = B.mention_rows(["SPY"], lambda k: "S&P 500", [("reddit", rf[0], rf[1])])
    spy_news = B.mention_rows(["sp500"], lambda k: "S&P 500", [("news", pt[0], pt[1])])
    sp_row = None
    if spy_news or spy_red:
        a, b = (spy_news or [{}])[0], (spy_red or [{}])[0]
        u = (a.get("usual") or 0) + (b.get("usual") or 0)
        n = a.get("n", 0) + b.get("n", 0)
        sp_row = {"k": "SPY", "name": "S&P 500", "n": n, "news": a.get("news", 0), "reddit": b.get("reddit", 0), "usual": round(u, 1), "x": round(n / u, 2) if u >= 2 else None, "wk": [x + y for x, y in zip(a.get("wk") or [0] * B.WEEKS, b.get("wk") or [0] * B.WEEKS)]}
    m_funds = [r for r in m_funds if r["k"] != "SPY"]
    for r in m_stocks:
        r["chg"] = chg(r["k"])
    for r in m_funds:
        r["chg"] = (bars.get(r["k"]) or (None, None))[1]
    lists = {}
    for kind, rows, pre in (("stocks", m_stocks, "s:"), ("etfs", m_funds, "f:"), ("themes", m_themes, "t:")):
        top, jump = [r for r in rows[:25] if r["n"] >= 5], B.jumping(rows)
        for r in top + jump:
            r["ex"] = examples(counts, week, pre + r["k"])
        lists[kind] = {"top": top, "jump": jump, "named": len(rows)}

    # who was on yesterday's lists
    seen = read(c, BANK + "lists.json.gz", {"days": {}})
    today = now.date().isoformat()
    before = sorted(d for d in seen["days"] if d < today)
    prev = seen["days"][before[-1]] if before else None
    for kind, rows, k in (("themes", themes, "id"), ("etfs", etfs, "t"), ("stocks", stocks, "t")):
        for i, r in enumerate(rows):
            r["rank"] = i + 1
            if prev:
                r["new"] = r[k] not in prev.get(kind, [])
    seen["days"][today] = {"themes": [r["id"] for r in themes], "etfs": [r["t"] for r in etfs], "stocks": [r["t"] for r in stocks]}

    rec = ((hots.get("record") or {}).get("hot20") or {}).get("spx", {}).get("late") or {}
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "as_of": heat.get("as_of"), "bench": bench,
           "hot": {"themes": themes, "etfs": etfs, "stocks": stocks, "of": {"themes": n_themes, "etfs": n_etfs, "stocks": hots.get("eligible")}, "weights": W},
           "flows": {"etfs": fund_money, "stocks": stock_money, "as_of": uni.get("as_of"), "stocks_as_of": moves.get("as_of"), "cover": cover},
           "mentions": {"from": week[0], "to": week[-1], "reddit_to": r_last, "sp": sp_row, **lists,
                        "days": {"news": ps[2], "reddit": rs[2]}, "headlines": ps[1][-1], "headlines_usual": round(sum(ps[1][:-1]) / max(1, sum(1 for x in ps[1][:-1] if x))), "reddit_total": rs[1][-1], "sites": len(N.OUTLETS)},
           "test": {"hot": rec.get("net_ann"), "sp": rec.get("base_ann"), "from": rec.get("from"), "to": rec.get("to"), "worst": rec.get("net_worst"), "worst_sp": rec.get("base_worst")} if rec else None,
           "sources": [{"name": "GDELT, every article it reads, free", "url": "https://www.gdeltproject.org/"}, {"name": "ApeWisdom, mentions on Reddit's stock forums", "url": "https://apewisdom.io/"},
                       {"name": "Fund issuers and ETF Global, shares created and redeemed", "url": "https://justhodl.ai/institutional-money.html?tab=flows"}, {"name": "Hottest themes, JustHodl", "url": "https://justhodl.ai/theme-heat.html"}]}
    used = sorted({r["k"] for l in lists.values() for r in l["top"] + l["jump"]})
    first = min([d for d in counts] + [d for d in reddit], default=last)
    line = days_back(max(last, r_last), (date.fromisoformat(max(last, r_last)) - date.fromisoformat(first)).days + 1)

    def series(k):
        kind = "t" if k in theme_name else ("f" if k in fund_names else "s")
        return {"news": [(counts[d][kind].get(k, 0) if d in counts else None) for d in line], "reddit": None if kind == "t" else [(reddit[d]["m"].get(k, 0) if d in reddit else None) for d in line]}
    hist = {"engine": ENGINE, "generated_at": doc["generated_at"], "days": line, "total": {"news": [counts[d]["n"] if d in counts else None for d in line], "reddit": [reddit[d]["n"] if d in reddit else None for d in line]}, "k": {k: series(k) for k in used}}
    doc["run"] = {"seconds": round(time.time() - t0, 1), "fetched": fetched, "counted": len(fresh), "press_days": len(press), "reddit_days": len(reddit)}
    if not event.get("dry"):
        put(c, OUT, doc)
        put(c, HIST, hist)
        keep(c, "lists.json.gz", {"days": {d: v for d, v in sorted(seen["days"].items())[-400:]}})
    print(json.dumps(doc["run"]))
    return doc if event.get("give") else {"ok": True, **doc["run"], "themes": len(themes), "etfs": len(etfs), "stocks": len(stocks)}


def lambda_handler(event, context):
    return run(event if isinstance(event, dict) else {})
