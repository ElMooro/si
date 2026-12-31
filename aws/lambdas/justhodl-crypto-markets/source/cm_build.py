"""cm_build 1.0.0 - funds and treasury companies, funding across exchanges, Ether and its layer 2s, mood and betting odds, yields and hacks:
the documents of the crypto desk's second set (pure, no reads).

Khalid, 2026-12-31 21:14 UTC: "The next big gap i think my system need coverage on is crypto tool"."""
import json
import re
from datetime import date, timedelta

import crypto_study as S


def num(x):
    return x if isinstance(x, (int, float)) and not isinstance(x, bool) and x == x and abs(x) < 1e30 else None


def day_before(d, n):
    return (date.fromisoformat(d) - timedelta(n)).isoformat()


# ---- funds and companies that hold coins ----
def funds_doc(days, flows, summary, gaps, treas, cot, px):
    """flows: every fund's money in and out each trading day since launch, millions of dollars"""
    out = {"as_of": None, "coins": {}}
    prem = {x["symbol"]: x.get("premium_discount_pct") for x in (gaps or {}).get("etfs") or []}
    for c, x in ((flows or {}).get("coins") or {}).items():
        names, rows = x["funds"], [r for r in x["rows"] if any(num(v) is not None for v in r[1:])]
        if not rows:
            continue
        tot = [(r[0], sum(num(v) or 0 for v in r[1:])) for r in rows]
        last = rows[-1][0]
        out["as_of"] = max(out["as_of"] or last, last)
        cum, s = [], 0.0
        for d, v in tot:
            s += v
            cum.append((d, s))
        back = lambda n: round(sum(v for _, v in tot[-n:]), 1)  # noqa: E731
        info = {f["etf"]: f for f in ((summary or {}).get("%s_etf" % c.lower()) or {}).get("funds") or []}
        fs = []
        for i, f in enumerate(names, 1):
            v = [num(r[i]) or 0 for r in rows]
            q = info.get(f) or {}
            fs.append({"t": f, "n": q.get("name") or f, "aum": q.get("aum_usd"), "d1": round(v[-1], 1), "w": round(sum(v[-5:]), 1), "m": round(sum(v[-21:]), 1), "q": round(sum(v[-63:]), 1), "y": round(sum(v[-252:]), 1), "all": round(sum(v), 1), "gap": prem.get(f)})
        fs.sort(key=lambda f: -(f["aum"] or 0))
        # tested on the calendar: money of the last ten trading days, in the top or bottom fifth of the past year
        f10 = S.fill([(tot[i][0], sum(v for _, v in tot[i - 9:i + 1])) for i in range(9, len(tot))], days)
        rk = S.rank_window(f10, 365, 120)
        i0 = days.index(tot[9][0])
        sp = days[(i0 + 120 + len(days)) // 2]
        k = c.lower()
        tests = [S.test_row("inflow", "Heavy money in", "Ten trading days of money in, in the top fifth of the past year: does the price rise next?", [None if v is None else v >= .8 for v in rk], px[c], days, sp, 1, k, i0),
                 S.test_row("outflow", "Heavy money out", "Ten trading days of money out, in the bottom fifth of the past year: does the price fall next?", [None if v is None else v <= .2 for v in rk], px[c], days, sp, -1, k, i0)]
        run = 0
        for _, v in reversed(tot):
            if v == 0 or (run and (v > 0) != (run > 0)):
                break
            run += 1 if v > 0 else -1
        w = {}
        for d, v in tot:
            a = date.fromisoformat(d)
            q = (a - timedelta(a.weekday())).isoformat()
            w[q] = w.get(q, 0) + v
        out["coins"][c] = {"funds": fs, "last": last, "d1": round(tot[-1][1], 1), "w": back(5), "m": back(21), "q": back(63), "y": back(252), "all": round(s, 1), "run": run, "aum": sum(f["aum"] or 0 for f in fs), "tests": tests,
                           "series": {"cum": {"d": [d for d, _ in cum], "v": [round(v, 1) for _, v in cum]}, "week": {"d": sorted(w), "v": [round(w[k], 1) for k in sorted(w)]}}}
    comp = []
    prices = {k: num(v.get("price_usd")) for k, v in ((treas or {}).get("coins") or {}).items()}
    for t, x in ((treas or {}).get("companies") or {}).items():
        h = {k: v for k, v in (x.get("holdings") or {}).items() if num(v)}
        if not h or not num(x.get("value_usd")):
            continue
        main = max(h, key=lambda k: h[k] * (prices.get(k) or 0))
        cost = num(x.get("cost_usd"))
        comp.append({"t": t, "n": x.get("name"), "c": x.get("country"), "coin": main, "held": round(h[main], 2), "usd": x["value_usd"], "cost": cost, "avg": round(cost / h[main], 2) if cost and len(h) == 1 else None, "gain": None if num(x.get("gain_pct")) is None or not cost else round(x["gain_pct"] / 100, 4), "share": (x.get("supply_pct") or {}).get(main)})
    comp.sort(key=lambda x: -x["usd"])
    under = [x for x in comp if x["gain"] is not None]
    out["companies"] = {"rows": comp, "n": len(comp), "under": sum(1 for x in under if x["gain"] < 0), "with_cost": len(under), "coins": {k: {"n": v.get("companies"), "held": v.get("total_holdings"), "usd": v.get("total_value_usd"), "share": v.get("market_cap_dominance_pct")} for k, v in ((treas or {}).get("coins") or {}).items()}}
    out["futures"] = {k: {"date": v.get("report_date"), "oi": v.get("open_interest"), "managers": (v.get("asset_mgr") or {}).get("net"), "managers_rank": (v.get("asset_mgr") or {}).get("net_pctile_3y"), "funds": (v.get("lev_funds") or {}).get("net"), "funds_rank": (v.get("lev_funds") or {}).get("net_pctile_3y")} for k, v in ((cot or {}).items()) if k in ("btc", "eth") and isinstance(v, dict)}
    return out


# ---- funding across exchanges ----
SHARE = re.compile(r"(?i)tokeni[sz]ed (stock|etf|share|fund)|xstock|\(robinhood\)|\(backpack\)|\(ondo\)|ondo tokenized|bstock")


def funding_doc(days, venues, hist, px, liq):
    """venues: the coins of eleven exchanges with each market's yearly funding; hist: {coin: Bitcoin-style 8-hour average by day since 2020}"""
    out = {"as_of": venues.get("as_of"), "total": (venues.get("totals") or {}).get("fund"), "oi": (venues.get("totals") or {}).get("oi")}
    names, rows = {}, []
    for c in venues.get("coins") or []:
        if SHARE.search(c.get("n") or ""):   # company shares sold as coins are not crypto
            continue
        by = {}
        for m in c.get("m") or []:
            if m[1] == "perp" and len(m) > 6 and num(m[6]) is not None and (m[5] or 0) > 0:
                w, s = by.get(m[0], (0.0, 0.0))
                by[m[0]] = (w + m[5], s + m[5] * m[6])
        v = {k: round(s / w, 1) for k, (w, s) in by.items() if w > 2e5}
        if len(v) < 2 or not num(c.get("oi")) or not num(c.get("fund")) or c["oi"] < 5e6:
            continue
        for k in v:
            names[k] = names.get(k, 0) + 1
        a, b = max(v, key=v.get), min(v, key=v.get)
        rows.append({"s": c["s"], "n": c["n"], "oi": c["oi"], "fund": round(c["fund"], 1), "x": v, "hi": a, "lo": b, "gap": round(v[a] - v[b], 1), "ls": c.get("ls"), "liq": c.get("liq7")})
    rows.sort(key=lambda r: -r["oi"])
    out["venues"] = sorted(names, key=lambda k: -names[k])
    out["rows"] = rows[:140]
    big = [r for r in rows if r["oi"] >= 2e7]
    out["dear"] = sorted(big, key=lambda r: -r["fund"])[:12]
    out["paid"] = sorted(big, key=lambda r: r["fund"])[:12]
    out["wide"] = sorted(big, key=lambda r: -r["gap"])[:15]
    out["count"] = {"n": len(rows), "neg": sum(1 for r in rows if r["fund"] < 0), "hot": sum(1 for r in rows if r["fund"] > 30)}
    out["series"], out["tests"], out["now"] = {}, [], {}
    for c, h in hist.items():
        f = [h.get(d) for d in days]
        yr = [None if i < 6 or any(v is None for v in f[i - 6:i + 1]) else sum(f[i - 6:i + 1]) / 7 * 3 * 365 * 100 for i in range(len(days))]
        for i in range(1, len(yr)):
            if yr[i] is None and yr[i - 1] is not None:
                yr[i] = yr[i - 1]
        i0 = next((i for i, v in enumerate(yr) if v is not None), None)
        if i0 is None:
            continue
        out["series"][c] = S.pack(days, yr, i0)
        r = S.rank_window(yr, 730, 300)
        w = [v for v in yr[i0:] if v is not None]
        by = {}
        for d, v in zip(days[i0:], yr[i0:]):
            by.setdefault(d[:4], []).append(v)
        out["now"][c] = {"v": round(yr[-1], 1), "rank": None if r[-1] is None else round(100 * r[-1]), "avg": round(sum(w) / len(w), 1), "years": {y: round(sum(v) / len(v), 1) for y, v in by.items()}}
        if c in ("BTC", "ETH"):
            sp = "2023-07-01"
            out["tests"] += [S.test_row("%s_neg" % c, "%s: sellers pay buyers" % c, "Funding under zero for a week: the crowd bets on a fall. Does it rise instead?", [None if v is None else v < 0 for v in yr], px[c], days, sp, 1, c.lower(), i0),
                             S.test_row("%s_hot" % c, "%s: buyers pay over 25%% a year" % c, "The crowd pays dearly to stay long: does the price fall?", [None if v is None else v > 25 for v in yr], px[c], days, sp, -1, c.lower(), i0)]
    for k in ("long", "short"):
        o = (liq or {}).get(k)
        if o:
            out["series"]["liq_" + k] = {"d": [d for d, _ in o], "v": [v for _, v in o]}
    return out


# ---- Ether ----
def ether_doc(days, m, px, supply, queue, l2, names, flows_month, today=None, own=None):
    """m: Coin Metrics on days; supply: {"since_burn": [...], "d30": ...}; queue: daily staking rows; l2: growthepie rows of the last 90 days"""
    n = len(days)
    ratio = [a / b if a and b else None for a, b in zip(px["ETH"], px["BTC"])]
    i0 = days.index("2017-01-01")
    r200 = S.sma(ratio, 200)
    out = {"as_of": days[-1], "price": round(px["ETH"][-1], 2), "series": {"ratio": S.pack(days, ratio, i0)}, "now": {}, "l2": []}
    now = out["now"]
    now["ratio"], now["ratio_y"] = round(ratio[-1], 5), round(ratio[-1] / ratio[-366] - 1, 4)
    now["ratio_high"] = [round(max(v for v in ratio[i0:] if v), 4), days[max((i for i in range(i0, n) if ratio[i]), key=lambda i: ratio[i])]]
    if supply:
        s = [(x["timestamp"][:10], x["supply"]) for x in supply.get("since_burn") or []]
        s = sorted(dict(s).items())
        cur = (supply.get("d1") or supply.get("d30") or [{}])[-1].get("supply") or s[-1][1]
        merge = next((v for d, v in s if d >= "2022-09-15"), None)
        ya = next((v for d, v in reversed(s) if d <= day_before(days[-1], 365)), None)
        m30 = (supply.get("d30") or [{}])[0].get("supply")
        now.update(supply=round(cur), since_merge=None if not merge else round(cur - merge), supply_y=None if not ya else round(cur / ya - 1, 5), supply_m=None if not m30 else round((cur / m30) ** (365 / 30) - 1, 5))
        out["series"]["supply"] = {"d": [d for d, _ in s], "v": [round(v) for _, v in s]}
    q = [x for x in queue or [] if x.get("date")]
    if q or own:
        # the public file of staking days stopped on Oct 25 2026: our own reading of the chain goes on from there
        q += [dict(v, date=d) for d, v in sorted((own or {}).items()) if not q or d > q[-1]["date"]]
        if today:
            q = [x for x in q if x["date"] < today["date"]] + [today]
        out["own"] = {x["date"]: {k: v for k, v in x.items() if k != "date"} for x in q if x.get("own")}
        f = lambda k: {"d": [x["date"] for x in q if num(x.get(k)) is not None], "v": [x[k] for x in q if num(x.get(k)) is not None]}  # noqa: E731
        out["series"].update(staked=f("staked_percent"), entry=f("entry_queue"), exit=f("exit_queue"))
        if any(num(x.get("apr")) for x in q):
            out["series"]["apr"] = f("apr")
        x, y = q[-1], next((z for z in reversed(q) if z["date"] <= day_before(q[-1]["date"], 365)), {})
        now.update(staked=x.get("staked_percent"), staked_y=None if not num(y.get("staked_percent")) else round(x["staked_percent"] - y["staked_percent"], 2), apr=x.get("apr"), entry=x.get("entry_queue"), exit=x.get("exit_queue"), entry_wait=x.get("entry_wait"), exit_wait=x.get("exit_wait"), queue_day=x["date"])
    act, fee = S.sma(m["AdrActCnt"], 30), S.sma(m["FeeTotNtv"], 30)
    exs = [None if a is None or not b else 100 * a / b for a, b in zip(m["SplyExNtv"], m["SplyCur"])]
    j0 = days.index("2016-06-01")
    out["series"].update(active=S.pack(days, act, j0), fees=S.pack(days, [None if a is None or p is None else a * p for a, p in zip(fee, px["ETH"])], j0), exchanges=S.pack(days, exs, j0), mvrv=S.pack(days, m["CapMVRVCur"], j0))
    mr = S.rank_so_far([None if i < j0 else v for i, v in enumerate(m["CapMVRVCur"])])
    now.update(active=round(act[-1]), active_y=round(act[-1] / act[-366] - 1, 3), fees=round(fee[-1] * px["ETH"][-1]), fees_y=round(fee[-1] * px["ETH"][-1] / (fee[-366] * px["ETH"][-366]) - 1, 3), exchanges=round(exs[-1], 1), exchanges_y=round(exs[-1] - exs[-366], 2), mvrv=round(m["CapMVRVCur"][-1], 2), mvrv_rank=round(100 * (mr[-1] or 0)))
    if flows_month:
        now["funds_month"] = flows_month
    sp = "2021-07-01"
    out["tests"] = [S.test_row("trend", "Ether against Bitcoin above its 200-day average", "Does Ether keep beating Bitcoin?", [None if a is None or b is None else a > b for a, b in zip(ratio, r200)], ratio, days, sp, 1, "ethbtc", i0),
                    S.test_row("mvrvlow", "Ether under what holders paid", "Market value under what all coins last moved at: does the price rise next?", [None if v is None else v < 1 for v in m["CapMVRVCur"]], px["ETH"], days, sp, 1, "eth", i0),
                    S.test_row("active", "More people using it", "Active addresses up on a year: does the price rise next?", [None if i < 365 or act[i] is None or act[i - 365] is None else act[i] > act[i - 365] for i in range(n)], px["ETH"], days, sp, 1, "eth", i0),
                    S.test_row("drain", "Coins leaving exchanges", "A smaller share on exchanges than 90 days ago: does the price rise next?", [None if i < 90 or exs[i] is None or exs[i - 90] is None else exs[i] < exs[i - 90] for i in range(n)], px["ETH"], days, sp, 1, "eth", i0)]
    # layer 2s
    d = {}
    for r in l2 or []:
        if num(r.get("value")) is not None:
            d.setdefault(r["origin_key"], {}).setdefault(r["metric_key"], []).append((r["date"], r["value"]))
    for k, v in d.items():
        if k == "ethereum" or "tvl" not in v and "stables_mcap" not in v:
            continue
        row = {"k": k, "n": (names or {}).get(k) or k.replace("_", " ").title()}
        for a, b in (("tvl", "tvl"), ("stables_mcap", "stables"), ("daa", "users"), ("txcount", "tx"), ("fees_paid_usd", "fees"), ("profit_usd", "profit"), ("txcosts_median_usd", "cost")):
            s = sorted(v.get(a) or [])
            if not s or s[-1][0] < day_before(days[-1], 12):
                continue
            level = a in ("tvl", "stables_mcap")
            cur = [x for _, x in s[-7:]]
            old = [x for q, x in s if day_before(s[-1][0], 37) < q <= day_before(s[-1][0], 30)]
            row[b] = float("%.4g" % (s[-1][1] if level else sum(cur) / len(cur)))
            if old and sum(old) > 0 and b != "cost":
                o = old[-1] if level else sum(old) / len(old)
                row[b + "_m"] = round(row[b] / o - 1, 3) if o else None
        out["l2"].append(row)
    out["l2"].sort(key=lambda r: -(r.get("tvl") or 0))
    e = {k: sorted(v) for k, v in (d.get("ethereum") or {}).items()}
    if e.get("fees_paid_usd"):
        now["l1_fees"] = round(sum(v for _, v in e["fees_paid_usd"][-7:]) / 7)
    now["l2_tvl"] = round(sum(r.get("tvl") or 0 for r in out["l2"]))
    q = "%s of Ether is staked" % ("%.0f%%" % now["staked"]) if num(now.get("staked")) else "Ether costs %.4f Bitcoin" % now["ratio"]
    out["line"] = "%s; one Ether buys %.4f Bitcoin, %+.0f%% in a year" % (q, now["ratio"], 100 * now["ratio_y"])
    return out


# ---- mood and odds ----
HIT = re.compile(r"(?i)^(when will bitcoin hit|what price will (bitcoin|ethereum|solana) hit in 20\d\d|bitcoin vs\.? gold vs\.? s&p|.*all time high by|will satoshi move|bitcoin.s cryptography broken|quantum breaks bitcoin|will .*strategy|microstrategy|.*strategic bitcoin reserve|.*(fed|sec) .*(crypto|bitcoin|stablecoin)|will bitcoin outperform)")


MONTHS = {m: i for i, m in enumerate("january february march april may june july august september october november december".split(), 1)}


def order(r):
    """prices up first and nearest first, prices down next, dates in their order"""
    t = r[0].lower()
    q = re.sub(r"[^\d.]", "", t.split("$")[-1]) if "↑" in t or "↓" in t else ""
    if q:
        return (0, float(q)) if "↑" in t else (1, -float(q))
    m = re.search(r"([a-z]+) (\d+),? (20\d\d)", t)
    return (2, int(m[3]) * 10000 + MONTHS.get(m[1], 0) * 100 + int(m[2])) if m else (3, -r[1])


def odds(events, today):
    """open questions with real money behind them: [{q, end, vol, liq, rows: [[answer, chance]]}]"""
    out, seen = [], set()
    for e in events or []:
        t = (e.get("title") or "").strip()
        if e.get("id") in seen or not HIT.search(t) or (e.get("endDate") or "9999")[:10] <= day_before(today, -2) or (num(e.get("liquidity")) or 0) < 5000:
            continue
        seen.add(e.get("id"))
        rows = []
        for m in e.get("markets") or []:
            if m.get("closed") or m.get("archived"):
                continue
            try:
                p = float(json.loads(m.get("outcomePrices") or "[]")[0])
            except (ValueError, IndexError, TypeError):
                continue
            rows.append([(m.get("groupItemTitle") or m.get("question") or "").strip()[:70], round(p, 4)])
        rows = [r for r in rows if .003 <= r[1] <= .997]
        if rows:
            rows.sort(key=order)
            out.append({"q": t[:110], "end": (e.get("endDate") or "")[:10], "vol": round(num(e.get("volume")) or 0), "liq": round(num(e.get("liquidity")) or 0), "rows": rows[:14]})
    out.sort(key=lambda x: -x["vol"])
    return out[:14]


def kalshi(ms, spot):
    """chance of touching each price before the year ends, from the middle of bid and offer"""
    out = []
    for m in ms or []:
        k = num(m.get("floor_strike")) or num(m.get("cap_strike"))
        try:
            b, a, v = float(m.get("yes_bid_dollars") or 0), float(m.get("yes_ask_dollars") or 0), float(m.get("volume_fp") or 0)
        except ValueError:
            continue
        if not k or not a or a >= 1 and not b or v < 100 or a - b > .15:
            continue
        out.append([k, round((a + b) / 2, 3), round(v), (m.get("close_time") or "")[:10]])
    return sorted(out)


def mood_doc(days, fg, wiki, px, events, kal, today):
    out = {"as_of": days[-1], "series": {}, "now": {}}
    f = S.fill(sorted(fg.items()), days)
    i0 = next(i for i, v in enumerate(f) if v is not None)
    w7 = S.sma(S.fill(sorted(wiki.items()), days), 7) if wiki else [None] * len(days)
    base = S.sma(w7, 365) if wiki else w7
    att = [None if a is None or not b else a / b for a, b in zip(w7, base)]
    out["series"]["fg"] = S.pack(days, f, i0)
    out["series"]["price"] = S.pack(days, px, i0)
    sp = "2022-01-01"
    out["tests"] = [S.test_row("fear", "Extreme fear", "Fear and greed at 20 or lower: does Bitcoin rise next?", [None if v is None else v <= 20 for v in f], px, days, sp, 1, "btc", i0),
                    S.test_row("greed", "Extreme greed", "Fear and greed at 75 or higher: does Bitcoin fall next?", [None if v is None else v >= 75 for v in f], px, days, sp, -1, "btc", i0)]
    now = out["now"]
    now.update(fg=f[-1], fg_w=f[-8], fg_m=f[-31], fg_y=f[-366])
    run = 0
    for v in reversed(f):
        if v is None or (v <= 25) != (f[-1] <= 25):
            break
        run += 1
    now["run"], now["low"] = run, bool(f[-1] <= 25)
    if wiki:
        j0 = next(i for i, v in enumerate(att) if v is not None)
        out["series"]["wiki"] = S.pack(days, w7, next(i for i, v in enumerate(w7) if v is not None))
        out["tests"] += [S.test_row("rush", "Everyone looks it up", "Bitcoin's Wikipedia page read twice as much as in an average week of its year: is a fall next?", [None if v is None else v >= 2 for v in att], px, days, "2021-01-01", -1, "btc", j0),
                         S.test_row("quiet", "Nobody looks it up", "Read less than 70% of its year's average: does the price rise next?", [None if v is None else v <= .7 for v in att], px, days, "2021-01-01", 1, "btc", j0)]
        now.update(wiki=round(w7[-1]), wiki_x=round(att[-1], 2), wiki_y=None if not w7[-366] else round(w7[-1] / w7[-366] - 1, 3))
    # zones: what a year later brought from each
    z = []
    for a, b, nm in ((0, 20, "Extreme fear, 0 to 20"), (21, 40, "Fear, 21 to 40"), (41, 60, "Neither, 41 to 60"), (61, 79, "Greed, 61 to 79"), (80, 100, "Extreme greed, 80 or more")):
        r = {"n": nm, "days": sum(1 for v in f[i0:] if v is not None and a <= v <= b)}
        for h in (30, 90, 365):
            q = [px[i + h] / px[i] - 1 for i in range(i0, len(days) - h) if f[i] is not None and a <= f[i] <= b]
            r["h%d" % h] = [round(S.med(q), 4), round(sum(1 for v in q if v > 0) / len(q), 3)] if len(q) >= 20 else None
        z.append(r)
    out["zones"] = z
    out["odds"] = odds(events, today)
    out["touch"] = {k: v for k, v in kal.items() if v}
    out["line"] = "Fear and greed at %d of 100%s" % (f[-1], "; extreme fear or fear for %d days" % run if now["low"] and run > 2 else "")
    return out


# ---- yields and hacks ----
CLEAN = ("aave", "compound", "morpho", "spark", "sky", "maker", "fluid", "euler", "kamino", "jupiter", "justlend", "venus", "maple", "ethena", "curve", "pendle", "lido", "rocket", "jito", "marinade", "ether.fi", "ether-fi", "binance-staked", "coinbase", "stader", "ondo", "blackrock", "franklin", "usual", "frax", "convex", "superstate", "circle", "openeden", "drift", "lista", "syrup", "sanctum", "benqi", "avalon", "falcon", "resolv")


def yields_doc(pools, hacks, bill, today):
    """dollars and big coins put to work: only pools over $20 million that lose nothing to price swings, from names that stand for years or are watched"""
    P = [p for p in pools or [] if num(p.get("apy")) is not None and num(p.get("tvlUsd")) and 2e7 <= p["tvlUsd"] < 6e10 and not p.get("outlier") and (p.get("count") or 0) >= 60 and any(p["project"].startswith(c) or c in p["project"] for c in CLEAN)]
    row = lambda p: {"p": p["project"], "c": p["chain"], "s": p["symbol"], "tvl": round(p["tvlUsd"]), "apy": round(p["apy"], 2), "base": None if num(p.get("apyBase")) is None else round(p["apyBase"], 2), "extra": None if not num(p.get("apyReward")) else round(p["apyReward"], 2), "m": None if num(p.get("apyMean30d")) is None else round(p["apyMean30d"], 2), "note": p.get("poolMeta")}  # noqa: E731
    dollars = [row(p) for p in P if p.get("stablecoin") and p.get("ilRisk") != "yes" and p.get("exposure") == "single" and p["apy"] < 60]
    dollars.sort(key=lambda r: -(r["m"] if r["m"] is not None else r["apy"]))
    stake = [row(p) for p in P if not p.get("stablecoin") and p.get("exposure") == "single" and p["tvlUsd"] >= 5e7 and .1 < p["apy"] < 40 and re.search(r"^(W?ST?ETH|WEETH|RETH|CBETH|WBETH|EETH|JITOSOL|MSOL|JUPSOL|BNSOL|SOL|WETH|ETH|WBTC|CBBTC|BTCB|BNB|SLISBNB)$", p["symbol"], re.I)]
    stake.sort(key=lambda r: -r["tvl"])
    w = [(r["m"] if r["m"] is not None else r["apy"], r["tvl"]) for r in dollars]
    avg = sum(a * b for a, b in w) / sum(b for _, b in w) if w else None
    H = []
    for h in hacks or []:
        if num(h.get("amount")) and h.get("date"):
            d = (date(1970, 1, 1) + timedelta(int(h["date"]) // 86400)).isoformat()
            H.append((d, h["amount"], h))
    H.sort(key=lambda x: x[0])
    by = {}
    for d, a, h in H:
        y = by.setdefault(d[:4], [0.0, 0, 0.0])
        y[0] += a
        y[1] += 1
        y[2] += num(h.get("returnedFunds")) or 0
    hr = lambda x: {"d": x[0], "n": x[2].get("name"), "usd": round(x[1]), "back": round(num(x[2].get("returnedFunds")) or 0), "how": x[2].get("technique") or x[2].get("classification"), "on": ", ".join((x[2].get("chain") or [])[:3]), "kind": x[2].get("targetType")}  # noqa: E731
    yr = [x for x in H if x[0] > day_before(today, 365)]
    how = {}
    for x in yr:
        k = x[2].get("classification") or "Other"
        q = how.setdefault(k, [0.0, 0])
        q[0] += x[1]
        q[1] += 1
    return {"as_of": today, "dollars": dollars[:80], "staking": stake[:40], "avg": None if avg is None else round(avg, 2), "bill": bill, "n": len(dollars),
            "hacks": {"years": {k: [round(v[0]), v[1], round(v[2])] for k, v in sorted(by.items())}, "last": [hr(x) for x in H[-40:]][::-1], "biggest": [hr(x) for x in sorted(H, key=lambda x: -x[1])[:25]], "year": round(sum(x[1] for x in yr)), "year_back": round(sum(num(x[2].get("returnedFunds")) or 0 for x in yr)), "count": len(yr), "how": sorted(([k, round(v[0]), v[1]] for k, v in how.items()), key=lambda r: -r[1])},
            "line": None if avg is None or bill is None else "Dollars lent out earn %.1f%% a year; Treasury bills pay %.1f%%" % (avg, bill)}
