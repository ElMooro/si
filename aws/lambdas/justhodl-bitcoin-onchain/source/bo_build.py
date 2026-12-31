"""bo_build 1.0.0 - who holds Bitcoin and at what cost, the cycle signals everyone watches with what each was worth, and the mining network (pure).

V = {series id: [a value a day from 2009-01-01]} from the bank. Prices before mid 2010 don't exist, so tests start in 2012."""
import math

import crypto_study as S

T0 = "2012-01-01"
SPLIT = "2018-01-01"
HOR = (90, 180, 365)
WAVES = [("m1", "Under a month", ("under_1h", "1h_to_1d", "1d_to_1w", "1w_to_1m")), ("m6", "1 to 6 months", ("1m_to_2m", "2m_to_3m", "3m_to_4m", "4m_to_5m", "5m_to_6m")), ("y1", "6 to 12 months", ("6m_to_9m", "9m_to_1y")),
         ("y2", "1 to 2 years", ("1y_to_18m", "18m_to_2y")), ("y3", "2 to 3 years", ("2y_to_3y",)), ("y5", "3 to 5 years", ("3y_to_4y", "4y_to_5y")), ("y10", "5 to 10 years", ("5y_to_6y", "6y_to_7y", "7y_to_8y", "8y_to_10y")), ("old", "Over 10 years", ("10y_to_12y", "12y_to_15y", "over_15y"))]


BIG, BIG_N = ("over_100k", "10k_to_100k", "1k_to_10k", "100_to_1k", "10_to_100", "1_to_10"), ("Over 100,000", "10,000 to 100,000", "1,000 to 10,000", "100 to 1,000", "10 to 100", "1 to 10")


def last(v):
    return next((x for x in reversed(v or []) if x is not None), None)


def at(v, k):
    return v[-1 - k] if v and len(v) > k else None


def rnd(x, d=4):
    return None if x is None else float("%.*g" % (d, x))


def add(*vs):
    return [sum(x or 0 for x in q) if any(x is not None for x in q) else None for q in zip(*vs)]


def div(a, b):
    return [None if x is None or not y else x / y for x, y in zip(a, b)]


def month(days, v, i0=0, dig=4):
    """a daily series, one point a week and the last day"""
    n = len(days)
    ix = [i for i in range(i0, n) if v[i] is not None and (n - 1 - i) % 7 == 0]
    return {"d": [days[i] for i in ix], "v": [rnd(v[i], dig) for i in ix]}


def test(V, days, i, name, what, on, want, about=""):
    a = days.index(T0)
    return S.test_row(i, name, what, on[a:], V["price_close"][a:], days[a:], SPLIT, want, about, hor=HOR)


def rsi_week(p, n=14):
    """the weekly strength index on every day, from the closes 7, 14, ... days back"""
    out = [None] * len(p)
    for i in range(7 * (3 * n), len(p)):
        w = [p[i - 7 * k] for k in range(3 * n, -1, -1)]
        if any(x is None for x in w):
            continue
        u = d = 0.0
        for k in range(1, len(w)):
            g = w[k] - w[k - 1]
            u += (max(g, 0) - u) / (k if k <= n else n)
            d += (max(-g, 0) - d) / (k if k <= n else n)
        out[i] = 100.0 if not d else 100 - 100 / (1 + u / d)
    return out


def holders(V, days, urpd):
    p = V["price_close"]
    a = days.index("2011-01-01")
    waves = {k: add(*[V["age_%s_supply_share" % x] for x in ids]) for k, _, ids in WAVES}
    n = len(days)
    ix = [i for i in range(a, n) if (n - 1 - i) % 14 == 0]
    now = {k: rnd(last(V[i])) for k, i in (("price", "price_close"), ("real", "realized_price"), ("sth", "sth_realized_price"), ("lth", "lth_realized_price"), ("mean", "true_market_mean"), ("nupl", "nupl"), ("profit", "supply_in_profit_share"),
                                          ("sth_share", "sth_supply_share"), ("lth_share", "lth_supply_share"), ("sth_mvrv", "sth_mvrv"), ("lth_mvrv", "lth_mvrv"), ("sopr", "sopr_1w"), ("sth_sopr", "sth_sopr_1w"), ("lth_sopr", "lth_sopr_1w"), ("unmoved", "age_over_1y_supply_share"),
                                          ("lth_loss", "lth_supply_in_loss_share"), ("sth_loss", "sth_supply_in_loss_share"))}
    whale = add(*[V["balance_%s_btc_supply" % k] for k in BIG[:3]])
    for k, v in (("lth", V["lth_supply"]), ("whale", whale)):
        now[k + "_m"], now[k + "_y"] = (rnd(v[-1] - v[-1 - q]) for q in (30, 365))
    L = V["lth_supply"]   # the month's largest single day: hundreds of thousands of old coins on one day are mostly an exchange or custodian changing wallets, not a sale
    q = min(range(len(L) - 30, len(L)), key=lambda i: L[i] - L[i - 1] if L[i] is not None and L[i - 1] is not None else 0)
    now["jump"] = {"d": days[q], "n": round(L[q - 1] - L[q])} if L[q] is not None and L[q - 1] is not None and L[q - 1] - L[q] > 150000 else None
    now["whales"] = sum(last(V["balance_%s_btc_address_count" % k]) for k in BIG[:3])
    now["profit_rank"] = round(100 * S.rank_so_far([None if q is None or d < T0 else q for q, d in zip(V["supply_in_profit_share"], days)])[-1])
    big = []
    small = sorted(k[8:-14] for k in V if k.startswith("balance_") and k.endswith("_sats_address_count") and not k.startswith(("balance_over", "balance_0_sats", "balance_under")))
    for nm, ks in [(n_, [k + "_btc"]) for k, n_ in zip(BIG, BIG_N)] + [("Under 1", small)]:
        c, s, h = (add(*[V["balance_" + k + x] for k in ks if "balance_" + k + x in V]) for x in ("_address_count", "_supply", "_supply_share"))
        if c and s and h:
            big.append({"n": nm, "count": last(c), "count_y": rnd(c[-1] / c[-366] - 1), "btc": round(last(s)), "share": rnd(last(h)), "m": round(s[-1] - s[-31]), "y": round(s[-1] - s[-366])})
    lp, sp = V["realized_profit_sum_24h"], V["realized_loss_sum_24h"]
    wk = {"d": [], "p": [], "l": []}
    for i in range(n - 1 - 7 * 313, n, 7):
        wk["d"].append(days[i])
        wk["p"].append(rnd(sum(x or 0 for x in lp[i - 6:i + 1])))
        wk["l"].append(rnd(sum(x or 0 for x in sp[i - 6:i + 1])))
    c30 = [None if i < 31 or V["lth_supply"][i - 30] is None else V["lth_supply"][i] - V["lth_supply"][i - 30] for i in range(n)]
    sth, lth, prof, sopr = V["sth_mvrv"], V["lth_mvrv"], V["supply_in_profit_share"], V["sopr_1m"]
    old = S.rank_window(V["dormancy_1m"], 1095)

    def o(v, f):
        return [None if x is None else f(x) for x in v]
    tests = [test(V, days, "under_sth", "Under what recent buyers paid", "Price under the short-term holders' average cost", o(sth, lambda x: x < 1), -1),
             test(V, days, "sth_panic", "Recent buyers 20% under water", "Short-term holders' MVRV under 0.8", o(sth, lambda x: x < .8), 1),
             test(V, days, "sth_hot", "Recent buyers 40% ahead", "Short-term holders' MVRV over 1.4", o(sth, lambda x: x > 1.4), -1),
             test(V, days, "lth_pain", "Long-term holders under water", "Long-term holders' MVRV under 1", o(lth, lambda x: x < 1), 1),
             test(V, days, "half", "Under half the coins in profit", "Supply in profit under 50%", o(prof, lambda x: x < 50), 1),
             test(V, days, "all_win", "Nearly all coins in profit", "Supply in profit over 95%", o(prof, lambda x: x > 95), -1),
             test(V, days, "loss_sell", "Sold at a loss for a month", "SOPR of 30 days under 1", o(sopr, lambda x: x < 1), 1),
             test(V, days, "lth_buy", "Long-term holders add 100,000 coins", "Their supply up over 100,000 BTC in 30 days", o(c30, lambda x: x > 1e5), 1),
             test(V, days, "lth_sell", "Long-term holders shed 100,000 coins", "Their supply down over 100,000 BTC in 30 days", o(c30, lambda x: x < -1e5), -1),
             test(V, days, "old_move", "Old coins move", "Age of coins spent, 30 days, higher than on 90 of 100 days of three years", o(old, lambda x: x > .9), -1)]
    return {"as_of": days[-1], "now": now, "tests": tests, "big": big, "week": wk, "urpd": urpd,
            "waves": {"d": [days[i] for i in ix], "k": [[k, nm] for k, nm, _ in WAVES], "v": {k: [round(waves[k][i] or 0, 2) for i in ix] for k in waves}},
            "series": {k: S.pack(days, V[i], a) for k, i in (("price", "price_close"), ("real", "realized_price"), ("sth", "sth_realized_price"), ("lth", "lth_realized_price"), ("mean", "true_market_mean"), ("nupl", "nupl"), ("profit", "supply_in_profit_share"),
                                                            ("lth_share", "lth_supply_share"), ("sopr", "sopr_1w"), ("sth_mvrv", "sth_mvrv"), ("lth_mvrv", "lth_mvrv"))} | {"whale_btc": S.pack(days, whale, a), "whales": S.pack(days, add(*[V["balance_%s_btc_address_count" % k] for k in BIG[:3]]), a)}}


def signals(V, days):
    """[(id, name, what, series, top level or None, bottom level or None, how it is shown)]; "r95" / "r5" = against its own past up to that day"""
    p = V["price_close"]
    a = [None if d < "2011-06-01" else x for x, d in zip(p, days)]
    h30, h60 = S.sma(V["hashrate"], 30), S.sma(V["hashrate"], 60)
    w200 = S.sma(p, 1400)
    y2 = S.sma(p, 730)
    pi = div(S.sma(p, 111), [None if x is None else 2 * x for x in S.sma(p, 350)])
    return [("mvrv_z", "MVRV Z-score", "Market value against what holders paid, in units of its swings", V["mvrv_z"], 7, 0, "x"), ("mvrv", "MVRV", "Price over the average cost of all coins", V["mvrv"], 3.5, 1, "x"),
            ("nupl", "NUPL", "Share of Bitcoin's worth that is gain on paper", V["nupl"], .75, 0, "x"), ("puell", "Puell multiple", "Miners' income a day against its year", V["puell_multiple"], 4, .5, "x"),
            ("pi", "Pi cycle top", "111-day average against twice the 350-day", pi, 1, None, "x"), ("mayer", "Mayer multiple", "Price over its 200-day average", V["mayer_multiple"], 2.4, .8, "x"),
            ("w200", "200-week average", "Price over its 200-week average", div(a, w200), None, 1, "x"), ("y2", "2-year multiplier", "Price over its two-year average", div(a, y2), 5, 1, "x"),
            ("terminal", "Terminal price", "Price over the terminal price model", div(a, V["terminal_price"]), 1, None, "x"), ("balanced", "Balanced price", "Price over the balanced price model", div(a, V["balanced_price"]), None, 1, "x"),
            ("cvdd", "CVDD", "Price over the value of all coin days destroyed", div(a, V["cvdd"]), None, 1.1, "x"), ("sth", "Short-term holders' MVRV", "Price over what buyers of the last five months paid", V["sth_mvrv"], 1.4, .8, "x"),
            ("lth", "Long-term holders' NUPL", "Gain on paper of coins held over five months", V["lth_nupl"], .75, 0, "x"), ("profit", "Supply in profit", "Share of coins worth more than was paid", V["supply_in_profit_share"], 95, 50, "p"),
            ("sopr", "SOPR, 30 days", "What sold coins fetched against what they cost", V["sopr_1m"], None, .99, "x"), ("lsopr", "Long-term holders' SOPR", "The same for coins held over five months, 30 days", V["lth_sopr_1m"], 5, 1, "x"),
            ("rhodl", "RHODL ratio", "Money in young coins against older ones", V["rhodl_ratio"], "r95", "r5", "x"), ("reserve", "Reserve risk", "Price against the patience of holders", V["reserve_risk"], "r95", "r5", "x"),
            ("nvt", "NVT signal", "Bitcoin's worth against the value it moves", V["nvt_signal"], "r95", "r5", "x"), ("dorm", "Age of coins spent", "Average days held before a sale, 30 days", V["dormancy_1m"], "r95", "r5", "x"),
            ("aviv", "AVIV", "Price against what active investors paid", V["aviv"], "r95", "r5", "x"), ("s2f", "Stock to flow", "Price over the stock-to-flow model's price", div(a, V["stock_to_flow_price"]), "r95", "r5", "x"),
            ("floor", "Power law floor", "Price over the lowest line of the power law", div(a, V["burger_power_law_floor"]), None, 1.1, "x"), ("draw", "Fall from the record", "How far under the all-time high", V["price_drawdown"], None, -75, "p"),
            ("rsi", "Weekly strength (RSI)", "14 weeks", rsi_week(a), 85, 30, "x"), ("hash", "Hash ribbons", "Mining power: 30 days against 60", div(h30, h60), None, 1, "x")]


def cycle(V, days):
    p, n = V["price_close"], len(days)
    i0 = days.index(T0)
    rows, series, tops, bots, tests = [], {}, [], [], []
    for i, nm, what, v, t, b, how in signals(V, days):
        v = [None if d < "2011-01-01" else x for x, d in zip(v, days)]
        rk = S.rank_so_far(v)
        top = None if t is None else [None if q is None else q >= .95 for q in rk] if t == "r95" else [None if x is None else x >= t for x in v]
        bot = None if b is None else [None if q is None else q <= .05 for q in rk] if b == "r5" else [None if x is None else x <= b for x in v]
        if v[-1] is None:
            continue
        r = {"id": i, "n": nm, "what": what, "v": rnd(v[-1]), "how": how, "rank": None if rk[-1] is None else round(100 * rk[-1]), "y": rnd(at(v, 365)), "t": t, "b": b,
             "state": "top" if top and top[-1] else "bottom" if bot and bot[-1] else "middle"}
        for k, on, want in (("top", top, -1), ("bottom", bot, 1)):
            if on:
                x = test(V, days, "%s_%s" % (i, k), "%s: %s" % (nm, "top" if k == "top" else "bottom"), what, on, want)
                r[k] = {"verdict": x["verdict"], "days": sum(1 for q in on[i0:] if q), "early": (x["h"]["365"].get("early")), "late": (x["h"]["365"].get("late")), "since": x["since"] if on[-1] else None}
                tests.append(x["verdict"])
        rows.append(r)
        series[i] = month(days, v, i0)
        tops.append(top)
        bots.append(bot)

    def share(L):
        out = []
        for d in range(n):
            q = [x[d] for x in L if x is not None and x[d] is not None]
            out.append(100.0 * sum(q) / len(q) if len(q) >= 8 else None)
        return out
    st, sb = share(tops), share(bots)
    comp = [test(V, days, "many_bottom", "A third of the bottom signals on", "Share of bottom signals on, a third or more", [None if x is None else x >= 33 for x in sb], 1),
            test(V, days, "most_bottom", "Half of the bottom signals on", "Half or more", [None if x is None else x >= 50 for x in sb], 1),
            test(V, days, "many_top", "A third of the top signals on", "Share of top signals on, a third or more", [None if x is None else x >= 33 for x in st], -1)]
    nt, nb = sum(1 for r in rows if r["state"] == "top"), sum(1 for r in rows if r["state"] == "bottom")
    return {"as_of": days[-1], "price": rnd(p[-1], 6), "rows": rows, "series": series, "n_top": sum(1 for x in tops if x), "n_bottom": sum(1 for x in bots if x), "top": nt, "bottom": nb, "tests": comp, "n_tests": len(tests), "edge": tests.count("edge"), "hint": tests.count("hint"),
            "hist": {"top": month(days, st, i0), "bottom": month(days, sb, i0), "price": month(days, p, i0)}, "line": "%d of %d bottom signals and %d of %d top signals are on" % (nb, sum(1 for x in bots if x), nt, sum(1 for x in tops if x))}


def network(V, days, mem, own):
    n = len(days)
    pools = {k[5:-15]: v for k, v in V.items() if k.startswith("pool_") and k.endswith("_block_share_1m")}
    cur = sorted(((last(v) or 0, k) for k, v in pools.items()), reverse=True)
    names = {x.get("slug") or "": x.get("name") for x in (mem.get("pools") or {}).get("pools") or []}
    peak = sorted(((max(x or 0 for x in v), k) for k, v in pools.items()), reverse=True)[:9]
    keep = [k for _, k in cur[:7]] + [k for _, k in peak if k not in [q for _, q in cur[:7]]][:3]
    i0 = days.index("2012-01-01")

    def year(k):
        v = V[k]
        return rnd(v[-1] / v[-366] - 1) if v[-1] and v[-366] else None
    adj = mem.get("adj") or {}
    d30 = S.sma(V["hashrate"], 7)
    now = {"hashrate": rnd(last(d30)), "hashrate_y": rnd(d30[-1] / d30[-366] - 1), "hashrate_high": rnd(d30[-1] / max(x for x in d30 if x) - 1), "difficulty": rnd(last(V["difficulty"])), "difficulty_y": year("difficulty"),
           "next": rnd(adj.get("difficultyChange"), 3), "next_at": adj.get("estimatedRetargetDate"), "prev": rnd(adj.get("previousRetarget"), 3), "price": rnd(last(V["hash_price"])), "price_y": year("hash_price"),
           "fees": rnd(last(V["fee_share_1w"])), "fee_usd": rnd(last(V["tx_fee_avg_24h_usd"]) if V.get("tx_fee_avg_24h_usd") else None), "tx": last(V["tx_count_sum_24h"]), "moved": rnd(last(V["transfer_volume_sum_24h_usd"])), "halving": rnd(last(V["days_to_halving"])),
           "wait": (mem.get("pool") or {}).get("count"), "wait_mb": rnd((mem.get("pool") or {}).get("vsize", 0) / 1e6, 3) or None, "rate": mem.get("fees"), "top2": rnd(sum(x for x, _ in cur[:2]))}
    ln = {}
    for x in (mem.get("ln") or []):
        d = S.date.fromordinal(719163 + x["added"] // 86400).isoformat()
        ln[d] = [round(x["total_capacity"] / 1e8), x["channel_count"]]
    ln = dict((own or {}).get("ln") or {}, **ln)
    act = V["active_address_count"]
    return {"as_of": days[-1], "now": now, "pools": [{"id": k, "n": names.get(k) or k, "share": rnd(x), "y": rnd(at(pools[k], 365)), "high": rnd(max(q or 0 for q in pools[k]))} for x, k in cur if x >= .3], "keep": keep, "ln": ln,
            "share": {k: month(days, pools[k], i0, 3) for k in keep}, "names": {k: names.get(k) or k for k in keep}, "ln_now": ln[max(ln)] if ln else None,
            "series": {k: S.pack(days, V[i], days.index("2011-01-01")) for k, i in (("hashrate", "hashrate_sma_1w"), ("difficulty", "difficulty"), ("hash_price", "hash_price"), ("fee_share", "fee_share_1w"), ("tx", "tx_count_sum_24h"), ("fullness", "block_fullness_avg_1w"))
                       if i in V} | {"active": S.pack(days, S.sma(act, 7), days.index("2011-01-01"))}}
