"""The managers people follow by name: what each holds, bought and sold, on the same figures as every other 13F filer.

Pure: lists and arithmetic. inst_build / lambda_function read the filings, set prices, splits, amendments and new
listings right for every filer; this picks the followed names out of that one read and lays them side by side, so the
desk's "Big names", justhodl-whales and justhodl-smart-money-holdings all show the same number for the same position.

Rules (the same as the desk's):
  * a change in dollars is a change in shares x the filers' median price, never a price move
  * a new listing is not a purchase and a security that is gone is not a sale
  * a manager with no report in one of the two quarters has no buys or sells, only what it holds
  * banks and index houses hold for clients and for indexes: they are shown, and left out of the conviction boards
  * puts and calls are not shares held; their size is the value of the shares they cover, not what was paid
"""

from inst_build import SP500_FUNDS

SCHEMA = "institutions-followed.v1"
STOCKS_SCHEMA = "institutions-followed-stocks.v1"

GROUPS = [
    ("value", "Value and stock pickers", True),
    ("activist", "Activists", True),
    ("growth", "Growth and Tiger cubs", True),
    ("ai", "AI and technology", True),
    ("macro", "Macro", True),
    ("quant", "Quant and multi-strategy", True),
    ("active", "Large active managers", True),
    ("bank", "Banks (mostly client accounts)", False),
    ("index", "Index and asset managers", False),
]
CONVICTION = {g for g, _label, c in GROUPS if c}

# (filer number, short name, group). Filer numbers checked against data/institutions/managers.json on 2026-12-24.
ROSTER = [
    (1067983, "Berkshire Hathaway", "value"), (1166559, "Gates Foundation Trust", "value"), (1112520, "Akre Capital", "value"), (1061768, "Baupost Group", "value"),
    (732905, "Tweedy, Browne", "value"), (1036325, "Davis Selected Advisers", "value"), (1313893, "Maple Capital", "value"), (1300714, "Anchorage Capital", "value"),
    (1325447, "First Eagle", "value"), (807249, "GAMCO (Gabelli)", "value"), (905567, "Yacktman", "value"), (936753, "Ariel Investments", "value"),
    (1720792, "Ruane, Cunniff (Sequoia)", "value"), (1549575, "Dalal Street (Pabrai)", "value"), (883965, "Weitz", "value"), (807985, "Southeastern (Longleaf)", "value"),
    (1056831, "Fairholme (Berkowitz)", "value"), (1709323, "Himalaya Capital (Li Lu)", "value"), (813917, "Harris Associates (Oakmark)", "value"), (1489933, "Greenlight (Einhorn)", "value"),
    (1656456, "Appaloosa (Tepper)", "value"), (898382, "Cooperman", "value"), (1135778, "Miller Value Partners", "value"), (1138995, "Glenview Capital", "value"),
    (949509, "Oaktree Capital", "value"), (909661, "Farallon Capital", "value"), (1096343, "Markel", "value"), (1569205, "Fundsmith", "value"),
    (2026053, "Pershing Square (Ackman)", "activist"), (921669, "Icahn", "activist"), (1517137, "Starboard Value", "activist"), (1418814, "ValueAct Capital", "activist"),
    (1040273, "Third Point (Loeb)", "activist"), (1791786, "Elliott", "activist"), (1345471, "Trian (Peltz)", "activist"), (1647251, "TCI (Hohn)", "activist"),
    (1998597, "JANA Partners", "activist"), (1535472, "Corvex", "activist"), (1582090, "Sachem Head", "activist"), (1835549, "Engine No. 1", "activist"),
    (1061165, "Lone Pine", "growth"), (1167483, "Tiger Global", "growth"), (1135730, "Coatue", "growth"), (1103804, "Viking Global", "growth"),
    (1697748, "ARK Invest", "growth"), (1020066, "Sands Capital", "growth"), (1387322, "Whale Rock", "growth"), (1747057, "D1 Capital", "growth"),
    (1353316, "Hound Partners", "growth"), (934639, "Maverick Capital", "growth"), (1569049, "Light Street", "growth"), (1541617, "Altimeter", "growth"),
    (1602189, "Dragoneer", "growth"), (1798849, "Durable Capital", "growth"), (1581811, "Egerton", "growth"), (1762304, "HHLR (Hillhouse)", "growth"),
    (2045724, "Situational Awareness", "ai"), (1777813, "Atreides", "ai"), (1045810, "NVIDIA", "ai"), (1652044, "Alphabet", "ai"), (1018724, "Amazon", "ai"), (1065521, "SoftBank", "ai"),
    (1536411, "Duquesne (Druckenmiller)", "macro"), (1029160, "Soros Fund Management", "macro"), (1350694, "Bridgewater", "macro"), (923093, "Tudor (Jones)", "macro"),
    (1512857, "Brevan Howard", "macro"), (1448574, "Moore Capital", "macro"), (2051323, "Caxton", "macro"), (1535630, "Element Capital", "macro"), (1389507, "Discovery Capital", "macro"),
    (1037389, "Renaissance", "quant"), (1179392, "Two Sigma", "quant"), (1009207, "D. E. Shaw", "quant"), (1423053, "Citadel", "quant"), (1273087, "Millennium", "quant"),
    (1167557, "AQR", "quant"), (1665241, "Schonfeld", "quant"), (1603466, "Point72", "quant"), (1218710, "Balyasny", "quant"), (2054122, "Longaeva (Balyasny)", "quant"),
    (1510387, "Gotham (Greenblatt)", "quant"), (1318757, "Marshall Wace", "quant"), (1736225, "ExodusPoint", "quant"), (1595082, "Davidson Kempner", "quant"),
    (902219, "Wellington", "active"), (1562230, "Capital International", "active"), (1422849, "Capital World", "active"), (1422848, "Capital Research Global", "active"),
    (1897612, "T. Rowe Price Investment", "active"), (763212, "PRIMECAP", "active"), (200217, "Dodge & Cox", "active"), (1993888, "Pictet", "active"),
    (895421, "Morgan Stanley", "bank"), (886982, "Goldman Sachs", "bank"), (19617, "JPMorgan Chase", "bank"), (70858, "Bank of America", "bank"),
    (72971, "Wells Fargo", "bank"), (831001, "Citigroup", "bank"),
    (2012383, "BlackRock", "index"), (2100119, "Vanguard Capital Management", "index"), (2100121, "Vanguard Portfolio Management", "index"), (93751, "State Street", "index"),
    (315066, "Fidelity (FMR)", "index"), (1214717, "Geode", "index"), (1374170, "Norges Bank", "index"),
]
BY_CIK = {c: (n, g) for c, n, g in ROSTER}
CIKS = [c for c, _n, _g in ROSTER]

HOLD_ROWS, MOVE_ROWS, OPT_ROWS = 25, 12, 12
BOARD_ROWS = 60
HIGH_CONVICTION_PCT = 5.0
DUST_USD, DUST_PCT = 1e6, 0.02      # a line under both, that moved less than the first, stays out of the table by stock (it is still counted on the boards)
MATRIX_N = 24
GRID_ROWS = 40
STOCK_COLUMNS = ["manager", "shares", "value_usd", "pct_of_book", "change_sh", "change_usd", "status"]


def r0(x):
    return None if x is None else int(round(x))


def r2(x):
    return None if x is None else round(x, 2)


def traded(pos):
    """pos = (ident, now, before, delta, comparable, life): did the manager buy or sell it (not: receive it, be paid out)?"""
    return bool(pos[4]) and pos[3] != 0 and not ((pos[5] == "new listing" and pos[2] <= 0) or (pos[5] == "gone" and pos[1] <= 0))


def overlap(a, b):
    """Two books' common share, percent: the sum of the smaller weight in each name both hold (weights in percent)."""
    small, big = (a, b) if len(a) <= len(b) else (b, a)
    return round(sum(min(w, big[t]) for t, w in small.items() if t in big), 1)


def documents(books, options, price, meta, label, mgr, filed, status, P, P0, generated, version):
    """-> (followed document, followed stocks document).

    books    {cik: [(ident, now, before, delta, comparable, life)]}, options {cik: [(ident, puts, calls, puts before, calls before)]}
    price    {ident: the filers' median price}, meta {ticker: {name, sector, ...}}, label {'#cusip': (issuer, class)}
    mgr      {cik: the manager's row in managers.json}, filed {cik: filing date of this quarter}, status(now, before, delta, comparable, life)"""
    def tick(i):
        return None if i.startswith("#") else i

    def name(i):
        return (meta.get(i) or {}).get("name") or (label.get(i) or ("", ""))[0]

    def fund_like(t):
        m = meta.get(t) or {}
        return bool(m.get("etf") or m.get("fund"))

    managers, late, stocks, weights = [], [], {}, {}
    sector = {}
    put_by, call_by = {}, {}
    for cik in CIKS:
        short, grp = BY_CIK[cik]
        m = mgr.get(cik)
        if not m or not m.get("n"):
            late.append({"cik": cik, "name": short, "group": grp, "why": "no holdings report for this quarter" if m else "files no holdings report under this number now"})
            continue
        total = m["value"] or 0
        conv = grp in CONVICTION
        book = books.get(cik) or []

        def line(p):
            px = price.get(p[0]) or 0.0
            return [tick(p[0]), name(p[0]), r0(p[1]), r0(p[1] * px), r2(100.0 * p[1] * px / total) if total else None, r0(p[3]), r0(p[3] * px), status(p[1], p[2], p[3], p[4], p[5])]
        by_value = sorted((p for p in book if p[1] > 0), key=lambda p: -p[1] * (price.get(p[0]) or 0.0))
        moved = [p for p in book if traded(p)]
        moved.sort(key=lambda p: -p[3] * (price.get(p[0]) or 0.0))
        buys = [p for p in moved if p[3] > 0]
        sells = [p for p in reversed(moved) if p[3] < 0]
        opt = []
        for i, pa, ca, pb, cb in options.get(cik) or []:
            px = price.get(i) or 0.0
            opt.append((i, pa * px, ca * px, pb * px, cb * px))
        opt.sort(key=lambda o: -max(o[1], o[2]))
        puts, calls = sum(o[1] for o in opt), sum(o[2] for o in opt)
        secs = {}
        for p in book:
            px = price.get(p[0]) or 0.0
            mm = meta.get(p[0]) or {}
            k = "ETFs and funds" if fund_like(p[0]) else (mm.get("sector") or "Not classified")
            e = secs.setdefault(k, [0.0, 0.0])
            e[0] += p[1] * px
            dv = p[3] * px if traded(p) else 0.0
            e[1] += dv
            if conv and k not in ("Not classified", "ETFs and funds") and dv:
                s = sector.setdefault(k, {"sector": k, "bought": 0.0, "sold": 0.0, "names": {}})
                s["bought" if dv > 0 else "sold"] += abs(dv)
                s["names"][p[0]] = s["names"].get(p[0], 0.0) + dv
        managers.append({"cik": cik, "name": short, "filer": m.get("name"), "group": grp, "conviction": conv, "value": m["value"], "n": m["n"], "bought": m["bought"], "sold": m["sold"],
                         "net": m["net"], "new": m["new"], "closed": m["closed"], "added": m["added"], "cut": m["cut"], "comparable": bool(m.get("comparable")), "filed": filed.get(cik),
                         "top10_pct": r2(100.0 * sum(p[1] * (price.get(p[0]) or 0.0) for p in by_value[:10]) / total) if total else None,
                         "puts_usd": r0(puts), "calls_usd": r0(calls), "n_moves": len(moved),
                         "holdings": [line(p) for p in by_value[:HOLD_ROWS]], "buys": [line(p) for p in buys[:MOVE_ROWS]], "sells": [line(p) for p in sells[:MOVE_ROWS]],
                         "options": [[tick(o[0]), name(o[0]), r0(o[1]), r0(o[2]), r0(o[3]), r0(o[4])] for o in opt[:OPT_ROWS]],
                         "sectors": sorted(([k, r0(v[0]), r0(v[1])] for k, v in secs.items()), key=lambda x: -x[1])})
        if conv:
            for i, pv, cv, _pb, _cb in opt:
                if tick(i):
                    if pv:
                        put_by.setdefault(i, []).append((pv, short))
                    if cv:
                        call_by.setdefault(i, []).append((cv, short))
        if conv and total:
            weights[cik] = {p[0]: 100.0 * p[1] * (price.get(p[0]) or 0.0) / total for p in by_value if tick(p[0]) and not fund_like(p[0])}
        for p in book:
            t = tick(p[0])
            if not t:
                continue
            px = price.get(t) or 0.0
            s = stocks.get(t)
            if s is None:
                mm = meta.get(t) or {}
                s = stocks[t] = {"n": mm.get("name") or "", "sec": mm.get("sector"), "ind": mm.get("industry"), "etf": fund_like(t), "px": r2(px), "life": p[5], "h": []}
            s["h"].append([cik, r0(p[1]), r0(p[1] * px), r2(100.0 * p[1] * px / total) if total else None, r0(p[3]), r0(p[3] * px), status(p[1], p[2], p[3], p[4], p[5])])
    order = sorted(managers, key=lambda m: -(m["value"] or 0))
    managers = order

    # one row a stock over the conviction managers; the S&P 500 is the funds that track it, taken together
    index = {}
    for t in SP500_FUNDS:
        for h in (stocks.get(t) or {"h": []})["h"]:
            e = index.setdefault(h[0], [0, 0, 0])
            e[0] += h[2] or 0
            e[1] += h[5] if h[6] in ("new", "added", "closed", "cut") else 0
            e[2] += 1
    rows = []
    for t, s in stocks.items():
        s["h"].sort(key=lambda h: (-(h[2] or 0), h[0]))
        r = {"t": t, "n": s["n"], "sec": s["sec"], "etf": s["etf"], "net": 0, "buy": 0, "sell": 0, "buyers": 0, "sellers": 0, "new": 0, "closed": 0, "holders": 0, "value": 0,
             "max_pct": None, "big": 0, "who_in": [], "who_out": [], "who_new": [], "who_closed": [], "life": s["life"]}
        for cik, _sh, val, pct, _dsh, dusd, st in s["h"]:
            short, grp = BY_CIK[cik]
            if grp not in CONVICTION:
                continue
            if val:
                r["holders"] += 1
                r["value"] += val
                if pct is not None and (r["max_pct"] is None or pct > r["max_pct"][1]):
                    r["max_pct"] = (short, pct)
                r["big"] += 1 if (pct or 0) >= HIGH_CONVICTION_PCT else 0
            if st in ("new", "added") and dusd:
                r["buy"] += dusd
                r["buyers"] += 1
                r["who_in"].append((dusd, short))
                if st == "new":
                    r["new"] += 1
                    r["who_new"].append((dusd, short))
            elif st in ("closed", "cut") and dusd:
                r["sell"] -= dusd
                r["sellers"] += 1
                r["who_out"].append((dusd, short))
                if st == "closed":
                    r["closed"] += 1
                    r["who_closed"].append((dusd, short))
        r["net"] = r["buy"] - r["sell"]
        r["who_in"] = [n for _v, n in sorted(r["who_in"], reverse=True)[:6]]
        r["who_new"] = [n for _v, n in sorted(r["who_new"], reverse=True)[:6]]
        r["who_out"] = [n for _v, n in sorted(r["who_out"])[:6]]
        r["who_closed"] = [n for _v, n in sorted(r["who_closed"])[:6]]
        r["max_pct"] = [r["max_pct"][0], r["max_pct"][1]] if r["max_pct"] else None
        rows.append(r)
    real = [r for r in rows if not r["etf"] and not r["life"]]
    sp = [(BY_CIK[c][0], v, dv, by[c]) for by in ({m["cik"]: m["value"] or 0 for m in managers},) for c, (v, dv, _n) in index.items() if BY_CIK[c][1] in CONVICTION]
    ins, outs = sorted((x for x in sp if x[2] > 0), key=lambda x: -x[2]), sorted((x for x in sp if x[2] < 0), key=lambda x: x[2])
    big = max((x for x in sp if x[3]), key=lambda x: x[1] / x[3], default=None)
    sp500 = {"t": "S&P 500", "n": "the funds that track it: " + ", ".join(t for t in SP500_FUNDS if t in stocks), "sec": None, "etf": True, "life": None, "buy": sum(x[2] for x in ins), "sell": -sum(x[2] for x in outs),
             "net": sum(x[2] for x in sp), "buyers": len(ins), "sellers": len(outs), "new": None, "closed": None, "holders": sum(1 for x in sp if x[1] > 0), "value": sum(x[1] for x in sp),
             "max_pct": [big[0], r2(100.0 * big[1] / big[3])] if big and big[1] else None, "big": sum(1 for x in sp if x[3] and 100.0 * x[1] / x[3] >= HIGH_CONVICTION_PCT),
             "who_in": [x[0] for x in ins[:6]], "who_out": [x[0] for x in outs[:6]], "who_new": [], "who_closed": []}

    def top(pool, k, n=BOARD_ROWS):
        return sorted(pool, key=k)[:n]
    boards = {"bought": top((r for r in real if r["net"] > 0), lambda r: -r["net"]), "sold": top((r for r in real if r["net"] < 0), lambda r: r["net"]),
              "started": top((r for r in real if r["new"] >= 2), lambda r: (-r["new"], -r["buy"])), "left": top((r for r in real if r["closed"] >= 2), lambda r: (-r["closed"], -r["sell"])),
              "more_buyers": top((r for r in real if r["buyers"] + r["sellers"] >= 5 and r["buyers"] > r["sellers"]), lambda r: (-(r["buyers"] - r["sellers"]), -r["net"])),
              "more_sellers": top((r for r in real if r["buyers"] + r["sellers"] >= 5 and r["sellers"] > r["buyers"]), lambda r: (-(r["sellers"] - r["buyers"]), r["net"])),
              "most_held": top(real, lambda r: (-r["holders"], -r["value"])), "big_bets": top((r for r in real if r["big"] >= 1), lambda r: (-r["big"], -r["value"])),
              "largest": sorted((r for r in real if (meta.get(r["t"]) or {}).get("cap")), key=lambda r: -meta[r["t"]]["cap"])[:BOARD_ROWS],
              "etfs_bought": top((r for r in rows if r["etf"] and r["net"] > 0), lambda r: -r["net"], 30), "etfs_sold": top((r for r in rows if r["etf"] and r["net"] < 0), lambda r: r["net"], 30)}

    def options_board(by):
        out = [{"t": t, "n": name(t), "usd": r0(sum(v for v, _ in lst)), "managers": len(lst), "who": [n for _v, n in sorted(lst, reverse=True)[:6]]} for t, lst in by.items()]
        return sorted(out, key=lambda o: -o["usd"])[:40]
    secs = []
    for s in sector.values():
        names = sorted(s["names"].items(), key=lambda kv: -kv[1])
        secs.append({"sector": s["sector"], "bought": r0(s["bought"]), "sold": r0(s["sold"]), "net": r0(s["bought"] - s["sold"]),
                     "bought_most": [t for t, v in names[:4] if v > 0 and tick(t)], "sold_most": [t for t, v in reversed(names[-4:]) if v < 0 and tick(t)]})
    secs.sort(key=lambda s: -s["net"])

    pickers = [m for m in managers if m["group"] in ("value", "activist", "growth", "ai", "macro") and m["cik"] in weights and m["n"] >= 5]
    pairs = []
    for i, a in enumerate(pickers):
        for b in pickers[i + 1:]:
            o = overlap(weights[a["cik"]], weights[b["cik"]])
            if o >= 5:
                pairs.append([a["name"], b["name"], o, a["cik"], b["cik"]])
    pairs.sort(key=lambda p: -p[2])
    grid = [m for m in pickers if m["n"] <= 300][:MATRIX_N]
    matrix = {"names": [m["name"] for m in grid], "ciks": [m["cik"] for m in grid],
              "pct": [[None if a is b else overlap(weights[a["cik"]], weights[b["cik"]]) for b in grid] for a in grid]}

    # who holds what: the names most of those books share, one cell a manager (percent of its book, what it did)
    place = {m["cik"]: k for k, m in enumerate(grid)}
    seen = []
    for t, s in stocks.items():
        if s["etf"]:
            continue
        cells = [None] * len(grid)
        for h in s["h"]:
            if h[0] in place and (h[2] or h[6] == "closed"):
                cells[place[h[0]]] = [h[3], h[6]]
        n = sum(1 for c in cells if c and c[1] != "closed")
        if n >= 2:
            seen.append((-n, -sum(c[0] or 0 for c in cells if c), t, cells))
    seen.sort(key=lambda x: x[:3])
    held = {"names": matrix["names"], "ciks": matrix["ciks"], "rows": [[t, stocks[t]["n"], -n, cells] for n, _p, t, cells in seen[:GRID_ROWS]]}

    conv = [m for m in managers if m["conviction"]]
    both = [m for m in conv if m["comparable"]]
    doc = {"engine": "justhodl-institutions", "schema": SCHEMA, "version": version, "generated_at": generated, "period": P, "prior": P0,
           "note": "Followed managers read from the same filings, prices and rules as every other 13F filer. A dollar change is a change in shares times the median price filers report. "
                   "New listings and delisted names are not counted as buying or selling. Banks and index houses hold mostly for clients and indexes, so the boards leave them out. "
                   "Puts and calls are sized by the shares they cover, not by what was paid.",
           "groups": [{"id": g, "label": lab, "conviction": c, "managers": sum(1 for m in managers if m["group"] == g)} for g, lab, c in GROUPS],
           "totals": {"followed": len(ROSTER), "reported": len(managers), "conviction": len(conv), "conviction_in_both": len(both), "value": sum(m["value"] or 0 for m in conv),
                      "bought": sum(m["bought"] or 0 for m in both), "sold": sum(m["sold"] or 0 for m in both), "net": sum(m["net"] or 0 for m in both),
                      "puts": sum(m["puts_usd"] or 0 for m in conv), "calls": sum(m["calls_usd"] or 0 for m in conv)},
           "columns": ["ticker", "name", "shares", "value_usd", "pct_of_book", "change_sh", "change_usd", "status"],
           "option_columns": ["ticker", "name", "puts_usd", "calls_usd", "puts_before_usd", "calls_before_usd"],
           "managers": managers, "late": late, "sp500": sp500, "boards": boards, "sectors": secs, "puts": options_board(put_by), "calls": options_board(call_by),
           "pairs": pairs[:80], "matrix": matrix, "held": held}
    kept = {}
    for t, s in stocks.items():
        h = [x for x in s["h"] if BY_CIK[x[0]][1] != "index" and ((x[2] or 0) >= DUST_USD or abs(x[5] or 0) >= DUST_USD or (x[3] or 0) >= DUST_PCT)]
        if h:
            kept[t] = {**s, "h": h}
    sdoc = {"engine": "justhodl-institutions", "schema": STOCKS_SCHEMA, "version": version, "generated_at": generated, "period": P, "prior": P0,
            "managers": {str(m["cik"]): {"name": m["name"], "group": m["group"], "conviction": m["conviction"], "value": m["value"], "n": m["n"], "comparable": m["comparable"]} for m in managers},
            "columns": STOCK_COLUMNS, "stocks": kept,
            "left_out": "index houses, and lines under $1 million and 0.02% of the manager's book that moved by less than $1 million"}
    return doc, sdoc
