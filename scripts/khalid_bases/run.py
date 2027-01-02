"""Khalid's best setup, every day: who is still in a long tight base, who just broke out on volume, who is testing the old top, who held it, who has
already gone and who failed, in US stocks and funds, stock indexes, commodities, currencies and coins.

"This is my best set ups that i want you to look for in khalid engine that looks for best opportunities" (Jan 2 2027).

Reads   khalid-base-bank/v1/ (private; bank.py, once a month), the day files since then, filings' sales, market values, fund share counts,
        the other markets' closes, and the one buy switch (aws/shared/copp_gate.py): while it is closed for a name, the name is a watch, never a buy
Writes  data/khalid-bases.json, data/khalid-bases/charts.json, data/khalid-bases/history.json.  Nothing trades."""
import json
import os
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.join(ROOT, "aws", "shared")]
import numpy as np  # noqa: E402

import copp_gate  # noqa: E402
import industry_etf_catalog as C  # noqa: E402
import kb_build as B  # noqa: E402
import kb_cond as Q  # noqa: E402
import kb_core as K  # noqa: E402
import kb_markets as X  # noqa: E402
import kb_tape as M  # noqa: E402
from kb_store import BANK, DATA, OUT, Store  # noqa: E402

VERSION, T0 = "1.0.0", time.time()
ISSUERS = ("ishares", "ssga", "invesco", "proshares", "direxion")
SOURCES = [{"name": "Sharadar", "url": "https://sharadar.com/", "note": "Prices, volume and filed sales of every US stock and fund since December 31, 1997, companies that no longer trade included"},
           {"name": "BlackRock, State Street, Invesco", "url": "https://www.ishares.com/", "note": "Shares outstanding of the industry and sector funds, from the issuers' own files"},
           {"name": "The Copp switch", "url": "/khalid.html#bases", "note": "One reading for every engine: S&P 500, sector fund, the name itself and the dollar"},
           {"name": "Financial Modeling Prep, Binance", "url": "/world-indices.html", "note": "Closes of stock indexes abroad, commodities and currencies; coins with their dollars traded"}]


def say(*a):
    print(*a, "%ds" % (time.time() - T0), flush=True)


def universe(tickers, etfs):
    """who belongs here: common shares (no blank-check companies) and plain exchange-traded funds (none that multiply or bet against)"""
    import re
    blank = re.compile(r"\b(ACQUISITION|ACQUISITIONS|BLANK CHECK|SPAC)\b.*\b(CORP|INC|LTD|CO|COMPANY|LP|HOLDINGS|I|II|III|IV|V)\b|\bBLANK CHECKS?\b", re.I)
    gear = re.compile(r"\b(2X|3X|4X|1\.5X|ULTRA|ULTRAPRO|ULTRASHORT|LEVERAGED|INVERSE|BEAR|SHORT (S&P|QQQ|DOW|RUSSELL|MSCI|BITCOIN|ETHER|OIL|HIGH|20|7)|DAILY TARGET|COVERED CALL|BUFFER|VIX)\b", re.I)
    i, e = {n: k for k, n in enumerate(tickers["columns"])}, {n: k for k, n in enumerate(etfs["cols"] if "cols" in etfs else etfs["columns"])}
    known, out = {x[e["t"]]: x for x in etfs["rows"]}, {}
    for x in tickers["rows"]:
        tb, t, cat, name = x[i["table"]], x[i["ticker"]], x[i["category"]] or "", x[i["name"]] or ""
        if tb == "SEP" and "Common Stock" in cat and "Warrant" not in cat and not blank.search(name) and (x[i["sicindustry"]] or "") != "Blank Checks":
            out["sep", t] = {"n": name, "k": "stock", "se": x[i["sector"]], "ind": x[i["industry"]], "ok": True}
        elif tb == "SFP" and (cat in ("ETN", "ETD", "ETC") or "ETF" in cat):
            f = known.get(t)
            lev = f and f[e["lev"]]
            if gear.search(name) or (f and (f[e["bear"]] or (isinstance(lev, (int, float)) and abs(lev) >= 1.25) or gear.search(f[e["n"]] or ""))):
                continue
            out["sfp", t] = {"n": (f and f[e["n"]]) or name, "k": "etf", "se": None, "ind": (f and (f[e["focus"]] or f[e["cat"]])) or None, "ok": True}
    return out


def nice(name):
    """FILINGS WRITE IN CAPITALS: a readable company name"""
    if name.upper() != name:
        return name
    keep = {"INC": "Inc", "CORP": "Corp", "LTD": "Ltd", "CO": "Co", "PLC": "plc", "LLC": "LLC", "LP": "LP", "SA": "SA", "NV": "NV", "AG": "AG", "SE": "SE", "ETF": "ETF", "USA": "USA", "US": "US", "II": "II", "III": "III", "IV": "IV", "OF": "of", "AND": "and", "THE": "the"}
    w = [keep.get(x, x if len(x) <= 3 and not any(v in x for v in "AEIOUY") else x.capitalize()) for x in name.split()]
    return (w[0][:1].upper() + w[0][1:] + " " + " ".join(w[1:])).strip()


def fund_counts(s):
    """{fund: [(day, NAV, shares)]}: since each fund's first day where the issuer's own file has it, and the site's daily ledgers after that"""
    out = {t: [tuple(x[:3]) for x in v] for t, v in (s.js(BANK + "funds.json.gz", True) or {}).items() if isinstance(v, list)}
    want = set(C.all_etfs())
    for name, d in s.many("data/warm/etf-bank/ledger/%s.json.gz" % n for n in ISSUERS).items():
        for t, f in ((d or {}).get("funds") or {}).items():
            if t in want:
                old = out.get(t, [])
                last = old[-1][0] if old else ""
                out[t] = old + sorted((x[0], x[1], x[2]) for x in f.get("rows") or [] if x[0] and x[0] > last)
    return {t: v for t, v in out.items() if len(v) > 60}


def main():
    s = Store()
    etfs, tickers, actions, order_, falls = (s.js(k) for k in ("data/smart-money-footprints/etfs.json", "sharadar-bank/tickers.json.gz", "sharadar-bank/actions.json.gz", "data/stock-order.json", BANK + "falls.json.gz"))
    who, rows, charts, day = universe(tickers, etfs), [], {}, {}
    eps = {}
    wb = s.js("copp-gate-bank/v1/weekly.json.gz", True) or {"weeks": [], "names": {}}       # five years of weekly closes, kept by the Copp switch
    friday = [copp_gate.iso(w + 4) for w in wb["weeks"]]
    weeks = {t: [(friday[i + k], v) for k, v in enumerate(c) if v is not None and friday[i + k] <= wb["day"]] for t, (i, c) in wb["names"].items()}
    for kind in ("sep", "sfp"):
        bank = s.npz(BANK + "bank-%s.npz" % kind)
        last = str(bank["last"])
        pre = "sharadar-bank/%s/d/" % kind
        ks = [k for y in range(int(last[:4]), time.gmtime().tm_year + 1) for k in s.keys("%s%d/" % (pre, y), "%s%d/%s.json.gz" % (pre, y, last) if str(y) == last[:4] else None)]
        days = sorted(k[-18:-8] for k in ks)
        D = K.dense(bank)
        if days:
            got = s.many(ks)
            tail = {k[-18:-8]: got[k] or {} for k in ks}
            M.extend(D, days, tail, *M.since(actions["rows"], last, days[-1]))
        day[kind] = days[-1] if days else last
        r, c, run = B.scan(D, lambda t, kind=kind: who.get((kind, str(t))))
        B.doubles(r, D, weeks)
        eps.update({t: bank["ep"][i] for i, t in enumerate(D["names"])})
        if kind == "sep":
            months, running = D["months"], run
        for x in r:
            x["n"] = nice(x["n"])
        rows += r
        charts.update(c)
        close = {str(t): D["c"][i, -1] for i, t in enumerate(D["names"])} if kind == "sep" else dict(close, **{str(t): D["c"][i, -1] for i, t in enumerate(D["names"])})
        say(kind, "to", day[kind], len(r), "names in the setup")
    as_of = min(day.values())
    # ---- markets with closes only, and coins
    series, label = {}, {}
    wi, cm = s.js("data/world-indices.json"), s.js("data/commodity-monitor.json")
    lists = [("index", "world-indices-bank/", {m["sym"]: m["name"] for m in wi["markets"] if m.get("sym") and m.get("basis") == "index" and m["sym"] != "^GSPC"}),
             ("commodity", "data/warm/commodity-monitor/", {m["sym"]: m["name"] for m in cm["rows"] if m["sym"] not in ("ESUSD", "DXUSD")}), ("currency", "asset-returns-bank/", X.FX)]
    import urllib.parse
    for k, root, names in lists:
        docs = s.many(root + urllib.parse.quote(t, safe="") + ".json.gz" for t in names)
        for t, n in names.items():
            d = docs[root + urllib.parse.quote(t, safe="") + ".json.gz"]
            v = [(x[0], x[1], None) for x in (d or {}).get("rows") or [] if x[1]]
            if len(v) > 800:
                series[t], label[t] = v, {"n": n, "k": k, "se": None, "ind": None, "ok": True}
    import crypto_bank as cb
    coin = X.coins(s.js("crypto-lab-bank/v1/binance.json.gz"), lambda k, x: cb.is_share(k, x["s"]) or not cb.is_coin(k.split("#")[0]))
    for (sr, lb, fl) in ((series, label, 0), (coin, {t: {"n": t, "k": "coin", "se": None, "ind": None, "ok": True} for t in coin}, 1e5)):
        D = X.monthly(sr)
        r, c, _ = B.scan(D, lambda t, lb=lb: lb.get(str(t)), fl)
        B.doubles(r, D, {x["t"]: X.weeks(sr[x["t"]]) for x in r})
        rows += r
        charts.update({("coin:" if x["k"] == "coin" else "") + x["t"]: c[x["t"]] for x in r})
    say(len(series), "other markets,", len(coin), "coins;", len(rows), "rows in all")
    # ---- what he asked for beside the shape
    gate = copp_gate.load(s.c)
    spans, spy = falls["spans"], np.array([[np.nan if v is None else v for v in q] for q in falls["spy"]])
    counts = fund_counts(s)
    flows = {t: Q.creations(v) for t, v in counts.items()}
    fresh = {t: v[-1][0] for t, v in counts.items()}
    lead, caps = set(order_["leaders"]), order_["caps_musd"]
    listed = [x for x in rows if x["k"] == "stock"]
    sf1 = s.many("sharadar-bank/sf1/t/%s.json.gz" % x["t"].replace("/", "_") for x in listed)
    memo = {}
    import datetime as dt

    def num(d):
        return dt.date.fromisoformat(d).toordinal()
    for x in rows:
        t = x["t"]
        if x["k"] in ("stock", "etf"):
            ep = eps.get(t)
            if ep is not None:
                x["firm"], x["fast"], x["nf"] = Q.firm_fast(ep, spy, spans, as_of, num)
                x["firm"], x["fast"] = B.r(x["firm"]), B.r(x["fast"])
        if x["k"] == "stock":
            x["lead"], x["cap"] = t in lead, caps.get(t) or caps.get(t.replace(".", "-"))
            v = sf1.get("sharadar-bank/sf1/t/%s.json.gz" % t.replace("/", "_"))
            if v:
                g, net = B.sales(v, as_of)
                x["sales"], x["profit"] = B.r(g, 1), None if net is None else net > 0
            fs = tuple(f for f in Q.funds_of(x["ind"], x["se"], flows) if (num(as_of) - num(fresh[f])) < 12)
            if fs:
                if fs not in memo:
                    memo[fs] = Q.money(flows, fs, months)
                a, b = memo[fs][0][-1], memo[fs][1][-1]
                x["fund"], x["mon"], x["monr"] = ", ".join(fs), B.r(100 * a, 1), B.r(100 * b, 0)
        elif x["k"] == "etf" and t in flows and (num(as_of) - num(fresh[t])) < 12:
            a, b = Q.money(flows, (t,), months)
            x["fund"], x["mon"], x["monr"] = t, B.r(100 * a[-1], 1), B.r(100 * b[-1], 0)
        g = gate.of(t, None if x["k"] in ("stock", "etf") else "outside")
        x.update(open=g["open"], by=g["by"], why=g["why"], spx=g.get("spx"), sector=g.get("sector"), own=g.get("own"), dxy=g.get("dxy"), sf=g.get("fund"))
        x["signs"], x["of"] = B.signs(x)
    rows = B.order(rows)
    # ---- what moved since the last run
    old, moved = s.js(OUT, True) or {}, []
    if old.get("rows"):
        i = {c: k for k, c in enumerate(old["cols"])}
        was = {(x[i["k"]], x[i["t"]]): x[i["st"]] for x in old["rows"]}
        moved = [[x["t"], x["k"], was.get((x["k"], x["t"])), x["st"]] for x in rows if was.get((x["k"], x["t"])) != x["st"] and x["st"] in ("held", "testing", "breakout", "failed")]
        if old.get("as_of") == as_of:
            moved = old.get("moved") or []
    fall = spans[-1] if spans and spans[-1]["open"] else None
    bench = {"t": "SPY", "n": "S&P 500", "k": "etf", "px": B.sig(close["SPY"]), "firm": 1.0, "spx": copp_gate.WORD.get(gate.spx.get("s")), "own": copp_gate.WORD.get(gate.spx.get("s")), "dxy": copp_gate.WORD.get(gate.dxy.get("s"))}
    n = {st: {k: sum(1 for x in rows if x["st"] == st and x["k"] == k) for k in ("stock", "etf", "index", "commodity", "currency", "coin")} for st in B.ORDER}
    if sum(n["base"].values()) < 100:
        raise SystemExit("only %s names in a base: yesterday's page stays" % n["base"])
    doc = dict(B.table(rows), engine="justhodl-khalid-bases", version=VERSION, generated_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), as_of=as_of, month=months[-1], month_days=int(running), counts=n, moved=moved,
               spx=[bench.get(c) for c in COLS_], gate=dict(gate.market(), **{k: {q: v.get(q) for q in ("s", "since", "v", "w")} for k, v in (("spx", gate.spx), ("dxy", gate.dxy))}), fall=fall, why=B.WHY, floor=B.FLOOR, rules=dict(K.RULES, lengths=list(K.LENGTHS)), sources=SOURCES, seconds=round(time.time() - T0, 1))
    print("charts KB", s.put(DATA + "charts.json", charts) // 1000)
    hist = s.js(DATA + "history.json", True) or {"days": []}
    hist["days"] = [x for x in hist["days"] if x[0] < as_of] + [[as_of] + [sum(n[st].values()) for st in B.ORDER]]
    hist["cols"] = ["day"] + list(B.ORDER)
    s.put(DATA + "history.json", hist)
    print("document KB", s.put(OUT, doc) // 1000)
    say("done", json.dumps({k: sum(v.values()) for k, v in n.items()}))
    return doc


COLS_ = B.COLS
if __name__ == "__main__":
    main()
