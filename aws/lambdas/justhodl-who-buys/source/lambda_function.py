"""justhodl-who-buys - who is buying: company insiders since 2008 and big funds since 2013, beside retail traders.

Khalid, 2026-12-24 00:10 UTC: "Anymore critical data we need to get ... especially institutional data and institutional buying and
selling and rtf buying and selling ... etf stock buying and selling".

Reads
  sharadar-bank/ (private; Sharadar bundle, licensed to Khalid for personal use): insider trades by month filed, 13F holders by
      quarter, month-end prices and market values of every US stock incl. dead ones, S&P 500 members by day
  data/market-map.json, data/retail-flow.json, data/portfolio-engine.json: names' sectors and size, retail state, his holdings
Writes (derived reads only: shares, counts, ranks and states, never a licensed row)
  data/who-buys.json            today's readings and board (S&P 500 first), funds, the tested record
  data/who-buys/history.json    month by month since 2008 and quarter by quarter since 2013, with the change on a year
  data/who-buys/s/<T>.json      one company's record
  sharadar-bank/m/insiders.json.gz   (private) people counted per company and month, so old months are read once
Starts nothing and logs no signal."""
from __future__ import annotations
try:  # the site's sign-in door (aws/shared/jh_pass)
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
import time
import urllib.parse

import sharadar_bank as SB
import strict_test as S
import wb_build as B

ENGINE = "justhodl-who-buys"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/who-buys.json"
HIST = "data/who-buys/history.json"
ONE = "data/who-buys/s/%s.json"
INS = "sharadar-bank/m/insiders.json.gz"
FIRST_INS, FIRST_FUND = "2008-01", "2013-06"
SOURCE = [
    {"name": "Insider trades: SEC Form 4", "url": "https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets",
     "note": "Officers and directors trading their own company's stock on the open market, by the month filed."},
    {"name": "Big funds: SEC Form 13F", "url": "https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets",
     "note": "Every manager with $100 million or more, each quarter, filed up to 45 days after it ends."},
    {"name": "Sharadar", "url": "https://sharadar.com/", "note": "Both filings, prices and S&P 500 members including companies that no "
     "longer exist, from your Sharadar bundle. The data stays private; this page shows reads made from it."},
]


def load(s3, key):
    return SB.get_json(s3, key, None)


def put(s3, key, obj):
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(obj, separators=(",", ":"), allow_nan=False).encode(),
                  ContentType="application/json", CacheControl="no-cache")


def r3(x):
    return None if x is None else round(x, 3)


def r4(x):
    return None if x is None else round(x, 4)


def keys(s3, prefix):
    out, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix}
        if tok:
            kw["ContinuationToken"] = tok
        r = s3.list_objects_v2(**kw)
        out += [o["Key"] for o in r.get("Contents") or []]
        tok = r.get("NextContinuationToken")
        if not tok:
            return out


def insiders(s3, last):
    """{month: {ticker: [buyers, sellers, $, $]}}; months older than two are read once and kept"""
    kept = load(s3, INS) or {}
    ins = kept.get("m") if kept.get("v") == B.VERSION else None
    ins = ins or {}
    want = [m for m in B.months(FIRST_INS, last) if m not in ins or m >= B.ym_add(last, -2)]

    def one(m):
        d = load(s3, "sharadar-bank/sf2/m/%s.json.gz" % m)
        return m, B.insider_month(d["columns"], d["rows"]) if d and d.get("rows") else None
    with ThreadPoolExecutor(6) as ex:
        for m, x in ex.map(one, want):
            if x is not None:
                ins[m] = x
    SB.put_json(s3, INS, {"v": B.VERSION, "m": ins})
    return ins


def month_prices(s3, kind, only=None, col=1):
    d = load(s3, "sharadar-bank/m/%s.json.gz" % kind) or {}
    out = {}
    for t, m in (d.get("t") or {}).items():
        if only is None or t in only:
            out[t] = {k: v[col] for k, v in m.items() if v[col]}
    return out, d.get("as_of")


def members_fn(doc):
    ch = sorted(doc.get("changes") or [], key=lambda x: x[0], reverse=True)
    now, cache = set(doc["current"]), {}

    def at(m):
        if m not in cache:
            day, cur = m + "-31", set(now)
            for d, action, t, *_ in ch:
                if d <= day:
                    break
                (cur.discard if action == "added" else cur.add)(t)
            cache[m] = cur
        return cache[m]
    return at


def yoy(rows, i, lag):
    by = {r[0]: r[i] for r in rows}
    return [None if (r[i] is None or by.get(lag(r[0])) is None) else r4(r[i] - by[lag(r[0])]) for r in rows]


def build(s3, now):
    t0 = time.time()
    sp_doc = load(s3, "sharadar-bank/sp500.json")
    if not sp_doc or len(sp_doc.get("current") or []) < 480:
        raise RuntimeError("no S&P 500 member list in the Sharadar bank")
    members = members_fn(sp_doc)
    this_m = now.strftime("%Y-%m")
    ins = insiders(s3, this_m)
    if len(ins) < 60:
        raise RuntimeError("only %d months of insider trades in the bank" % len(ins))
    mcap, _ = month_prices(s3, "mcap")
    # ---- big funds, quarter by quarter
    qk = sorted(k.split("/")[-1][:10] for k in keys(s3, "sharadar-bank/sf3a/"))
    fund, tot, moves = {}, {}, {}
    prev_n = 0
    for q in qk:
        if q[:7] < FIRST_FUND:
            continue
        b = load(s3, "sharadar-bank/sf3b/%s.json.gz" % q) or {}
        n = len(b.get("rows") or [])
        if n < 0.8 * prev_n or n < 1000:          # a quarter still being filed
            continue
        prev_n = n
        a = load(s3, "sharadar-bank/sf3a/%s.json.gz" % q)
        fund[q] = B.fund_quarter(a["columns"], a["rows"], n, {t: x.get(q[:7]) for t, x in mcap.items()})
        tot[q] = dict(B.fund_totals(a["columns"], a["rows"]), filers=n)
        moves[q] = (load(s3, "sharadar-bank/holders/%s.json.gz" % q) or {}).get("t") or {}
    quarters = [q for q in sorted(fund) if moves[q]]          # the first quarter has nothing to compare with
    if len(quarters) < 8:
        raise RuntimeError("only %d quarters of fund moves in the bank" % len(quarters))
    # ---- the market month by month
    big = {}
    for t, x in mcap.items():
        for m, v in x.items():
            if v >= B.RULE["small_cap_m"]:
                big.setdefault(m, set()).add(t)
    last_big = max(big)
    names_big = lambda m: big.get(m) or big.get(last_big if m > last_big else "", set())  # noqa: E731
    mm, win = [], {}
    for m in B.months(B.ym_add(FIRST_INS, 2), this_m):
        w = win[m] = B.insider_window(ins, m)
        a, na = B.buy_share(w, members(m))
        b, nb = B.buy_share(w, names_big(m))
        mm.append([m, r4(a), r4(b), sum(1 for t in names_big(m) if B.is_cluster(w.get(t))), na, nb])
    qq = []
    for q in quarters:
        mem = members(q[:7])
        nb = [x for t in mem for x in [B.net_buy(moves[q].get(t))] if x is not None]
        hedge = [x[2] for t in mem for x in [fund[q].get(t)] if x and x[2] is not None]
        own = sorted(x[1] for t in mem for x in [fund[q].get(t)] if x and x[1] is not None)
        etf = fund[q].get("SPY")
        qq.append([q[:7], r4(sum(1 for x in nb if x > 0.5) / len(nb)) if nb else None, r4(sum(hedge) / len(hedge)) if hedge else None,
                   r4(own[len(own) // 2]) if own else None, r4(etf[2]) if etf else None, tot[q]["filers"],
                   r4(B.net_buy(moves[q].get("SPY")))])
    ylag, qlag = (lambda m: B.ym_add(m, -12)), (lambda m: B.ym_add(m, -12))
    # ---- tests, on names and prices as they were
    px, px_asof = month_prices(s3, "sep")
    spy, _ = month_prices(s3, "sfp", {"SPY"})
    spy = spy.get("SPY") or {}
    last_test = B.ym_add(px_asof[:7], -2) if px_asof else this_m        # the last whole month's return

    def fund_at(m, names):
        q = B.quarter_for(m, quarters)
        return B.change(moves, q, names) if q else None

    fcache = {}

    def parts(m):
        if m not in fcache:
            ch = fund_at(m, members(m))
            fcache[m] = B.fifths(ch) if ch and len(ch) >= 200 else None
        return fcache[m]
    im = [m for m in B.months("2008-03", last_test) if m in win]
    fm = [m for m in im if parts(m)]
    clus = lambda names: lambda m: [t for t in names(m) if B.is_cluster(win[m].get(t))]  # noqa: E731
    tests = [
        ("cluster", "S&P 500: two or more insiders buying", im, members, clus(members),
         "two or more officers or directors bought in three months and more bought than sold; held a month, equal parts", "stocks"),
        ("cluster_all", "Every company over $300M: two or more insiders buying", im, names_big, clus(names_big),
         "the same rule among all US companies worth $300 million or more at the time", "theme"),
        ("arriving", "S&P 500: big funds arriving", fm, members, lambda m: parts(m)[0],
         "the fifth whose holders grew most over a year among funds that filed both times, from two month-ends after the quarter", "stocks"),
        ("leaving", "S&P 500: big funds leaving", fm, members, lambda m: parts(m)[1], "the fifth where it fell most", "stocks"),
        ("both", "S&P 500: insiders buying and big funds arriving", fm, members,
         lambda m: [t for t in parts(m)[2] if B.is_cluster(win[m].get(t))], "insiders buying, among the half with more fund holders", "stocks")]
    record = {}
    for key, name, ms, names, pick, note, kind in tests:
        rows = B.test_rows(ms, names, pick, px)
        rec = S.strict_record(rows, kind=kind, survivor="free", note=note)
        rec.update(name=name, label=S.LABEL.get(rec["verdict"]),
                   avg_picks=round(sum(len(r[1]) for r in rows) / max(1, sum(1 for r in rows if r[1]))) if rows else 0)
        record[key] = rec
    timing = {"insiders": B.after_readings([(r[0], r[1]) for r in mm if r[0] <= last_test], spy, "2010-01"),
              "insiders_all": B.after_readings([(r[0], r[2]) for r in mm if r[0] <= last_test], spy, "2010-01")}
    del px
    # ---- today
    mk = {x["t"]: x for x in (load(s3, "data/market-map.json") or {}).get("tiles") or [] if x.get("t")}
    rf = {x[0]: x[12] for x in (load(s3, "data/retail-flow.json") or {}).get("tiles") or [] if isinstance(x, list) and len(x) > 12}
    held = [(a or {}).get("s") for a in (load(s3, "data/portfolio-engine.json") or {}).get("assets") or []]
    held = {h for h in held if h and h not in ("BTC", "ETH", "BILL")}
    tk = load(s3, "sharadar-bank/tickers.json.gz") or {}
    ci = {c: i for i, c in enumerate(tk.get("columns") or [])}
    info = {}
    for r in tk.get("rows") or []:
        if r[ci["table"]] in ("SEP", "SFP") and str(r[ci["isdelisted"]]).upper() != "Y":
            info[r[ci["ticker"]]] = (r[ci["name"]], r[ci["table"]])
    mem = members(this_m)
    w = win[this_m] if len(ins.get(this_m) or {}) or this_m in win else win[max(win)]
    lastq = quarters[-1]
    mv = moves[lastq]
    chy = B.change(moves, lastq, mem)
    ranks = sorted(chy.values())
    board = []
    for t in sorted(mem | {h for h in held if h in info and info[h][1] == "SEP"}):
        f, x = fund[lastq].get(t), w.get(t)
        cy = B.change(moves, lastq, [t]).get(t)
        x4 = mv.get(t) or [0] * 8
        rk = B.pct_rank(ranks, cy)
        si, sf = B.insider_state(x), B.fund_state(rk)
        tile = mk.get(t) or mk.get(t.replace(".", "-")) or {}
        board.append({"t": t, "name": (info.get(t) or (None,))[0], "sector": tile.get("s"),
                      "mc": round(tile["mc"] / 1e9, 1) if tile.get("mc") else round((mcap.get(t) or {}).get(last_big, 0) / 1e3, 1) or None,
                      "sp500": t in mem, "held": t in held, "ib": x[0] if x else 0, "is": x[1] if x else 0, "ins": si,
                      "fy": r3(cy), "nb": r3(B.net_buy(x4)), "mv": x4[2:6], "frk": r3(rk), "fund": sf, "own": r3(f[1]) if f else None,
                      "retail": rf.get(t), "read": B.read(si, sf)})
    board.sort(key=lambda r: -(r["mc"] or 0))
    # ---- funds (ETFs) the big filers hold
    etfs = []
    for t, f in fund[lastq].items():
        if (info.get(t) or (None, None))[1] != "SFP" or f[0] < 0.01:
            continue
        cy, x4 = B.change(moves, lastq, [t]).get(t), mv.get(t) or [0] * 8
        etfs.append({"t": t, "name": info[t][0], "h": r3(f[0]), "fy": r3(cy), "nb": r3(B.net_buy(x4)), "mv": x4[2:6], "put": r3(f[2]), "held": t in held,
                     "retail": rf.get(t)})
    etfs.sort(key=lambda r: (r["t"] != "SPY", -r["h"]))
    etfs = etfs[:200]
    hist = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
            "months_fields": ["month", "S&P 500: share of companies with insiders net buying", "all over $300M: the same",
                              "companies with two or more insiders buying", "S&P 500 companies with trades", "all with trades",
                              "S&P 500 change on a year", "all change on a year"],
            "months": [r + [a, b] for r, a, b in zip(mm, yoy(mm, 1, ylag), yoy(mm, 2, ylag))],
            "quarters_fields": ["quarter", "S&P 500: share of companies more funds bought than sold", "S&P 500: puts as a share of options held",
                                "S&P 500: middle company's share owned by big funds", "SPY: puts as a share of options held",
                                "funds filing", "SPY: of the funds that changed their holding, the share that bought",
                                "buying breadth change on a year", "puts change on a year"],
            "quarters": [r + [a, b] for r, a, b in zip(qq, yoy(qq, 1, qlag), yoy(qq, 2, qlag))]}
    im_vals, im_all = [r[1] for r in mm], [r[2] for r in mm]
    q_last = qq[-1]
    now_doc = {"month": mm[-1][0], "ins_sp": mm[-1][1], "ins_sp_rank": r3(B.pct_rank(im_vals, mm[-1][1])), "ins_all": mm[-1][2],
               "ins_all_rank": r3(B.pct_rank(im_all, mm[-1][2])), "ins_sp_yoy": hist["months"][-1][6], "clusters": mm[-1][3],
               "quarter": lastq, "breadth": q_last[1], "breadth_rank": r3(B.pct_rank([r[1] for r in qq], q_last[1])),
               "puts": q_last[2], "puts_rank": r3(B.pct_rank([r[2] for r in qq], q_last[2])), "filers": q_last[5],
               "own": q_last[3], "spy_puts": q_last[4], "spy_nb": q_last[6]}
    doc = {"schema": "who-buys.v1", "engine": ENGINE, "version": VERSION, "generated_at": hist["generated_at"],
           "ok": len(board) >= 480 and len(quarters) >= 40, "rule": B.RULE, "source": SOURCE, "now": now_doc, "board": board, "etfs": etfs,
           "record": record, "timing": timing, "prices_through": px_asof,
           "counts": {"companies": len(board), "etfs": len(etfs), "months": len(mm), "quarters": len(quarters),
                      **{k: sum(1 for r in board if r["sp500"] and r["read"] == k) for k in ("both", "insiders", "funds", "leaving")}},
           "page": "/who-buys.html"}

    def one(r):
        t = r["t"]
        im1 = [[m, len(x[0]), len(x[1])] for m in sorted(ins) for x in [ins[m].get(t)] if x]
        fq = [[q[:7], r4(f[0]), r3(f[1]), r3(B.net_buy(moves[q].get(t))), (moves[q].get(t) or [0] * 8)[2:6]]
              for q in quarters for f in [fund[q].get(t)] if f]
        put(s3, ONE % urllib.parse.quote(t, safe=""), {"t": t, "name": r["name"], "insider_fields": ["month", "buyers", "sellers"],
                                                       "insiders": im1, "funds_fields": ["quarter", "share of big funds holding it", "share of the company they own",
                                                                        "of funds that changed their holding, the share that bought", "started, sold out, added, trimmed"],
                                                       "funds": fq})
    with ThreadPoolExecutor(24) as ex:
        list(ex.map(one, board + [dict(e) for e in etfs]))
    doc["seconds"] = round(time.time() - t0, 1)
    put(s3, HIST, hist)
    put(s3, DOC, doc)
    return doc


def lambda_handler(event=None, context=None):
    from botocore.config import Config
    import boto3
    s3 = boto3.client("s3", config=Config(max_pool_connections=40))
    doc = build(s3, datetime.now(timezone.utc))
    return {"statusCode": 200, "body": json.dumps({"ok": doc["ok"], "counts": doc["counts"], "now": doc["now"], "seconds": doc["seconds"],
                                                   "record": {k: v["verdict"] for k, v in doc["record"].items()}})}
