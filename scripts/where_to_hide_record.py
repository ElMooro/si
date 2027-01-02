#!/usr/bin/env python3
"""The record behind Where to hide (engine justhodl-where-to-hide).

Khalid, 2026-12-30 17:17 UTC: "add another engine and page called where to hide for stocks and etfs and asset classes that are the least
volatile and they dump the least during any crisis".

Reads every trading day since Dec 31 1997 of his private Sharadar bank (stocks and funds, the ones that no longer trade included) and
works out, for each fall of 10% or more of the S&P 500:
  1. what every name returned and how deep it dipped                      -> private where-to-hide-bank/v1/names.json.gz (the daily engine carries it on)
  2. whether names picked beforehand really hid: five rules, judged only by what was known on the day of the high. The rule is chosen on the crises
     up to 2011 and judged on the ones since                              -> data/where-to-hide/record.json
  3. what hiding cost: the calmest fifth, chosen again every month, beside all names and the S&P 500, year by year
  4. the calmest names that broke anyway, and who hid best each time, dead names included
Derived reads only leave the private bank (falls, shares, ranks), never a price or a volume.  Prints counts and market-wide sums, never a name's figure:
the run's log is public.

  python3 scripts/where_to_hide_record.py [--dry]        runs on a GitHub runner, monthly, after the Sharadar reload (where-to-hide-record.yml)"""
import gzip
import json
import multiprocessing as mp
import os
import re
import sys
import time
import warnings
from bisect import bisect_right
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-where-to-hide/source"))
import wh_assets as A  # noqa: E402
import wh_core as C  # noqa: E402
import wh_kinds as K  # noqa: E402

BUCKET, PRIVATE, PUBLIC = "justhodl-dashboard-live", "where-to-hide-bank/v1/names.json.gz", "data/where-to-hide/record.json"
SPX = "asset-returns-bank/%5EGSPC.json.gz"
FIRST, LARGEST, KEEP_DAYS = "1997-12-31", 1500, 300
COMMON = ("Domestic Common Stock", "Domestic Common Stock Primary Class")
STOCKS = COMMON + ("ADR Common Stock", "ADR Common Stock Primary Class", "Canadian Common Stock", "Canadian Common Stock Primary Class")
MIN_CAP, MIN_STOCK_USD, MIN_FUND_USD = 1000.0, 3e6, 5e5          # today's lists: $1 billion of market value, $3 million (funds $0.5 million) traded on a usual day
CHOOSE_UNTIL = "2012-01-01"
RULES = [("calm", "Lowest swings over the last year"), ("bad", "Fell least on the market's worst days of the last three years"), ("past", "Dipped least in the crises before"),
         ("floor", "Smallest deepest fall of the last three years"), ("mix", "The average place on swings, worst days and past crises")]
_S3 = {}


def s3():
    if os.getpid() not in _S3:
        import boto3
        from botocore.config import Config
        _S3[os.getpid()] = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48, retries={"max_attempts": 8}))
    return _S3[os.getpid()]


def raw(key):
    b = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def obj(key, default=None):
    try:
        return json.loads(raw(key))
    except Exception:  # noqa: BLE001
        return default


def put(key, doc, public):
    b = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentType": "application/json", "CacheControl": "max-age=300" if public else "no-store"}
    if public:
        kw["ContentEncoding"] = "gzip"
    s3().put_object(Bucket=BUCKET, Key=key, Body=b, **kw)
    return len(b)


# ---------------------------------------------------------------- reading
def read_part(a):
    """day files -> (rows, columns, adjusted closes, dollars traded) for the names wanted"""
    kind, keys, want = a
    rr, cc, pp, dd = [], [], [], []
    with ThreadPoolExecutor(12) as ex:
        for (i, _), b in zip(keys, ex.map(lambda x: raw(x[1]), keys)):
            for t, r in json.loads(b).items():
                j = want.get(t)
                if j is None or r[3] is None or not r[3] > 0:
                    continue
                rr.append(i)
                cc.append(j)
                pp.append(r[5] if len(r) > 5 and r[5] and r[5] > 0 else r[3])
                dd.append(r[3] * (r[4] or 0))
    return np.array(rr, "i4"), np.array(cc, "i4"), np.array(pp, "f8"), np.array(dd, "f4")


def day_keys(kind):
    out = []
    for pg in s3().get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="sharadar-bank/%s/d/" % kind):
        out += [o["Key"] for o in pg.get("Contents") or []]
    return {k[-18:-8]: k for k in out if k[-18:-8] >= FIRST}


def matrix(kind, days, keys, names):
    """(P, D): adjusted closes and dollars traded, days x names; 0 where there was no trade"""
    want = {t: j for j, t in enumerate(names)}
    jobs = [(i, keys[d]) for i, d in enumerate(days) if d in keys]
    P, D = np.zeros((len(days), len(names)), "f8"), np.zeros((len(days), len(names)), "f4")
    with mp.Pool(4) as pool:
        for r, c, p, d in pool.imap_unordered(read_part, [(kind, jobs[k:k + 260], want) for k in range(0, len(jobs), 260)]):
            P[r, c], D[r, c] = p, d
    return P, D


def carry(P):
    """closes with gaps filled by the last close while the name lives; (filled, first row, last row)"""
    has = P > 0
    n = P.shape[0]
    first, last = np.where(has.any(0), has.argmax(0), n), np.where(has.any(0), n - 1 - has[::-1].argmax(0), -1)
    at = np.where(has, np.arange(n)[:, None], 0)
    np.maximum.accumulate(at, axis=0, out=at)
    F = np.take_along_axis(P, at, 0)
    row = np.arange(n)[:, None]
    F[(row < first) | (row > last)] = np.nan
    return F, first, last


def changes(F):
    R = np.full(F.shape, np.nan, "f4")
    with np.errstate(all="ignore"):
        R[1:] = F[1:] / F[:-1] - 1
    R[(R > 3) | (R < -0.95)] = np.nan                              # a tenfold day is a bad print or a tiny price, never used in a swing
    return R


# ---------------------------------------------------------------- one crisis for every name
def crisis(F, first, last, i, j):
    """falls and dips in percent for every name trading on day i; NaN for the others. `gone` = stopped trading before the low"""
    live = (first <= i) & (last >= i)
    X = F[i:j + 1][:, live]
    end = np.minimum(last[live], j) - i
    fall = X[end, np.arange(X.shape[1])] / X[0] - 1
    Y = np.where(np.isnan(X), -np.inf, X)
    top = np.maximum.accumulate(Y, axis=0)
    with np.errstate(all="ignore"):
        dip = np.nanmin(X / top - 1, axis=0)
    out = [np.full(F.shape[1], np.nan) for _ in range(2)]
    out[0][live], out[1][live] = 100 * fall, 100 * dip
    gone = np.zeros(F.shape[1], bool)
    gone[live] = last[live] < j - 5
    return out[0], out[1], gone


def features(F, R, spx, first, i, past, spx_past):
    """what was known at the close of day i. Lower hides better in every one"""
    n = F.shape[1]
    old = first <= i - 251
    f = {}
    y = R[i - 251:i + 1]
    ok = old & (np.isfinite(y).sum(0) > 200)
    with np.errstate(all="ignore"):
        f["calm"] = np.where(ok, np.nanstd(y, axis=0) * 252 ** .5 * 100, np.nan)
        a = max(1, i - 755)
        m = spx[a:i + 1]
        worst = np.argsort(m)[:max(12, int(.05 * len(m)))]                      # the market's worst one day in twenty
        w = R[a:i + 1][worst]
        f["bad"] = np.where(ok & (np.isfinite(w).sum(0) >= 10), -np.nanmean(w, axis=0) / -m[worst].mean() * 100, np.nan)
        Y = np.where(np.isnan(F[a:i + 1]), -np.inf, F[a:i + 1])
        f["floor"] = np.where(ok, -np.nanmin(F[a:i + 1] / np.maximum.accumulate(Y, axis=0) - 1, axis=0) * 100, np.nan)
        if past:
            q = np.stack([100 * d / s for d, s in zip(past, spx_past)])
            f["past"] = np.where(ok & np.isfinite(q).any(0), np.nanmean(q, axis=0), np.nan)
        else:
            f["past"] = np.full(n, np.nan)
    return f


def places(x, who):
    """0..1 place of each name among `who`, NaN outside"""
    out = np.full(x.shape, np.nan)
    k = np.flatnonzero(who & np.isfinite(x))
    if len(k) > 1:
        out[k] = np.argsort(np.argsort(x[k], kind="stable"), kind="stable") / (len(k) - 1)
    return out


def add_mix(f, who):
    p = [places(f[k], who) for k in ("calm", "bad", "past")]
    use = [x for x in p if np.isfinite(x).sum() > 20]
    with np.errstate(all="ignore"):
        f["mix"] = np.mean(np.stack(use), axis=0) if use else np.full(who.shape, np.nan)      # a name missing one of them has no place
    return f


def fifth(x, who, share=.2):
    k = np.flatnonzero(who & np.isfinite(x))
    if len(k) < 25:
        return None
    return k[np.argsort(x[k], kind="stable")][:max(5, int(round(share * len(k))))]


def told(fall, dip, gone, k, s):
    """one group's crisis in a row of numbers"""
    a, b = fall[k], dip[k]
    ok = np.isfinite(a)
    a, b, g = a[ok], b[ok], gone[k][ok]
    return {"n": int(len(a)), "med": C.r(float(np.median(a))), "avg": C.r(float(a.mean())), "dip": C.r(float(np.median(b))), "less": C.r(100 * float((a > s).mean()), 0), "up": C.r(100 * float((a > 0).mean()), 0),
            "half": C.r(100 * float((a <= -50).mean()), 0), "gone": C.r(100 * float(g.mean()), 0)}


# ---------------------------------------------------------------- the whole run
def main(dry=False, log=print):
    t0 = time.time()
    warnings.filterwarnings("ignore", "Mean of empty|Degrees of freedom|All-NaN")      # names without a year of prices stay NaN by design
    ti, index, mc = obj("sharadar-bank/tickers.json.gz"), obj(SPX), obj("sharadar-bank/m/mcap.json.gz")
    if not (ti and index and mc):
        raise SystemExit("an input is missing: tickers %s, index %s, market values %s" % (bool(ti), bool(index), bool(mc)))
    mc = mc["t"]
    c = {n: i for i, n in enumerate(ti["columns"])}
    info = {"sep": {}, "sfp": {}}
    for x in ti["rows"]:
        t = x[c["ticker"]]
        if t and x[c["table"]] == "SEP" and x[c["category"]] in STOCKS:
            info["sep"][t] = x
        elif t and x[c["table"]] == "SFP" and (x[c["category"]] or "") in ("ETF", "ETN"):
            info["sfp"][t] = x
    col = lambda x, k: x[c[k]]  # noqa: E731
    keys = {k: day_keys(k) for k in ("sep", "sfp")}
    days = sorted(keys["sep"])
    log("days %d, %s to %s; stocks %d, funds %d (%.0f s)" % (len(days), days[0], days[-1], len(info["sep"]), len(info["sfp"]), time.time() - t0))
    G, acts = {}, (obj("sharadar-bank/actions.json.gz") or {}).get("rows") or []
    loaded = (obj("sharadar-bank/_state.json") or {}).get("history") or {}
    for k, kind in (("fund", "sfp"), ("stock", "sep")):
        names = sorted(info[kind])
        P, D = matrix(kind, days, keys[kind], names)
        seen = (P > 0).any(0)
        names = [t for t, s in zip(names, seen) if s]
        P, D = P[:, seen], D[:, seen]
        since = (loaded.get(kind) or {}).get("at", days[-60])[:10]      # splits and payouts later than the bank's reload are not in the older files yet
        todo, n = C.mends(acts, since), 0
        for j, t in enumerate(names):
            for at, f in C.fixes(days, P[:, j], todo[t]) if t in todo else []:
                P[:at, j] *= f
                n += 1
        log("%s: bank reloaded %s, %d later splits and payouts put in" % (k, since, n))
        F, first, last = carry(P)
        del P
        G[k] = {"names": names, "F": F, "D": D, "R": changes(F), "first": first, "last": last}
        log("%s: %d names ever, %d still trading (%.0f s)" % (k, len(names), int((last >= len(days) - 4).sum()), time.time() - t0))
    cs = C.crises([(x[0], x[1]) for x in index["rows"] if x[0] <= days[-1]], "1998-01-01")
    log("crises: " + "; ".join("%s %s to %s %.1f%%%s" % (x["name"], x["d"], x["low"], x["fall"], " still open" if x["open"] else "") for x in cs))
    j = G["fund"]["names"].index("SPY")
    spy, spx = G["fund"]["F"][:, j], np.nan_to_num(G["fund"]["R"][:, j])
    months = sorted({m for v in mc.values() for m in v})
    S = G["stock"]
    dom = np.array([col(info["sep"][t], "category") in COMMON for t in S["names"]])
    CAP = np.zeros((len(months), len(S["names"])), "f4")
    mi = {m: i for i, m in enumerate(months)}
    for n, t in enumerate(S["names"]):
        for m, v in (mc.get(t) or {}).items():
            if v[1]:
                CAP[mi[m], n] = v[1]

    def largest(i):
        """the 1,500 largest US common stocks at the month end before day i"""
        k = bisect_right(months, days[i][:7]) - 2
        x = np.where(dom, CAP[max(k, 0)], 0)
        cut = np.sort(x)[-min(LARGEST, len(x))]
        return (x >= max(cut, 1e-6)) & (S["first"] <= i) & (S["last"] >= i)

    uni = obj("data/etf-universe/funds.json") or {}                 # the system's own fund list: proper names, asset class, borrowed or not
    uc = {n: i for i, n in enumerate(uni.get("columns") or [])}
    known = {x[uc["t"]]: x for x in uni.get("rows") or []} if {"t", "name", "cls", "lev"} <= set(uc) else {}
    log("fund list: %d names" % len(known))

    def fund_kind(t):
        x = known.get(t)
        cls, own = (x[uc["cls"]], x[uc["name"]]) if x else (None, None)
        k = K.kind(own, cls) if own else "us"
        old = K.kind(col(info["sfp"][t], "name") or t, cls)
        k = old if k == "us" or old in ("geared", "crypto") else k
        return "geared" if x and x[uc["lev"]] else k

    def fund_name(t):
        return str(known[t][uc["name"]])[:70] if t in known and known[t][uc["name"]] else title(col(info["sfp"][t], "name"), t)
    kinds = np.array([fund_kind(t) for t in G["fund"]["names"]])

    def usd(g, i, n=60):
        a = max(0, i - n + 1)
        return np.median(g["D"][a:i + 1], axis=0)

    def shown(g, m):
        t = g["names"][m]                                                # the bank numbers a ticker that another company took over later
        return t.rstrip("0123456789") if g["last"][m] < len(days) - 4 and t[:1].isalpha() else t

    def stock_funds(i):
        """funds that moved with the S&P 500 over the year before: correlation 0.6 or more, neither geared nor turned over; and all plain funds"""
        g = G["fund"]
        plain = (kinds != "geared") & (kinds != "crypto") & (g["first"] <= i - 251) & (g["last"] >= i) & (usd(g, i) >= 2.5e5)
        y, m = g["R"][i - 251:i + 1], spx[i - 251:i + 1]
        with np.errstate(all="ignore"):
            z = np.nan_to_num(y - np.nanmean(y, axis=0))
            mm = m - m.mean()
            cor = (z * mm[:, None]).sum(0) / np.sqrt((z ** 2).sum(0) * (mm ** 2).sum())
            beta = (z * mm[:, None]).sum(0) / (mm ** 2).sum()
        cor = np.nan_to_num(cor)
        return plain & (cor >= .6) & (beta < 1.6), plain & (cor > -.5) & (beta < 1.6), cor

    # 1. every name in every crisis
    where = [C.span(days, x) for x in cs]
    for g in G.values():
        g["cr"] = [crisis(g["F"], g["first"], g["last"], *w) for w in where]
    own = [G["fund"]["cr"][n][1][j] for n in range(len(cs))]
    spx_row = [[C.r(G["fund"]["cr"][n][0][j]), C.r(own[n])] for n in range(len(cs))]

    # 2. the test: picked on the day of the high, judged at the low
    groups = {"stock": "The 1,500 largest US stocks of that time", "stockfund": "Funds that move with the stock market", "fund": "Every plain fund, bonds and gold included"}
    test = {q: {"name": n, "crises": []} for q, n in groups.items()}
    broke, best = [], []
    for n, (x, w) in enumerate(zip(cs, where)):
        i = w[0]
        if i < 260:
            who = {"stock": largest(i), "stockfund": None, "fund": None}
        else:
            a, b, _ = stock_funds(i)
            who = {"stock": largest(i), "stockfund": a, "fund": b}
        for q, u in who.items():
            g = G["stock" if q == "stock" else "fund"]
            fall, dip, gone = g["cr"][n]
            if u is None or u.sum() < 60:
                test[q]["crises"].append({"id": x["id"], "why": "fewer than 60 funds traded then"})
                continue
            row = {"id": x["id"], "all": told(fall, dip, gone, np.flatnonzero(u), spx_row[n][0]), "rules": {}}
            if i >= 260:
                f = add_mix(features(g["F"], g["R"], spx, g["first"], i, [z[1] for z in g["cr"][:n]], own[:n]), u)
                for k, _ in RULES:
                    p = fifth(f[k], u)
                    if p is not None:
                        row["rules"][k] = told(fall, dip, gone, p, spx_row[n][0])
                        z = np.flatnonzero(u & np.isfinite(f[k]) & np.isfinite(fall))
                        row["rules"][k]["rho"] = C.r(C.spearman([-v for v in f[k][z].tolist()], dip[z].tolist()), 2)
                if q == "stock":
                    p = fifth(f["calm"], u)
                    for m in p[np.argsort(fall[p])][:6]:
                        broke.append({"id": x["id"], "t": shown(g, m), "n": title(col(info["sep"][g["names"][m]], "name"), g["names"][m]), "sector": col(info["sep"][g["names"][m]], "sector"), "fall": C.r(fall[m]), "dip": C.r(dip[m]), "swing": C.r(f["calm"][m], 0),
                                      "gone": bool(g["last"][m] < len(days) - 4), "until": days[g["last"][m]][:7]})
            test[q]["crises"].append(row)
        # who hid best that time, among names big or traded enough then
        for q in ("stock", "fund"):
            g = G[q]
            fall, dip, gone = g["cr"][n]
            u = who["stock"] if q == "stock" else np.isin(kinds, K.STOCK_KINDS) & who["stockfund"] if who["stockfund"] is not None else np.isin(kinds, K.STOCK_KINDS) & (g["first"] <= i) & (usd(g, i, 20) >= 2.5e5)
            k = np.flatnonzero(u & np.isfinite(dip) & (g["last"] >= w[1]))
            Z = g["R"][w[0] + 1:w[1] + 1][:, k]
            still = np.nanstd(Z, axis=0)                                # a name that hardly moves, or leapt in one day, was being bought by another company: that is no hiding
            k = k[(still >= (.5 if q == "stock" else .1) * np.nanmedian(still)) & (np.nanmax(Z, axis=0) < (.15 if w[1] - w[0] < 130 else .3))]
            k = k[np.argsort(-dip[k], kind="stable")][:10]
            best.append({"id": x["id"], "k": q, "rows": [{"t": shown(g, m), "n": title(col(info["sep"][g["names"][m]], "name"), g["names"][m]) if q == "stock" else fund_name(g["names"][m]), "fall": C.r(fall[m]), "dip": C.r(dip[m]), "gone": bool(g["last"][m] < len(days) - 4),
                                                              "until": days[g["last"][m]][:7]} for m in k]})
    log("tested (%.0f s)" % (time.time() - t0))

    # does one crisis' order repeat in the next?
    pairs = {}
    for q in ("stock", "stockfund"):
        g = G["stock" if q == "stock" else "fund"]
        M = []
        for a in range(len(cs)):
            for b in range(a + 1, len(cs)):
                i = where[b][0]
                u = largest(i) if q == "stock" else stock_funds(i)[0] if i >= 260 else None
                if u is None:
                    continue
                x, y = g["cr"][a][1], g["cr"][b][1]
                k = np.flatnonzero(u & np.isfinite(x) & np.isfinite(y))
                if len(k) >= 40:
                    M.append([a, b, C.r(C.spearman(x[k].tolist(), y[k].tolist()), 2), int(len(k))])
        pairs[q] = M

    # 3. what hiding cost: the calmest fifth, picked again every month end
    ends = [i for i in range(260, len(days) - 1) if days[i][:7] != days[i + 1][:7]]
    cost, calmline = {}, []
    for q in ("stock", "stockfund"):
        g = G["stock" if q == "stock" else "fund"]
        rows = []
        for a, b in zip(ends, ends[1:] + [len(days) - 1]):
            u = largest(a) if q == "stock" else stock_funds(a)[0]
            if u.sum() < 60:
                continue
            with np.errstate(all="ignore"):
                y = g["R"][a - 251:a + 1]
                v = np.where((np.isfinite(y).sum(0) > 200), np.nanstd(y, axis=0) * 252 ** .5 * 100, np.nan)
            p = fifth(v, u)
            end = np.minimum(g["last"], b)
            ret = g["F"][end, np.arange(len(end))] / g["F"][a] - 1
            allk = np.flatnonzero(u & np.isfinite(ret))
            p = p[np.isfinite(ret[p])]
            rows.append((days[b][:7], float(ret[p].mean()), float(np.clip(ret[allk], -1, 5).mean()), float(spy[b] / spy[a] - 1)))
            if q == "stock":
                with np.errstate(all="ignore"):
                    s = np.nanstd(g["R"][a - 62:a + 1], axis=0) * 252 ** .5 * 100
                calmline.append([days[a][:7], C.r(float(np.nanmedian(s[p]))), C.r(float(np.nanmedian(s[np.flatnonzero(u)]))), C.r(float(np.std(spx[a - 62:a + 1]) * 252 ** .5 * 100))])
        if not rows:
            continue
        cost[q] = cost_of(rows)
        log("%s cost: %s" % (q, json.dumps(cost[q]["sum"])))

    # 4. today's names
    pack, n_today = {}, Counter()
    cap_now = {t: (max(v.items())[1][1] if v else None) for t, v in mc.items()}
    newest = max(months)
    for q in ("stock", "fund"):
        g, tab = G[q], info["sep" if q == "stock" else "sfp"]
        day_usd = usd(g, len(days) - 1)
        for m, t in enumerate(g["names"]):
            if g["last"][m] < len(days) - 4 or g["first"][m] > len(days) - 260:
                continue
            if q == "stock" and not ((cap_now.get(t) or 0) >= MIN_CAP and max(mc[t]) >= newest[:7] and day_usd[m] >= MIN_STOCK_USD):
                continue
            if q == "fund" and (day_usd[m] < MIN_FUND_USD or kinds[m] in ("geared", "crypto")) and t != "SPY":
                continue
            px = g["F"][:, m]
            a = g["first"][m]
            line = [None if not np.isfinite(v) else float(v) for v in px[a:]]
            fallen = C.deepest(days[a:], line)
            cr = []
            for z in g["cr"]:
                cr.append(None if not np.isfinite(z[0][m]) else [C.r(z[0][m]), C.r(z[1][m])])
            y = g["R"][-252:, m]
            ms = spx[-252:]
            ok = np.isfinite(y)
            cor = float(np.corrcoef(y[ok], ms[ok])[0, 1]) if ok.sum() > 200 and np.nanstd(y) > 0 else None
            vols = [[days[e][:7], C.r(float(np.nanstd(g["R"][e - 251:e + 1, m]) * 252 ** .5 * 100))] for e in ends[-15:] if g["first"][m] <= e - 251]
            row = {"k": q, "n": title(col(tab[t], "name"), t) if q == "stock" else fund_name(t), "first": days[a], "cr": cr, "deep": [C.r(fallen[0]), fallen[1], fallen[2]], "ann": C.r(C.yearly(days[a:], line)), "ann10": C.r(C.yearly(days[a:], line, days[max(0, len(days) - 2521)])) if a <= len(days) - 2521 else None,
                   "spy_ann": C.r(C.yearly(days[a:], [float(v) for v in spy[a:]])), "vols": vols, "cor": C.r(cor, 2), "px": [None if v is None else float("%.6g" % v) for v in line[-KEEP_DAYS:]]}
            if q == "stock":
                row.update(sector=col(tab[t], "sector"), ind=col(tab[t], "industry"), cap=C.r(cap_now[t] / 1000, 1))
            else:
                kd = K.settle(kinds[m], vols[-1][1] if vols else None, cor)
                if kd == "geared" and t != "SPY":
                    continue
                row["kind"] = kd
            pack[t if q == "stock" else t] = row
            n_today[q] += 1
    log("today's names: %s; fund kinds %s" % (dict(n_today), dict(Counter(v.get("kind") for v in pack.values() if v["k"] == "fund"))))
    meta = {"crises": cs, "spx": spx_row, "days": days[-KEEP_DAYS:], "as_of": days[-1], "built": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    record = dict(meta, days=None, rules=RULES, test=test, choose_until=CHOOSE_UNTIL, pairs=pairs, cost=cost, calm=calmline, broke=broke, best=best, universe={"stock": len(S["names"]), "fund": len(G["fund"]["names"]), "stock_live": int((S["last"] >= len(days) - 4).sum()),
                  "fund_live": int((G["fund"]["last"] >= len(days) - 4).sum())}, chosen=choose(test, cs), first_day=days[0])
    record.pop("days")
    log("chosen: %s" % json.dumps(record["chosen"]))
    for q in test:
        for row in test[q]["crises"]:
            if row.get("all"):
                log("%s %s all %s | %s" % (q, row["id"], row["all"]["med"], " ".join("%s %s/%s rho %s" % (k, v["med"], v["less"], v["rho"]) for k, v in row["rules"].items())))
    if not dry:
        # the whole daily line of every fund that stands for an asset class: here each payout is counted once, also across a split
        long, q = {}, G["fund"]
        for t in sorted({x[1] for z in A.ASSETS for x in z[4] if x[0] in ("bank", "fmp")} & set(q["names"])):
            j = q["names"].index(t)
            long[t] = [[d, C.r(float(v), 6)] for d, v in zip(days, q["F"][:, j]) if v == v]
        log("asset classes with their own line: %s" % ", ".join("%s from %s" % (t, v[0][0]) for t, v in long.items()))
        log("private %d bytes, public %d bytes" % (put(PRIVATE, dict(meta, names=pack, long=long), False), put(PUBLIC, record, True)))
    log("done in %.0f s" % (time.time() - t0))
    return record, dict(meta, names=pack)


SMALL = {"Etf": "ETF", "Us": "US", "Usa": "USA", "Spdr": "SPDR", "Ishares": "iShares", "Msci": "MSCI", "Reit": "REIT", "Ii": "II", "Iii": "III", "Plc": "plc", "Llc": "LLC", "Lp": "LP", "Tips": "TIPS", "Aaa": "AAA", "Clo": "CLO", "Bny": "BNY", "Jpmorgan": "JPMorgan",
         "Pimco": "PIMCO", "Ftse": "FTSE", "Dbi": "DBi", "Imgp": "iMGP", "Of": "of", "And": "and", "The": "the", "For": "for", "At&T": "AT&T", "Ibonds": "iBonds", "Nyse": "NYSE", "Adr": "ADR", "Cvs": "CVS", "Ibm": "IBM", "Dws": "DWS", "Esg": "ESG", "Etn": "ETN", "Mbs": "MBS", "Tr": "Trust"}


WORDS = {"DOW", "GAP", "POST", "AON", "ALLY", "ROSS", "VISA", "NIKE", "BALL", "HESS", "LEAR", "CARS", "OPEN", "FOX", "BOX", "ONE"}


def title(s, t=""):
    """the bank's capitals as a name a person reads; a word that is the ticker itself, or its start, stays in capitals"""
    s = str(s or "").replace("(R)", "").replace("(TM)", "").strip()
    if s.upper() != s:
        return s[:70]

    def word(x, k):
        if k == 0 and 2 <= len(x) <= 4 and t.startswith(x) and x not in WORDS:
            return x
        c = "".join(p.capitalize() if p[:1].isalpha() else p for p in re.split(r"([^A-Za-z']+)", x)) if not x.isalpha() else x.capitalize()
        c = SMALL.get(c, c)
        return c[0].upper() + c[1:] if k == 0 and c in ("the", "of", "and", "for") else c
    return " ".join(word(x, k) for k, x in enumerate(s.split()))[:70]


def cost_of(rows):
    """[(month, calm, all, S&P 500)] as growth, year by year, with the good and the bad years apart"""
    y = {}
    for m, *v in rows:
        a = y.setdefault(m[:4], [1.0, 1.0, 1.0, 0])
        for k in range(3):
            a[k] *= 1 + v[k]
        a[3] += 1
    line, g = [], [100.0, 100.0, 100.0]
    top, worst = [100.0] * 3, [0.0] * 3
    for m, *v in rows:
        g = [x * (1 + z) for x, z in zip(g, v)]
        top = [max(a, b) for a, b in zip(top, g)]
        worst = [min(w, x / t - 1) for w, x, t in zip(worst, g, top)]
        line.append([m] + [C.r(x) for x in g])
    years = [[k] + [C.r(100 * (x - 1)) for x in v[:3]] + ([v[3]] if v[3] < 12 else []) for k, v in sorted(y.items())]
    full = [x for x in years if len(x) == 4]
    good, bad = [x for x in full if x[3] >= 10], [x for x in full if x[3] < 0]
    n = len(rows) / 12
    late = [x for x in rows if x[0] >= "2011-01"]
    grown = [1.0, 1.0, 1.0]
    for _, *v in late:
        grown = [x * (1 + z) for x, z in zip(grown, v)]
    avg = lambda z: [C.r(sum(x[k] for x in z) / len(z)) if z else None for k in (1, 2, 3)]  # noqa: E731
    return {"years": years, "line": line, "sum": {"from": rows[0][0], "to": rows[-1][0], "ann": [C.r(100 * ((x / 100) ** (1 / n) - 1)) for x in g], "late": [C.r(100 * (x ** (12 / len(late)) - 1)) if late else None for x in grown], "worst": [C.r(100 * x) for x in worst], "good": avg(good), "n_good": len(good), "bad": avg(bad), "n_bad": len(bad)}}


def choose(test, cs):
    """the rule picked on the crises up to 2011 alone: the smallest middle fall of its fifth, averaged over the crises every rule could be asked in"""
    out = {}
    for q, t in test.items():
        early, late = {}, {}
        for x, row in zip(cs, t["crises"]):
            if not row.get("rules") or len(row["rules"]) < len(RULES):
                continue
            for k, v in row["rules"].items():
                (early if x["d"] < CHOOSE_UNTIL else late).setdefault(k, []).append(v["med"] - row["all"]["med"])
        if early:
            k = max(early, key=lambda z: sum(early[z]) / len(early[z]))
            out[q] = {"rule": k, "n_early": len(early[k]), "n_late": len(late.get(k) or []), "early": {a: C.r(sum(b) / len(b)) for a, b in early.items()}, "late": {a: C.r(sum(b) / len(b)) for a, b in late.items()}}
    return out


if __name__ == "__main__":
    main("--dry" in sys.argv, lambda x: print(x, flush=True))
