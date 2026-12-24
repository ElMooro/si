"""stocks - every US company and fund month by month as it was, dead ones included, from Khalid's private Sharadar bank.

Licensed rows never leave this process: only odds, ranks and test records are published. At each month end a company's row holds
the prices up to that day and the statements that were public by then, as first reported."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

import numpy as np

import store as S

SH = "sharadar-bank/"
FIRST = "1998-12"
TOP = 1500              # the largest companies each month: enough lessons, all of them tradable
LEVERED = ("ultra", "2x", "3x", "1.5x", "-1x", "1x short", "inverse", "short ", "bear", "bull ", "leveraged", "daily target", "vix", "volatility", "yieldmax", "covered call", "option income",
           "buffer", "defined outcome", "ultrapro", "direxion daily", "2 x", "etn")


def shift(m, k):
    i = int(m[:4]) * 12 + int(m[5:7]) - 1 + k
    return "%04d-%02d" % (i // 12, i % 12 + 1)


def months(a, b):
    out = [a]
    while out[-1] < b:
        out.append(shift(out[-1], 1))
    return out


def month_end(m):
    n = shift(m, 1)
    return date(int(n[:4]), int(n[5:7]), 1) - timedelta(days=1)


def info():
    d = S.get(SH + "tickers.json.gz") or {}
    ix = {c: i for i, c in enumerate(d.get("columns") or [])}
    out = {}
    for r in d.get("rows") or []:
        t, tab = r[ix["ticker"]], r[ix["table"]]
        if t and (tab in ("SEP", "SFP") and t not in out or tab == "SEP"):
            out[t] = {"name": r[ix["name"]], "sector": r[ix["sector"]], "industry": r[ix["industry"]], "cat": r[ix["category"]] or "", "dead": str(r[ix["isdelisted"]]).upper() == "Y",
                      "table": tab, "perma": r[ix["permaticker"]]}
    return out


def closes(kind, ms, latest=True):
    """-> (names, price [names x months], last-day dollar volume, day of the last price as days before the month end, as-of day).
    The current month is brought up to the newest day's file; a split since the monthly file is undone."""
    doc = S.get(SH + "m/%s.json.gz" % kind) or {}
    T = doc.get("t") or {}
    col = {m: i for i, m in enumerate(ms)}
    names = sorted(t for t, r in T.items() if any(m in col for m in r))
    px, dv, gap = (np.full((len(names), len(ms)), np.nan) for _ in range(3))
    ends = [month_end(m) for m in ms]
    for i, t in enumerate(names):
        for m, r in T[t].items():
            j = col.get(m)
            if j is not None and r and r[1]:
                px[i, j] = r[1]
                if len(r) > 2:
                    dv[i, j] = r[2] or 0
                gap[i, j] = (ends[j] - date.fromisoformat(r[0][:10])).days
    as_of = max((r[ms[-1]][0][:10] for r in T.values() if ms[-1] in r), default=None)
    if latest:
        st = S.get(SH + "_state.json") or {}
        day = st.get("%s_last_day" % ("daily" if kind == "mcap" else kind))
        if day and day[:7] == ms[-1] and (not as_of or day > as_of):
            raw = S.get("%s%s/d/%s/%s.json.gz" % (SH, "daily" if kind == "mcap" else kind, day[:4], day)) or {}
            since = as_of or (ends[-2].isoformat() if len(ends) > 1 else "")
            splits = {}
            a = S.get(SH + "actions.json.gz") or {}
            ax = {c: i for i, c in enumerate(a.get("columns") or [])}
            for r in a.get("rows") or []:
                if "split" in str(r[ax["action"]]) and since < str(r[ax["date"]])[:10] <= day:
                    try:
                        splits[r[ax["ticker"]]] = splits.get(r[ax["ticker"]], 1.0) * float(r[ax["value"]])
                    except (TypeError, ValueError):
                        pass
            row = {t: i for i, t in enumerate(names)}
            px[:, -1] = np.nan
            for t, v in raw.items():
                i = row.get(t)
                if i is None:
                    continue
                p = v[0] if kind == "mcap" else v[5]
                if p:
                    if kind != "mcap" and splits.get(t):
                        px[i, :-1] /= splits[t]
                    px[i, -1] = p
                    gap[i, -1] = 0
                    if kind != "mcap":
                        dv[i, -1] = (v[3] or 0) * (v[4] or 0)
            as_of = day
    return names, px, dv, gap, as_of


def rank(x, ok):
    """each month's column turned into places between -1 and 1 among the names in the running (missing stays missing)."""
    out = np.full(x.shape, np.nan, dtype=np.float32)
    for j in range(x.shape[1]):
        i = np.flatnonzero(ok[:, j] & np.isfinite(x[:, j]))
        if len(i) > 20:
            r = np.empty(len(i))
            r[np.argsort(x[i, j], kind="mergesort")] = np.arange(len(i))
            out[i, j] = 2 * r / (len(i) - 1) - 1
    return out


def roll(x, k):
    """x shifted k months later (what it was k months ago)."""
    out = np.full(x.shape, np.nan)
    if k < x.shape[1]:
        out[:, k:] = x[:, :x.shape[1] - k]
    return out


def price_features(px, dv, mkt):
    """momentum, reversal, swings, market link, nearness to the high: from month-end total-return closes only."""
    with np.errstate(all="ignore"):
        lp = np.log(px)
        r = lp - roll(lp, 1)
        f = {"last month's return": r, "return over 3 months": lp - roll(lp, 3), "return over 6 months": lp - roll(lp, 6), "12-month momentum (last month left out)": roll(lp, 1) - roll(lp, 12),
             "return a year before that": roll(lp, 12) - roll(lp, 24), "return over 5 years": roll(lp, 12) - roll(lp, 60)}
        W = np.stack([roll(r, k) for k in range(12)])
        n = np.isfinite(W).sum(0)
        f["swings over 12 months"] = np.where(n >= 10, np.nanstd(W, 0), np.nan)
        f["best month of the last 12"] = np.where(n >= 10, np.nanmax(W, 0), np.nan)
        P = np.stack([roll(lp, k) for k in range(12)])
        f["nearness to the 12-month high"] = np.where(n >= 10, lp - np.nanmax(P, 0), np.nan)
        W3 = np.stack([roll(r, k) for k in range(36)])
        M3 = np.stack([roll(np.broadcast_to(mkt, r.shape), k) for k in range(36)])
        M3 = np.where(np.isfinite(W3), M3, np.nan)
        n3 = np.isfinite(W3).sum(0)
        mw, mm = np.nanmean(W3, 0), np.nanmean(M3, 0)
        b = np.nanmean((W3 - mw) * (M3 - mm), 0) / np.nanmean((M3 - mm) ** 2, 0)
        f["link to the market (beta)"] = np.where(n3 >= 24, b, np.nan)
        res = W3 - b * M3
        f["own momentum beyond the market"] = np.where(n3 >= 24, np.nansum(res[1:12], 0) / (np.nanstd(res[:36], 0) + 1e-6), np.nan)
        if dv is not None:
            f["money traded"] = np.log(dv + 1)
    return f


KEEP = ("revenue", "gp", "ebit", "ebitda", "netinc", "ncfo", "fcf", "ncfcommon", "ncfdiv", "rnd", "sgna")
STOCK = ("assets", "liabilities", "equity", "debt", "cashneq", "shareswadil", "sharesbas", "receivables", "inventory", "assetsc", "liabilitiesc")


def statements(tickers, ms, log=print):
    """[len(tickers) x months] arrays of trailing-year flows and latest balances, each entering the month after it was filed."""
    ends = [month_end(m).isoformat() for m in ms]
    names = ["ttm_" + k for k in KEEP] + list(STOCK) + ["ttm_revenue_y", "ttm_gp_y", "assets_y", "shareswadil_y", "sue", "age"]
    A = {k: np.full((len(tickers), len(ms)), np.nan, dtype=np.float64) for k in names}

    def one(t):
        return S.get(SH + "sf1/t/%s.json.gz" % t.replace("/", "_"))
    got = 0
    with ThreadPoolExecutor(32) as ex:
        for i, doc in enumerate(ex.map(one, tickers)):
            q = sorted((r.get("reportperiod") or cd, str(r.get("datekey") or "")[:10], r) for cd, r in ((doc or {}).get("quarters") or {}).items() if r and r.get("datekey"))
            if len(q) < 5:
                continue
            got += 1
            rows = []
            for j in range(3, len(q)):
                w = q[j - 3:j + 1]
                if (date.fromisoformat(w[3][0][:10]) - date.fromisoformat(w[0][0][:10])).days > 330:
                    continue
                known = max(x[1] for x in w)
                z = {}
                for k in KEEP:
                    v = [x[2].get(k) for x in w]
                    z["ttm_" + k] = sum(v) if all(isinstance(x, (int, float)) for x in v) else np.nan
                for k in STOCK:
                    v = q[j][2].get(k)
                    z[k] = v if isinstance(v, (int, float)) else np.nan
                e = [x[2].get("epsdil") for x in q[max(0, j - 12):j + 1]]
                if len(e) >= 9 and all(isinstance(x, (int, float)) for x in e):
                    d = [e[a] - e[a - 4] for a in range(4, len(e))]
                    s = np.std(d[:-1])
                    z["sue"] = d[-1] / s if s > 0 else np.nan
                rows.append((known, q[j][0][:10], z))
            by = {r[1]: r[2] for r in rows}
            ps = sorted(by)
            for known, per, z in rows:
                old = [p for p in ps if 330 <= (date.fromisoformat(per) - date.fromisoformat(p)).days <= 400]
                if old:
                    for k in ("ttm_revenue", "ttm_gp", "assets", "shareswadil"):
                        z[k + "_y"] = by[old[-1]].get(k, np.nan)
            rows.sort()
            a = -1
            for j, e in enumerate(ends):
                while a + 1 < len(rows) and rows[a + 1][0] < e:
                    a += 1
                if a >= 0:
                    age = (date.fromisoformat(e) - date.fromisoformat(rows[a][0])).days
                    if age < 400:
                        for k, v in rows[a][2].items():
                            A[k][i, j] = v
                        A["age"][i, j] = age
    log("statements read for %d of %d companies" % (got, len(tickers)))
    return A


def statement_features(A, mc):
    """value, quality, growth, issuance; mc = market value in dollars."""
    with np.errstate(all="ignore"):
        ev = mc + np.nan_to_num(A["debt"]) - np.nan_to_num(A["cashneq"])
        d = lambda a, b: np.where((b > 0) & np.isfinite(a), a / b, np.nan)  # noqa: E731
        return {"size": np.log(mc), "earnings for the price": d(A["ttm_netinc"], mc), "sales for the price": d(A["ttm_revenue"], mc), "book value for the price": d(A["equity"], mc),
                "free cash for the price": d(A["ttm_fcf"], mc), "operating profit for the whole firm's price": d(A["ttm_ebitda"], ev), "gross profit on assets": d(A["ttm_gp"], A["assets"]),
                "profit on assets": d(A["ttm_netinc"], A["assets"]), "cash behind the profit": d(A["ttm_ncfo"] - A["ttm_netinc"], A["assets"]), "sales growth": d(A["ttm_revenue"], A["ttm_revenue_y"]),
                "growth of assets": d(A["assets"], A["assets_y"]), "new shares issued": d(A["shareswadil"], A["shareswadil_y"]), "debt on assets": d(A["debt"], A["assets"]),
                "cash on assets": d(A["cashneq"], A["assets"]), "gross margin change": d(A["ttm_gp"], A["ttm_revenue"]) - d(A["ttm_gp_y"], A["ttm_revenue_y"]),
                "earnings surprise": A["sue"], "research spending for the price": d(np.nan_to_num(A["ttm_rnd"]), mc), "days since the last report": A["age"],
                "money paid back to owners": d(-(np.nan_to_num(A["ttm_ncfcommon"]) + np.nan_to_num(A["ttm_ncfdiv"])), mc)}


def forward(px, gap, k):
    """return over the next k months; a name that stops trading keeps its last price from then on. nan while still to come."""
    out = np.full(px.shape, np.nan)
    f = px.copy()
    for j in range(1, px.shape[1]):
        m = ~np.isfinite(f[:, j])
        f[m, j] = f[m, j - 1]
    if k < px.shape[1]:
        out[:, :-k] = f[:, k:] / px[:, :-k] - 1
    return out


def panel(kind="stocks", last=None, log=print):
    """-> dict: names, months, ok (in the running), feats {name: ranked array}, member (S&P 500), fwd1, fwd3, meta, as_of."""
    st = S.get(SH + "_state.json") or {}
    last = last or (st.get("sep_last_day") or date.today().isoformat())[:7]
    ms = months("1997-12", last)
    inf = info()
    if kind == "stocks":
        names, px, dv, gap, as_of = closes("sep", ms)
        ok_name = np.array([("common" in inf.get(t, {}).get("cat", "").lower()) for t in names])
        mn, mv, _, _, _ = closes("mcap", ms)
        mi = {t: i for i, t in enumerate(mn)}
        mc = np.full(px.shape, np.nan)
        for i, t in enumerate(names):
            if t in mi:
                mc[i] = mv[mi[t]] * 1e6
        fresh = np.nan_to_num(gap, nan=99) <= 6
        live = np.isfinite(px) & np.isfinite(mc) & fresh & ok_name[:, None]
        ok = np.zeros(px.shape, bool)
        for j in range(px.shape[1]):
            i = np.flatnonzero(live[:, j])
            if len(i):
                ok[i[np.argsort(-mc[i, j])[:TOP]], j] = True
    else:
        names, px, dv, gap, as_of = closes("sfp", ms)
        bad = np.array([any(w in str(inf.get(t, {}).get("name") or "").lower() for w in LEVERED) or not inf.get(t, {}).get("cat", "").upper().startswith("ETF") for t in names])
        fresh = np.nan_to_num(gap, nan=99) <= 6
        live = np.isfinite(px) & fresh & ~bad[:, None] & np.isfinite(roll(px, 13))
        with np.errstate(all="ignore"):
            floor = np.isfinite(dv) & (dv > 2e6)
        ok = np.zeros(px.shape, bool)
        for j in range(px.shape[1]):
            i = np.flatnonzero(live[:, j] & floor[:, j])
            if len(i):
                ok[i[np.argsort(-dv[i, j])[:600]], j] = True
        mc = None
    use = ok.any(1)
    names = [t for t, u in zip(names, use) if u]
    px, dv, gap, ok = px[use], dv[use], gap[use], ok[use]
    mc = mc[use] if mc is not None else None
    log("%s: %d names over %d months, %d in the running last month, as of %s" % (kind, len(names), len(ms), int(ok[:, -1].sum()), as_of))
    with np.errstate(all="ignore"):
        r1 = np.log(px) - roll(np.log(px), 1)
        mkt = np.array([np.nanmedian(r1[ok[:, j], j]) if ok[:, j].any() else np.nan for j in range(len(ms))])
    f = price_features(px, dv, mkt[None, :])
    member = np.zeros(ok.shape, bool)
    sector = np.array([inf.get(t, {}).get("sector") or "Other" for t in names])
    if kind == "stocks":
        f.update(statement_features(statements(names, ms, log), mc))
        ins = (S.get(SH + "m/insiders.json.gz") or {}).get("m") or {}      # officers and directors by the month their trades were filed
        ix = {t: i for i, t in enumerate(names)}
        buy, sell = np.zeros(ok.shape), np.zeros(ok.shape)
        for j, m in enumerate(ms):
            for t, x in (ins.get(m) or {}).items():
                if t in ix:
                    buy[ix[t], j], sell[ix[t], j] = len(x[0]), len(x[1])
        have = np.array([m >= "2008-04" for m in ms])
        b3, s3 = (sum(np.nan_to_num(roll(z, k)) for k in range(3)) for z in (buy, sell))
        f["insiders buying less selling"] = np.where(have[None, :], (b3 - s3) / (b3 + s3 + 1), np.nan)
        sp = S.get(SH + "sp500.json") or {}
        ix = {t: i for i, t in enumerate(names)}
        cur = set(sp.get("current") or [])
        ch = sorted(sp.get("changes") or [], key=lambda x: x[0], reverse=True)
        a = 0
        for j in range(len(ms) - 1, -1, -1):
            e = month_end(ms[j]).isoformat()
            while a < len(ch) and ch[a][0] > e:
                (cur.discard if ch[a][1] == "added" else cur.add if ch[a][1] == "removed" else (lambda _: None))(ch[a][2])
                a += 1
            for t in cur:
                if t in ix:
                    member[ix[t], j] = np.isfinite(px[ix[t], j])
        for nm in ("12-month momentum (last month left out)", "last month's return"):
            g = np.full(ok.shape, np.nan)
            for s in np.unique(sector):
                k = sector == s
                with np.errstate(all="ignore"):
                    g[k] = np.nanmean(np.where(ok[k], f[nm][k], np.nan), 0)
            f["its sector's " + nm] = g
    R = {k: rank(v, ok) for k, v in f.items()}
    return {"kind": kind, "names": names, "months": ms, "ok": ok, "feats": R, "member": member, "fwd1": forward(px, gap, 1), "fwd3": forward(px, gap, 3), "sector": sector,
            "title": [inf.get(t, {}).get("name") for t in names], "as_of": as_of, "raw_dv": dv, "px": px}
