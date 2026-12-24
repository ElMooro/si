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


def closes(kind, ms):
    """month ends -> (names, price [names x months], last-day dollar volume, days between the last price and the month end)."""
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
    return names, px, dv, gap, str(doc.get("as_of") or "")[:10]


def day_file(kind, day):
    """the newest day's file on or before `day` (weekends and holidays step back)."""
    d = date.fromisoformat(day)
    for k in range(7):
        x = (d - timedelta(days=k)).isoformat()
        raw = S.get("%s%s/d/%s/%s.json.gz" % (SH, kind, x[:4], x))
        if raw:
            return x, raw
    return None, {}


def back_days(day, n):
    """the same day of the month, 0..n months earlier."""
    y, m, d = int(day[:4]), int(day[5:7]), int(day[8:10])
    out = []
    for k in range(n + 1):
        i = y * 12 + m - 1 - k
        e = month_end("%04d-%02d" % (i // 12, i % 12 + 1)).day
        out.append("%04d-%02d-%02d" % (i // 12, i % 12 + 1, min(d, e)))
    return out[::-1]


def prices_on(kind, names, days, since=""):
    """[names x days] total-return closes and dollars traded; a split after the bank's last full reload (`since`)
    is undone in the older columns."""
    with ThreadPoolExecutor(12) as ex:
        files = list(ex.map(lambda d: day_file(kind, d), days))
    row = {t: i for i, t in enumerate(names)}
    px, dv = np.full((len(names), len(days)), np.nan), np.full((len(names), len(days)), np.nan)
    for j, (_, raw) in enumerate(files):
        for t, v in raw.items():
            i = row.get(t)
            if i is not None and v[5]:
                px[i, j] = v[5]
                dv[i, j] = (v[3] or 0) * (v[4] or 0)
    a = S.get(SH + "actions.json.gz") or {}
    ax = {c: i for i, c in enumerate(a.get("columns") or [])}
    for r in a.get("rows") or []:
        if "split" in str(r[ax["action"]]) and since and since < str(r[ax["date"]])[:10] <= days[-1] and r[ax["ticker"]] in row:
            try:
                f = float(r[ax["value"]])
            except (TypeError, ValueError):
                continue
            i = row[r[ax["ticker"]]]
            old = np.array([d is not None and d < str(r[ax["date"]])[:10] for d, _ in files])
            if f > 0:
                px[i, old] /= f
    return px, dv, [d for d, _ in files]


def today_prices(kind, names, day, n=72, since=""):
    """the same day of each of the last n months, so that today is measured exactly as the lessons were."""
    return prices_on(kind, names, back_days(day, n), since)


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


def statements(tickers, ends, log=print):
    """[len(tickers) x months] arrays of trailing-year flows and latest balances, each entering the month after it was filed."""
    names = ["ttm_" + k for k in KEEP] + list(STOCK) + ["ttm_revenue_y", "ttm_gp_y", "assets_y", "shareswadil_y", "sue", "age"]
    A = {k: np.full((len(tickers), len(ends)), np.nan, dtype=np.float64) for k in names}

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


def panel(kind="stocks", today=True, log=print, late=0):
    """the lessons (one column a finished month) and, as a last column, today. late=k: before it, the same day k months ago, whose
    k-month outcome became known only today - the newest lesson there is.
    -> names, months, ok (in the running), feats {name: ranked array}, member (S&P 500), fwd1, fwd3, sector, title, as_of."""
    st = S.get(SH + "_state.json") or {}
    bank = "sep" if kind == "stocks" else "sfp"
    day = st.get(bank + "_last_day") or date.today().isoformat()
    full = shift(day[:7], 0) if (month_end(day[:7]) - date.fromisoformat(day)).days == 0 else shift(day[:7], -1)
    ms = months("1997-12", full)
    inf = info()
    names, px, dv, gap, since = closes(bank, ms)
    with np.errstate(all="ignore"):
        have = np.isfinite(px)
    if kind == "stocks":
        keep = np.array(["common" in inf.get(t, {}).get("cat", "").lower() for t in names])
    else:
        keep = np.array([inf.get(t, {}).get("cat", "").upper().startswith("ETF") and not any(w in str(inf.get(t, {}).get("name") or "").lower() for w in LEVERED) for t in names])
    names = [t for t, k in zip(names, keep) if k]
    px, dv, gap, have = px[keep], dv[keep], gap[keep], have[keep]
    lab = list(ms)
    now = None
    if today:
        now, ndv, had = today_prices(bank, names, day, since=since)
        day = had[-1]
        extra = ([-1 - late] if late else []) + [-1]              # which of the same-day columns join the panel
        for c in extra:
            px, dv, gap = np.column_stack([px, now[:, c]]), np.column_stack([dv, ndv[:, c]]), np.column_stack([gap, np.where(np.isfinite(now[:, c]), 0, np.nan)])
            lab.append(had[c])
    live = np.isfinite(px) & (np.nan_to_num(gap, nan=99) <= 6)
    ok = np.zeros(px.shape, bool)
    mc = None
    if kind == "stocks":
        mn, mv, _, _, _ = closes("mcap", ms)
        mi = {t: i for i, t in enumerate(mn)}
        mc = np.full(px.shape, np.nan)
        for i, t in enumerate(names):
            if t in mi:
                mc[i, :len(ms)] = mv[mi[t]] * 1e6
        if today:
            for c in extra:
                _, raw = day_file("daily", had[c])
                for i, t in enumerate(names):
                    v = raw.get(t)
                    if v and v[0]:
                        mc[i, len(ms) + extra.index(c)] = v[0] * 1e6
        size, top = np.where(live & np.isfinite(mc), mc, -1), TOP
    else:
        y = np.isfinite(roll(px, 13))
        if today:
            for e, c in enumerate(extra):
                y[:, len(ms) + e] = np.isfinite(now[:, c - 13])
        size, top = np.where(live & y & (np.nan_to_num(dv) > 2e6), dv, -1), 600
    for j in range(px.shape[1]):
        i = np.argsort(-size[:, j])[:top]
        ok[i[size[i, j] > 0], j] = True
    use = ok.any(1)
    names = [t for t, u in zip(names, use) if u]
    px, dv, gap, ok = px[use], dv[use], gap[use], ok[use]
    mc = mc[use] if mc is not None else None
    n = len(ms)
    log("%s: %d names over %d months, %d in the running now, as of %s" % (kind, len(names), n, int(ok[:, -1].sum()), lab[-1]))
    med = lambda P, O: np.array([np.nanmedian(P[O[:, j], j]) if O[:, j].any() and np.isfinite(P[O[:, j], j]).any() else np.nan for j in range(P.shape[1])])  # noqa: E731
    with np.errstate(all="ignore"):
        lp = np.log(px[:, :n])
        f = price_features(px[:, :n], dv[:, :n], med(lp - roll(lp, 1), ok[:, :n])[None, :])
        if today:
            now = now[use]
            ln = np.log(now)
            g = price_features(now, None, med(ln - roll(ln, 1), np.isfinite(now) & ok[:, -1:])[None, :])
            g["money traded"] = np.log(np.nan_to_num(ndv[use]) + 1)
            f = {k: np.column_stack([v] + [g[k][:, c] for c in extra]) for k, v in f.items()}
    member = np.zeros(ok.shape, bool)
    sector = np.array([inf.get(t, {}).get("sector") or "Other" for t in names])
    ends = [month_end(m).isoformat() for m in ms] + [(date.fromisoformat(d) + timedelta(days=1)).isoformat() for d in lab[n:]]
    if kind == "stocks":
        by = np.argsort(ends, kind="mergesort")                  # the late lesson can fall before the last month end
        A = statements(names, [ends[i] for i in by], log)
        f.update(statement_features({k: v[:, np.argsort(by)] for k, v in A.items()}, mc))
        ins = (S.get(SH + "m/insiders.json.gz") or {}).get("m") or {}      # officers and directors by the month their trades were filed
        ix = {t: i for i, t in enumerate(names)}
        b3, s3 = np.zeros(ok.shape), np.zeros(ok.shape)
        mm = [x[:7] for x in lab]
        for j, m in enumerate(mm):                               # the late lesson leaves out its own month: part of it was still to come
            for q in range(3):
                for t, x in (ins.get(shift(m, -q - (1 if late and today and j == n else 0))) or {}).items():
                    if t in ix:
                        b3[ix[t], j] += len(x[0])
                        s3[ix[t], j] += len(x[1])
        seen = np.array([m >= "2008-04" for m in mm])
        f["insiders buying less selling"] = np.where(seen[None, :], (b3 - s3) / (b3 + s3 + 1), np.nan)
        sp = S.get(SH + "sp500.json") or {}
        cur = set(sp.get("current") or [])
        ch = sorted(sp.get("changes") or [], key=lambda x: x[0], reverse=True)
        a = 0
        for j in sorted(range(len(ends)), key=lambda q: ends[q], reverse=True):
            while a < len(ch) and ch[a][0] > ends[j]:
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
    f1, f3 = np.full(ok.shape, np.nan), np.full(ok.shape, np.nan)
    f1[:, :n], f3[:, :n] = forward(px[:, :n], gap, 1), forward(px[:, :n], gap, 3)
    late_y = now[:, -1] / now[:, -1 - late] - 1 if today and late else None
    return {"last": n - 1, "late": late_y, "kind": kind, "names": names, "months": [m[:7] for m in lab], "ok": ok, "feats": R, "member": member, "fwd1": f1, "fwd3": f3, "sector": sector,
            "title": [inf.get(t, {}).get("name") for t in names], "as_of": lab[-1], "px": px, "has_today": bool(today), "since": since, "bank": bank}
