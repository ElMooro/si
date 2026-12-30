"""Metal by metal: what its price, its users' factories and its makers' order books say, and what the stocks of those who dig, make and use it did next.

Demand = output of the industries that buy the metal, each weighted by what it buys (the government's detailed use table), known a month later."""
import numpy as np

import signs as G
import study as Y

# metal: price series, rows of the use table that hold it, G.17 and M3 codes of its makers, industries that dig or make it (stocks), French group for the long record
METAL = {
    "Steel": ("ppi:steel_mill", ("331110", "331200"), "G3311A2", "A31A", ("Steel",), "Steel"),
    "Iron ore": ("pink:Iron ore, cfr spot", ("331110", "331200"), "G3311A2", "A31A", ("Steel", "Other Industrial Metals & Mining"), "Mines"),
    "Copper": ("pink:Copper", ("331420", "212230", "335920"), "G21223", "AANM", ("Copper",), "Mines"),
    "Aluminum": ("pink:Aluminum", ("331313", "33131B"), "G3313", "AANM", ("Aluminum",), "Steel"),
    "Nickel": ("pink:Nickel", ("331410", "331490"), "G3314", "AANM", ("Other Industrial Metals & Mining",), "Mines"),
    "Zinc": ("pink:Zinc", ("331410", "331490"), "G3314", "AANM", ("Other Industrial Metals & Mining",), "Mines"),
    "Lead": ("pink:Lead", ("331410", "331490"), "G3314", "AANM", ("Other Industrial Metals & Mining",), "Mines"),
    "Tin": ("pink:Tin", ("331410", "331490"), "G3314", "AANM", ("Other Industrial Metals & Mining",), "Mines"),
    "Silver": ("pink:Silver", ("331410", "331490"), "G21222", None, ("Silver",), "Gold"),
    "Platinum": ("pink:Platinum", ("331410", "331490"), "G21222", None, ("Other Precious Metals & Mining",), "Gold"),
    "Gold": ("pink:Gold", ("331410",), "G21222", None, ("Gold",), "Gold"),
    "Coking coal": ("ppi:coalppi", ("331110",), "N2121", None, ("Coking Coal", "Thermal Coal"), "Coal"),
    "Scrap steel": ("ppi:scrap", ("331110", "331510"), "G3311A2", "A31A", ("Steel",), "Steel"),
}
# output series of every buying industry in the use table, by the longest code that fits
OUT = {"3211": "N3211", "3212": "G3212", "3219": "G3219", "3221": "G3221", "3222": "G3222", "3271": "G3271", "3272": "G3272", "3273": "G3273", "3274": "G3274", "3279": "G3279", "3311": "G3311A2", "3312": "G3311A2",
       "3313": "G3313", "3314": "G3314", "3315": "G3315", "3321": "N3321", "3322": "N3322", "3323": "N3323", "3325": "G3325", "3326": "N3326", "3327": "G3327", "3328": "N3328", "3329": "G3329", "332": "G332",
       "33311": "G33311", "33312": "G33312", "33313": "N33313", "3332": "G3332", "3333": "G3333A9", "3334": "G3334", "3335": "G3335", "3336": "G3336", "3339": "G3333A9", "333": "G333", "3341": "G3341", "3342": "G3342",
       "3343": "G3343", "3344": "G3344", "3345": "G3345", "3346": "G334", "3351": "G3351", "3352": "G3352", "3353": "G3353", "3359": "G3359", "3361": "G3361", "3362": "G3362", "3363": "G3363", "3364": "G3364", "3365": "N3365",
       "3366": "G3366", "3369": "N3369", "3371": "N3371", "3372": "G3372A9", "3379": "G337", "3391": "N3391", "3399": "G339", "311": "G311", "312": "G312", "324": "G324", "325": "G325", "326": "G326", "323": "G323", "2211": "G2211",
       "2111": "G211", "211": "G211", "212": "G212", "213": "G213", "339": "G339", "337": "G337"}
BUILD = {"2334": "d:starts", "2332": "d:nonres_cons", "2303": "d:cons_total", "230": "d:cons_total"}


def buyers(W, rows):
    """{buyer code: share of these rows' purchases}"""
    tot = {}
    for r in rows:
        for c, v in (W.use.get(r) or {}).items():
            if v > 0 and not c.startswith(("T", "F")):
                tot[c] = tot.get(c, 0) + v
    s = sum(tot.values())
    return {c: v / s for c, v in sorted(tot.items(), key=lambda x: -x[1])}


def series_of(W, c):
    for n in range(len(c), 1, -1):
        if c[:n] in OUT and "ip:" + OUT[c[:n]] in W.D:
            return "ip:" + OUT[c[:n]], 1
        if c[:n] in BUILD:
            return BUILD[c[:n]], 2 if BUILD[c[:n]] != "d:starts" else 1
    return None, 0


def demand(W, rows, months=12):
    """growth of the buyers' output, weighted by what they buy; and the share of buyers we can see"""
    B = buyers(W, rows)
    num, den, seen = np.zeros(len(W.months)), np.zeros(len(W.months)), 0.
    for c, w in B.items():
        k, lag = series_of(W, c)
        if k:
            seen += w
            g = G.later(G.grow(G.smooth(W.line(k), 3), months), lag)
            ok = np.isfinite(g)
            num += np.where(ok, w * np.nan_to_num(g), 0)
            den += np.where(ok, w, 0)
    with np.errstate(all="ignore"):
        return np.where(den > .3, num / den, np.nan), seen


def table(W):
    """{metal: {sign: line}} known at each month's end"""
    out = {}
    for m, (p, rows, ip, m3, _, _) in METAL.items():
        lag = 0 if p.startswith("pink") else 1
        P = W.line(p)
        d = {"price_yoy": G.later(G.grow(P, 12), lag), "price_3m": G.later(G.grow(P, 3), lag), "demand_yoy": demand(W, rows)[0], "demand_6m": demand(W, rows, 6)[0]}
        u = W.code("utl", [ip])
        if u is not None:
            d["makers_use_chg"] = G.later(G.smooth(u, 3) - G.later(G.smooth(u, 3), 12), 1)
        if m3:
            for k, part in (("orders_yoy", "NO"), ("backlog_yoy", "UO")):
                d[k] = G.later(G.grow(G.smooth(W.line("m3:" + m3 + part), 3), 12), 2)
        d["demand_less_output"] = d["demand_yoy"] - G.later(G.grow(G.smooth(W.line("ip:" + ip), 3), 12), 1) if "ip:" + ip in W.D else np.full(len(P), np.nan)
        out[m] = d
    return out


def users(W, rows, inds, ret, least=.03):
    """return of the metal's listed users, weighted by what they buy"""
    from industries import MAP
    B = buyers(W, rows)
    w = np.zeros(len(inds))
    for j, n in enumerate(inds):
        if str(n) in MAP and not str(n) in ("Steel", "Copper", "Aluminum", "Other Industrial Metals & Mining"):
            w[j] = sum(v for c, v in B.items() if any(c.startswith(p) for p in MAP[str(n)]["bea"]))
    return w


def when(x, f, h):
    """after a reading above its own ten-year middle against below it: mean of what came next, difference and its t (overlap counted), share of months right"""
    ok = np.isfinite(x) & np.isfinite(f)
    if ok.sum() < 60:
        return None
    a, b = x[ok], f[ok]
    z = np.where(a > 0, 1., 0.)
    if z.min() == z.max():
        return None
    e = (z - z.mean()) * (b - b.mean())
    s = e.mean() / z.var()
    u = b - b.mean() - s * (z - z.mean())
    m = (z - z.mean()) * u
    v = m @ m / len(m)
    for k in range(1, h):
        v += 2 * (1 - k / h) * (m[k:] @ m[:-k]) / len(m)
    return float(b[z == 1].mean()), float(b[z == 0].mean()), float(s / (np.sqrt(max(v, 1e-12) / len(m)) / z.var())), int(ok.sum()), float(((a > 0) == (b > np.median(b))).mean())
