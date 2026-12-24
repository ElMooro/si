"""fd_size -- how much each kind of holder may have to trade on a date. Every size is an estimate with its assumption beside it.

US pension plans with a promised benefit are the only holders whose books and trades are both published, by the Federal
Reserve (Financial Accounts, table L.118 and L.120). Two things are taken from there: the money they really have (total assets
less the "claims on the sponsor", which is money the employer still owes and nobody can invest), and how much stock they
really traded each quarter. The second says how far they go back to their mix: only part of the way."""
import math
from datetime import date

import fd_core as C

BOND_SHARE = 0.30        # share of plan money that moves like a 10-year Treasury; the rest (property, private funds, cash) is taken as flat
# Fed series ids: private plans, then state and local plans
ASSETS = ("BOGZ1FL574090045Q", "BOGZ1FL224090045Q")
CLAIMS = ("BOGZ1FL573073005Q", "BOGZ1FL223073045Q")
STOCKS = ("BOGZ1LM573064143Q", "BOGZ1LM573064243Q", "BOGZ1FL223064045Q")
TRADES = ("BOGZ1FU573064143Q", "BOGZ1FU573064243Q", "BOGZ1FU223064045Q")
FED = ASSETS + CLAIMS + STOCKS + TRADES


def plan_books(F):
    """{quarter start: (money invested, stocks, stocks bought or sold in the quarter)} in $ billions"""
    out = {}
    for q in sorted(F[ASSETS[0]]):
        try:
            inv = sum(F[i][q] for i in ASSETS) - sum(F[i][q] for i in CLAIMS)
            out[q] = (inv / 1000, sum(F[i][q] for i in STOCKS) / 1000, sum(F[i][q] for i in TRADES) / 1000)
        except KeyError:
            continue
    return out


def full_flow(stocks, money, rs, rb, bond_share=BOND_SHARE):
    """$ billions of stock to buy (+) or sell (-) to go all the way back to the mix at the start"""
    w = stocks / money
    return stocks * (w * rs + bond_share * rb - rs)


def plan_history(books, ret, quarter_end):
    """one row a quarter: what going all the way back would have taken, and what plans did. ret(a, b) -> (stocks, bonds)"""
    qs, out = sorted(books), []
    for a, b in zip(qs, qs[1:]):
        x = ret(quarter_end(a), quarter_end(b))
        if x is None:
            continue
        inv, eq, _ = books[a]
        out.append({"d": quarter_end(b), "full": full_flow(eq, inv, *x), "did": books[b][2], "money": inv, "stocks": eq, "s": x[0], "b": x[1]})
    return out


def traded_share(hist, since="2011"):
    """did = usual + share x full, both as a share of plan money"""
    v = [h for h in hist if h["d"] >= since]
    if len(v) < 24:
        return None
    f = C.ols([[1.0, h["full"] / h["money"]] for h in v], [h["did"] / h["money"] for h in v])
    c, _ = C.corr([h["full"] / h["money"] for h in v], [h["did"] / h["money"] for h in v])
    return {"since": v[0]["d"], "n": len(v), "share": f[0][1], "t": f[1][1], "usual": f[0][0], "miss": f[2], "corr": c}


def pension(books, share, rs, rb):
    q = max(books)
    inv, eq, _ = books[q]
    full = full_flow(eq, inv, rs, rb)
    return {"money_bn": C.r(inv, 0), "stocks_bn": C.r(eq, 0), "stock_share_pct": C.r(100 * eq / inv, 1), "books_of": ("%s-%s" % (q[:4], {"01": "03-31", "04": "06-30", "07": "09-30", "10": "12-31"}[q[5:7]])), "full_bn": C.r(full, 0), "usual_bn": C.r(full * share["share"], 0),
            "share_pct": C.r(100 * share["share"], 0), "every_quarter_bn": C.r(share["usual"] * inv, 0), "miss_bn": C.r(share["miss"] * inv, 0)}


def mixed(assets_bn, stock_share, rs, rb):
    """a fund with only stocks and bonds, all the way back"""
    return assets_bn * stock_share * (1 - stock_share) * (rb - rs)


# ------------------------------------------------------------------------------------------------ options
def norm_cdf(x):
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))


def greeks(S, K, T, iv, call, r=0.04):
    """(delta, gamma) from Black and Scholes, or None"""
    if not (S > 0 and K > 0 and T > 0 and iv and iv > 0.01):
        return None
    sq = iv * math.sqrt(T)
    d1 = (math.log(S / K) + (r + iv * iv / 2) * T) / sq
    return norm_cdf(d1) - (0 if call else 1), math.exp(-d1 * d1 / 2) / math.sqrt(2 * math.pi) / (S * sq)


def paired(rows, spot, floor=20000):
    """open interest that sits in calls and puts of one strike in nearly equal number: the mark of a financing trade (a box),
    which has no view on the market and nothing to hedge. {strike: contracts on each side}"""
    c, p = {}, {}
    for x in rows:
        (c if x[1] else p)[x[0]] = float(x[2] or 0)
    out = {}
    for k in set(c) & set(p):
        a, b = min(c[k], p[k]), max(c[k], p[k])
        if spot > 2000 and a >= floor and a >= .85 * b:          # index options only: boxes are done where exercise is only at expiry
            out[k] = a
    return out


def expiry_size(rows, spot, today, iso):
    """one underlying, one expiry: money covered, split by side, delta-weighted, without financing pairs, and dealer gamma"""
    T = max((date.fromisoformat(iso) - today).days + 0.7, 0.3) / 365.0
    box = paired(rows, spot)
    calls = puts = delta = gamma = fin = 0.0
    m = 100 * spot / 1e9
    for x in rows:
        k, call, oi = float(x[0]), bool(x[1]), float(x[2] or 0)
        if oi <= 0:
            continue
        if call:
            calls += oi * m
        else:
            puts += oi * m
        keep = oi - box.get(x[0], 0)
        fin += (oi - keep) * m
        g = greeks(spot, k, T, float((x[5] if len(x) > 5 else 0) or 0), call)
        if g and keep > 0:
            delta += abs(g[0]) * keep * m
            gamma += (1 if call else -1) * g[1] * keep * 100 * spot * spot * 0.01 / 1e9
    return {"calls": calls, "puts": puts, "total": calls + puts, "financing": fin, "delta": delta, "gamma": gamma, "boxes": sorted(box)}


def strikes(rows, spot, step, lo=.80, hi=1.15, scale=1.0):
    """{bucket: [calls, puts]} open interest within reach of the price, financing pairs left out; totals only"""
    box, out = paired(rows, spot), {}
    for x in rows:
        k = float(x[0]) * scale
        if not lo * spot * scale <= k <= hi * spot * scale:
            continue
        oi = float(x[2] or 0) - box.get(x[0], 0)
        if oi > 0:
            b = int(round(k / step) * step)
            out.setdefault(b, [0.0, 0.0])[0 if x[1] else 1] += oi / (1 if scale == 1.0 else scale)
    return out


def collar_strikes(rows, start_price):
    """the JPMorgan hedged fund's three strikes, looked for where it has put them every quarter since 2019: a put bought about
    5.4% under the S&P 500 of the last quarter-end, a put sold about 20% under and a call sold 2% to 8% over, each a multiple of
    5 and each in the same number of contracts. Other traders use the same expiry, so the three are chosen together: the set
    whose open contracts are closest to equal wins, and round strikes, where everyone trades, count against it"""
    def some(call, a, b):
        return [(float(x[2] or 0), float(x[0])) for x in rows if bool(x[1]) == call and a <= float(x[0]) / start_price <= b and (x[2] or 0) >= 12000 and float(x[0]) % 5 == 0]
    best = None
    for p in some(False, .943, .955):
        for lo in some(False, .793, .804):
            for c in some(True, 1.02, 1.08):
                q = [math.log(v[0]) for v in (p, lo, c)]
                score = max(q) - min(q) + .1 * sum(v[1] % 25 == 0 for v in (p, lo, c)) + 8 * abs(p[1] / start_price - .946) + 8 * abs(lo[1] / start_price - .798)
                if best is None or score < best[0]:
                    best = (score, p, lo, c)
    if best is None or best[0] > .45:
        return None
    _, p, lo, c = best
    return {"put": p[1], "low_put": lo[1], "call": c[1], "contracts": min(p[0], lo[0], c[0]), "fit": round(best[0], 2)}


def funds_collar(filings):
    """[{series, period, opts}] from the funds' own monthly filings -> one row a hedge, oldest first"""
    out = {}
    for f in filings:
        leg = {}
        for o in f.get("opts") or []:
            try:
                leg[(o[3], o[4])] = (float(o[6]), abs(float(o[1])), o[7])
            except (TypeError, ValueError, IndexError):
                continue
        try:
            a, b, c = leg[("Put", "Purchased")], leg[("Put", "Written")], leg[("Call", "Written")]
        except KeyError:
            continue
        out[(f["series"], a[2])] = {"fund": f.get("name"), "series": f["series"], "expires": a[2], "put": a[0], "low_put": b[0], "call": c[0], "contracts": a[1], "period": f["period"]}
    return [out[k] for k in sorted(out, key=lambda k: (k[1], k[0]))]
