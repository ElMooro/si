"""The biggest winners and losers of each theme, and the hottest stocks both ways (theme -> stocks, stock -> themes). Pure: rows in, rows
out; lambda_function does the reading.

Khalid, 2026-12-30: "when i click on any theme on this map it should show me the stocks and etfs affected the most either positively or
negatively. And with their gains or dumps pecentages ocer 1D, 1w, 1 M , 1 Quarter and yoy" and "add a section for hottest stocks which
obviously would track hottest stocks from hottest themes and also vice versa".

And his 16:57 UTC ask: "also add inflows and outflows to that stock etfs". A fund has a true flow: shares created and redeemed times NAV. A
stock has none, every buyer has a seller, so three readings stand beside it, each called what it is: `through` (the money that came into the
funds holding it times its weight in them), `press` (an estimate of buying against selling pressure from where each day closed in its range and
the dollars traded: Chaikin's money flow on true ranges) and what small investors do (the state of the Nasdaq retail tracker).

A theme's stocks are every US-listed stock its own funds hold (th_catalog names the funds; the ETF universe keeps every line of them) plus
the theme's fixed basket. A change is a close against the close 1 / 5 / 21 / 63 / 252 S&P 500 sessions earlier, on today's share count and
without dividends: the windows the rest of the page uses. A list of the biggest movers is where a wrong price shows first, so every change
is held against a second source before it is shown (settle), and one that cannot be settled is left blank with the reason.
"""
from bisect import bisect_left, bisect_right
from datetime import date

import th_build as B

WINDOWS = (("d", 1), ("w", 5), ("m", 21), ("q", 63), ("y", 252))
KEYS = tuple(k for k, _ in WINDOWS)
FLOW_WINDOWS = (("d", 1), ("w", 5), ("m", 20), ("q", 60), ("y", 252))      # the ETF universe's own windows, a session or three short of the price windows
OTC = {"ABBNY": "ABB (over the counter)", "FANUY": "Fanuc (over the counter)", "LYSDY": "Lynas Rare Earths (over the counter)", "NTDOY": "Nintendo (over the counter)",
       "PCRFY": "Panasonic (over the counter)", "TCEHY": "Tencent (over the counter)"}      # basket names no exchange lists: from the engine's own bars
TAIL = 330                    # sessions read of a name: a year and its attention window, a month back
SLACK = 5                     # calendar days a name's last trade may trail the day a window starts on
STEP = 3.0                    # a one-day step beyond 3-to-1 is looked at: a crash (heavily traded) or a share count nobody recorded
STEP_DOLLARS = 3.0            # ... it is a real one when the day's dollars are at least three times the usual
AGREE_PTS, AGREE_SHARE = 1.0, 0.02     # two sources agree within a point, or within a fiftieth of the move
MIN_CAP, MIN_DOLLARS = 5e8, 2e6        # the hot lists: $500M of market value and $2M traded a day
HOT = 75.0
LIST_N, PER_THEME = 100, 12


def canon(t):
    return str(t or "").upper().strip().replace("-", ".").replace("/", ".")


def at_days(spx_days):
    """{now, d, w, m, q, y: day} from the S&P 500's own sessions, oldest first"""
    out = {"now": spx_days[-1]}
    for k, n in WINDOWS:
        if len(spx_days) > n:
            out[k] = spx_days[-1 - n]
    return out


def tail_rows(doc, day_of, n=TAIL):
    """The last n sessions of a daily bank file [(day, close, dollars traded)] on today's share count: the file keeps each session as it was
    published and names the splits that came later ([[day, price factor], ...])."""
    rows = [r for r in (doc or {}).get("rows") or [] if isinstance(r, list) and len(r) >= 6 and r[0] is not None and r[4] and r[4] > 0][-n:]
    splits = [(str(d)[:10], float(f)) for d, f in (doc or {}).get("later_splits") or [] if f]
    out = []
    for r in rows:
        d, c = day_of(r[0]), float(r[4])
        dollars = c * float(r[5] or 0)
        for day, f in splits:
            if d < day:
                c *= f
        out.append((d, c, dollars))
    return despike(out)


def despike(rows):
    """A single day whose close is out by a share count (92.01 between 8.80 and 8.70) is a misprint: it takes the close before it."""
    out = list(rows)
    for i in range(1, len(out) - 1):
        a, b, c = out[i - 1][1], out[i][1], out[i + 1][1]
        if (b / a > 1.8 and b / c > 1.8 or b / a < 0.56 and b / c < 0.56) and 0.7 < c / a < 1.43:
            out[i] = (out[i][0], a, out[i][2])
    return out


def close_at(rows, d, slack=SLACK):
    i = bisect_right(rows, d, key=lambda r: r[0]) - 1
    if i < 0 or (date.fromisoformat(d) - date.fromisoformat(rows[i][0])).days > slack:
        return None
    return rows[i][1]


def changes(rows, at):
    """{window: percent}, None where the name has no close on that day; {} when it did not trade on the last session"""
    if not rows or rows[-1][0] != at["now"]:
        return {}
    last = rows[-1][1]
    out = {}
    for k in KEYS:
        a = close_at(rows, at[k]) if at.get(k) else None
        out[k] = round((last / a - 1) * 100, 2) if a else None
    return out


def pressure(doc, day_of, days):
    """([dollars over the last 1, 5, 20, 60, 252 sessions], [their share of all dollars traded, %]): each day's dollars traded times where it closed in its true range (+1 at the high, -1 at
    the low; a gap from the close before counts as range). An estimate of pressure, not a flow. None where the name lacks more than one session
    in twenty of the window. days: the S&P 500's sessions, oldest first."""
    n = FLOW_WINDOWS[-1][1]
    rows = [r for r in (doc or {}).get("rows") or [] if isinstance(r, list) and len(r) >= 6 and r[0] is not None and r[2] and r[3] and r[4]][-n - 12:]
    splits = [(str(d)[:10], float(f)) for d, f in (doc or {}).get("later_splits") or [] if f]
    by, prev = {}, None
    for r in rows:
        d, k = day_of(r[0]), 1.0
        for day, f in splits:
            if d < day:
                k *= f
        h, lo, c = r[2] * k, r[3] * k, r[4] * k
        if prev:
            hi, low = max(h, prev), min(lo, prev)
            dollars = r[4] * float(r[5] or 0)
            by[d] = ((2 * c - hi - low) / (hi - low) if hi > low else 0.0) * dollars, dollars
        prev = c
    out, part = [], []
    for _, w in FLOW_WINDOWS:
        got = [by[d] for d in days[-w:] if d in by]
        ok = len(days) >= w and got and len(got) >= 0.95 * w and days[-1] in by
        net, all_ = sum(x[0] for x in got), sum(x[1] for x in got)
        out.append(net if ok else None)
        part.append(round(100.0 * net / all_) if ok and all_ else None)
    return out, part


def money(xs):
    """dollars to four figures, None kept"""
    out = []
    for x in xs:
        if x is None or x != x:
            out.append(None)
        elif x == 0:
            out.append(0)
        else:
            k = 10 ** max(0, len(str(int(abs(x)))) - 4)
            out.append(int(round(x / k) * k))
    return out


def odd_step(rows, since=None):
    """the newest day inside the year of a step beyond STEP that the day's trading does not bear out, or None"""
    n = len(rows)
    for i in range(n - 1, max(0, n - 253), -1):
        r = rows[i][1] / rows[i - 1][1]
        if 1.0 / STEP < r < STEP:
            continue
        usual = sorted(x[2] for x in rows[max(0, i - 20):i])
        mid = usual[len(usual) // 2] if usual else 0
        if not (mid > 0 and rows[i][2] >= STEP_DOLLARS * mid):
            return rows[i][0]
    return None


def settle(ch, second, splits=()):
    """Hold each change against the second source's. -> (changes, [windows left blank], compared, agreed)
    The two agree: the first stands. They do not, but the first source records a split inside the window (the second takes splits into its older
    days once a month): the first stands. Otherwise nobody knows which is right: blank."""
    out, blank, n, ok = dict(ch), [], 0, 0
    for k in KEYS:
        a, b = ch.get(k), (second or {}).get(k)
        if a is None or b is None:
            continue
        n += 1
        if abs(a - b) <= max(AGREE_PTS, AGREE_SHARE * abs(a)):
            ok += 1
        elif not splits:
            out[k] = None
            blank.append(k)
    return out, blank, n, ok


def second_changes(t, prices):
    """the second source's own changes: {now/d/w/m/q/y: {ticker: close}} -> {window: percent}"""
    def px(k):
        m = prices.get(k) or {}
        return m.get(t) or m.get(t.replace(".", "-"))
    last = px("now")
    if not last:
        return {}
    return {k: round((last / px(k) - 1) * 100, 2) for k in KEYS if px(k)}


def theme_members(th, lines, directory):
    """A theme's US-listed stocks {ticker: (name, largest weight in its funds)}, and the fund holding most shares that trade only abroad
    (fund, how many). lines: {fund: {"rows": [[ticker, name, weight, shares, value, class, us, key]]}}; directory: {ticker: row} of listed stocks:
    a basket name no fund holds must be in it, because a dead company's ticker can belong to another one now."""
    out, abroad = {}, None
    for f in th["etfs"]:
        far = 0
        for r in (lines.get(f) or {}).get("rows") or []:
            if len(r) < 7:
                continue
            if r[5] == "Foreign stocks":
                far += 1
            if not (r[6] and r[0] and r[5] == "US stocks"):
                continue
            t = canon(r[0])
            w = r[2] or 0
            if t not in out or w > out[t][1]:
                out[t] = (r[1], w)
        if far and (abroad is None or far > abroad[1]):
            abroad = (f, far)
    for b in th["basket"]:
        t = canon(b)
        if t not in out and t in directory:
            out[t] = (directory[t].get("name"), 0)
    return out, abroad


# ------------------------------------------------------------------------------------------------------------------- heat on one yardstick
class Yardstick:
    """Ranks a value the way B.pct_ranks ranked the theme stocks, so a stock outside the themes is read on the same 0-100 scale and a
    theme stock keeps the heat it already has."""

    def __init__(self, values):
        self.v = sorted(x for x in values if x is not None and x == x)

    def pct(self, x):
        n = len(self.v)
        if x is None or x != x or n < 2:
            return None
        lo, hi = bisect_left(self.v, x), bisect_right(self.v, x)
        at = (lo + hi - 1) / 2.0 if hi > lo else lo - 0.5
        return max(0.0, min(100.0, 100.0 * at / (n - 1)))


def heat_of(raw, sticks, weights):
    """raw {mom, vol, p20, p60} on the yardsticks -> (heat, parts)"""
    fl = [x for x in (sticks["p20"].pct(raw.get("p20")), sticks["p60"].pct(raw.get("p60"))) if x is not None]
    parts = {"momentum": sticks["mom"].pct(raw.get("mom")), "attention": sticks["vol"].pct(raw.get("vol")), "inflows": sum(fl) / len(fl) if fl else None}
    if parts["momentum"] is None:
        return None, parts                # no half-year of prices: no heat
    return B.combine(parts, weights), parts


def price_part(rows, att_w):
    """{ticker: {mom, vol}} of one day -> {ticker: 0-100}: the two parts of heat that have a history, ranked among each other"""
    m = B.pct_ranks({k: r.get("mom") for k, r in rows.items()})
    v = B.pct_ranks({k: r.get("vol") for k, r in rows.items()})
    return {k: B.combine({"m": m.get(k), "v": v.get(k)}, {"m": 1 - att_w, "v": att_w}) for k in rows if m.get(k) is not None}


def hot_tables(stocks, belongs, themes_out, since):
    """stocks: {ticker: {heat, chg, parts, ch, cap, dollars, name, held, ...}}; belongs: {ticker: [theme ids]}.
    -> {"list": the market's hottest, "by_theme": {id: its hottest}, "through": themes by how hot their stocks are}"""
    tmap = {r["id"]: r for r in themes_out}
    ok = {t: r for t, r in stocks.items() if r.get("heat") is not None and (r.get("cap") or 0) >= MIN_CAP and (r.get("dollars") or 0) >= MIN_DOLLARS and not r.get("held")}
    order = sorted(ok, key=lambda t: (-ok[t]["heat"], -(ok[t].get("cap") or 0), t))
    real = {t: sorted((i for i in belongs.get(t, ()) if (tmap.get(i) or {}).get("kind") == "theme"), key=lambda i: -(tmap[i].get("heat") or 0)) for t in ok}
    by_theme, through = {}, []
    for r in themes_out:
        if r["kind"] != "theme":
            continue
        mine = [t for t in order if r["id"] in real[t]]
        by_theme[r["id"]] = mine[:PER_THEME]
        if len(mine) < 5:
            continue
        heats = [ok[t]["heat"] for t in mine]
        chg = sorted(ok[t]["chg"] for t in mine if ok[t].get("chg") is not None)
        hot = [t for t in mine if ok[t]["heat"] >= HOT]
        through.append({"id": r["id"], "n": len(mine), "hot": len(hot), "share": round(100.0 * len(hot) / len(mine), 1),
                        "median": round(heats[len(heats) // 2], 1), "chg": round(chg[len(chg) // 2], 1) if chg else None, "top": mine[:3]})
    rk = {x["id"]: i for i, x in enumerate(sorted(through, key=lambda x: -x["median"]))}
    th_rk = {i: n for n, i in enumerate(sorted((x["id"] for x in through), key=lambda i: -(tmap[i].get("heat") or 0)))}
    for x in through:
        x["ahead"] = th_rk[x["id"]] - rk[x["id"]]     # places its stocks rank above the theme's own heat
    through.sort(key=lambda x: (-x["median"], x["id"]))
    top = order[:LIST_N]
    return {"list": top, "since": {t: since.get(t) for t in top}, "themes_of": real, "by_theme": by_theme, "through": through, "eligible": len(ok)}


def runs(book, day, top):
    """book {day: [tickers]} with today's list put in -> (book, {ticker: first day of its unbroken stay})"""
    book = {**(book or {}), day: list(top)}
    book = {d: book[d] for d in sorted(book)[-400:]}
    days, out = sorted(book), {}
    for t in top:
        first = day
        for d in reversed(days):
            if d > day:
                continue
            if t not in book[d]:
                break
            first = d
        out[t] = first
    return book, out


# ------------------------------------------------------------------------------------------------------------------- the test on history
def stock_months(prices, values, spx_m, variant_months, att_w, first="1998-01", field_n=1500, top_n=20):
    """Heat's price-and-volume part on single stocks as they were, month by month: [(month, picks, next month's mean of the hottest, of the field)].
    prices {ticker: {ym: [day, total-return close, dollars]}} with dead companies in; values {ticker: {ym: [day, market value]}}; the field is the
    `field_n` largest companies of that month. A stock that leaves the market keeps its last price for its last month."""
    months = sorted(spx_m)
    out = []
    for i, ym in enumerate(months[:-1]):
        if ym < first:
            continue
        nx, back = months[i + 1], B.add_months(ym, -variant_months)
        if back not in spx_m:
            continue
        caps = sorted(((v[ym][1], t) for t, v in values.items() if v.get(ym) and v[ym][1]), reverse=True)[:field_n]
        rows = {}
        for _, t in caps:
            p = prices.get(t) or {}
            a, b = p.get(back), p.get(ym)
            if not (a and b and a[1] and b[1]):
                continue
            prior = [p[m][2] for m in (B.add_months(ym, -k) for k in range(1, 13)) if p.get(m) and len(p[m]) > 2 and p[m][2]]
            v = b[2] if len(b) > 2 else None
            rows[t] = {"mom": b[1] / a[1] / (spx_m[ym] / spx_m[back]), "vol": (v / (sum(prior) / len(prior))) if v and len(prior) >= 9 else None}
        if len(rows) < field_n // 2:
            continue
        sc = price_part(rows, att_w)
        fwd = {t: ((prices[t].get(nx) or prices[t][ym])[1] / prices[t][ym][1] - 1) for t in sc}
        best = sorted(sc, key=lambda t: (-sc[t], t))[:top_n]
        out.append((ym, best, sum(fwd[t] for t in best) / len(best), sum(fwd.values()) / len(fwd)))
    return out
