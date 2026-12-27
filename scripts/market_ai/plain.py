"""plain - a tested rule said in words, so that the page shows what was tested and not the larger idea it came from."""
from __future__ import annotations

import ast

import ideas as I

NAMES = dict(I.NAMES, oil="oil", gold="gold", silver="silver", copper="copper", loans="bank loans", tb3="the 3-month bill yield", efa="developed market stocks", bund="the German 10-year yield", iwm="small companies", btp="the Italian 10-year yield",
             spy="the S&P 500", broad="the broad dollar", ea3m="the euro 3-month rate", mbase="the Fed's base money", debt_gdp="US government debt against GDP", effr="the fed funds rate", stlfsi="the St. Louis Fed stress index", em_oas="the emerging market company spread",
             trade="the US trade balance", dgs3mo="the 3-month Treasury yield", jp3m="the Japanese 3-month rate", krw="the dollar against the won", nikkei="the Nikkei", indpro="industrial production", aud="the Australian dollar", kospi="Korean stocks",
             brl="the dollar against the real", bvsp="Brazilian stocks", gilt10="the UK 10-year yield", gbp="the pound", mxn="the dollar against the Mexican peso", chf="the dollar against the Swiss franc", jgb10="the Japanese 10-year yield", sse="Chinese stocks",
             ief="7-10 year Treasuries", profits="company profits", xlf="financial stocks", nfci="the Chicago Fed conditions index", hours="factory hours", tcu="factory capacity in use", cfnai="the Chicago Fed activity index", gdp="GDP", retail="retail sales",
             xly="consumer discretionary stocks", xlp="consumer staples stocks", caseshiller="home prices", payems="jobs", temp_help="temporary help jobs", ca_ur="California unemployment", black_ur="Black unemployment", rsp="the equal-weight S&P 500", hyg="high yield bonds",
             eth="Ether", lqd="investment grade bonds", xli="industrial stocks", xlk="technology stocks", xle="energy stocks", xlv="health care stocks", xlb="materials stocks")
RATE = {"hy", "ig", "ccc", "t10y3m", "t10y2y", "real10", "dgs10", "dgs2", "dgs30", "bei10", "dff", "sofr_max", "ted", "unrate", "mort30", "tb3", "bund", "btp", "ea3m", "effr", "dgs3mo", "jp3m", "gilt10", "jgb10", "em_oas", "ca_ur", "black_ur"}
THEN = {"spx_3m": ("the S&P 500 {} over the next 3 months", "higher", "lower"), "spx_6m": ("the S&P 500 {} over the next 6 months", "higher", "lower"), "spx_12m": ("the S&P 500 {} over the next 12 months", "higher", "lower"),
        "spx_dd6": ("a {} S&P 500 fall within 6 months", "smaller", "deeper"), "spx_dd12": ("a {} S&P 500 fall within 12 months", "smaller", "deeper"), "btc_12m": ("Bitcoin {} over the next 12 months", "higher", "lower"), "btc_dd12": ("a {} Bitcoin fall within 12 months", "smaller", "deeper"),
        "rec12": ("a recession within 12 months {}", "more likely", "less likely"), "rec18": ("a recession within 18 months {}", "more likely", "less likely"), "dollar_6m": ("the dollar {} over the next 6 months", "higher", "lower"),
        "eem_6m": ("emerging market stocks {} over the next 6 months", "higher", "lower"), "eem_12m": ("emerging market stocks {} over the next 12 months", "higher", "lower"), "dgs10_chg6": ("the 10-year yield {} over the next 6 months", "higher", "lower"),
        "gold_6m": ("gold {} over the next 6 months", "higher", "lower"), "gold_12m": ("gold {} over the next 12 months", "higher", "lower"), "unrate_12m": ("unemployment {} over the next 12 months", "higher", "lower"), "ndx_12m": ("the Nasdaq 100 {} over the next 12 months", "higher", "lower"),
        "spx_vs_eem_6m": ("the S&P 500 {} emerging markets over the next 6 months", "ahead of", "behind"), "efa_12m": ("developed market stocks {} over the next 12 months", "higher", "lower"), "oil_12m": ("oil {} over the next 12 months", "higher", "lower"),
        "copper_12m": ("copper {} over the next 12 months", "higher", "lower"), "tlt_12m": ("long Treasuries {} over the next 12 months", "higher", "lower"), "eur_3m": ("the euro {} over the next 3 months", "higher", "lower"), "hy_chg6": ("the high yield spread {} over the next 6 months", "wider", "narrower")}


def _n(v):
    return "{:,.10g}".format(v)


def _num(e):
    if isinstance(e, ast.UnaryOp) and isinstance(e.op, ast.USub):
        v = _num(e.operand)
        return None if v is None else -v
    if isinstance(e, ast.BinOp) and _num(e.left) is not None and _num(e.right) is not None:
        a, b = _num(e.left), _num(e.right)
        return {ast.Add: a + b, ast.Sub: a - b, ast.Mult: a * b, ast.Div: a / b if b else None}.get(type(e.op))
    return e.value if isinstance(e, ast.Constant) and isinstance(e.value, (int, float)) else None


def _call(e):
    return (e.func.id, e.args) if isinstance(e, ast.Call) and isinstance(e.func, ast.Name) else (None, [])


def _months(e):
    n = _num(e)
    return "a year" if n == 12 else "%s years" % _n(n / 12) if n and n % 12 == 0 else "a month" if n == 1 else "%s months" % _n(n)


def thing(e):
    if isinstance(e, ast.Name):
        return NAMES[e.id]
    if _num(e) is not None:
        return _n(_num(e))
    f, a = _call(e)
    if f == "avg":
        return "the %s average of %s" % (_months(a[1]).replace("a year", "12-month").replace("a month", "1-month").replace(" months", "-month").replace(" years", "-year"), thing(a[0]))
    if f in ("hi", "lo"):
        return "the %s of %s in %s" % ("high" if f == "hi" else "low", thing(a[0]), _months(a[1]))
    if f == "lagm":
        return "%s %s earlier" % (thing(a[0]), _months(a[1]))
    if f == "ratio":
        return "%s against %s" % (thing(a[0]), thing(a[1]))
    if f == "yoy":
        return "the change on a year in %s" % thing(a[0])
    if f in ("pct", "chg"):
        return "the change over %s in %s" % (_months(a[1]), thing(a[0]))
    if f == "absv":
        return "the size of %s" % thing(a[0])
    if f == "z":
        return "how unusual %s is for the last %s" % (thing(a[0]), _months(a[1]))
    if f == "rank":
        return "the place of %s in the last %s" % (thing(a[0]), _months(a[1]))
    if f == "from_hi":
        return "%s against its high of %s" % (thing(a[0]), _months(a[1]))
    if f == "from_lo":
        return "%s against its low of %s" % (thing(a[0]), _months(a[1]))
    if isinstance(e, ast.BinOp):
        if isinstance(e.op, (ast.Mult, ast.Div)) and (_num(e.right) is not None or _num(e.left) is not None):
            return thing(e.left if _num(e.right) is not None else e.right)     # only a change of unit
        w = {ast.Add: "plus", ast.Sub: "minus", ast.Div: "against", ast.Mult: "times"}[type(e.op)]
        return "%s %s %s" % (thing(e.left), w, thing(e.right))
    raise ValueError("no words")


def _signs(e):
    """[(a > 0) + (b < 1) + ...] -> its parts; [] when it is anything else."""
    if isinstance(e, ast.BinOp) and isinstance(e.op, ast.Add):
        a, b = _signs(e.left) or ([e.left] if isinstance(e.left, ast.Compare) else []), [e.right] if isinstance(e.right, (ast.Compare, ast.BinOp)) else []
        return a + b if a and b else []
    return []


def when(e):
    if isinstance(e, ast.BinOp) and isinstance(e.op, (ast.BitAnd, ast.BitOr)):
        return "%s %s %s" % (when(e.left), "and" if isinstance(e.op, ast.BitAnd) else "or", when(e.right))
    f, a = _call(e)
    if f == "recent":
        return "%s at some point in the last %s" % (when(a[0]), _months(a[1]))
    if f == "held":
        return "%s for %s" % (when(a[0]), _months(a[1]))
    if f in ("cross_up", "cross_dn"):
        w, x, lv = ("rising" if f == "cross_up" else "falling"), a[0], _num(a[1])
        if isinstance(x, ast.BinOp) and isinstance(x.op, ast.Sub) and lv == 0:
            return "%s %s through %s" % (thing(x.left), w, thing(x.right))
        return "%s %s through %s" % (thing(x), w, thing(a[1]))
    if not (isinstance(e, ast.Compare) and len(e.ops) == 1):
        raise ValueError("no words")
    x, up, v, y = e.left, isinstance(e.ops[0], (ast.Gt, ast.GtE)), _num(e.comparators[0]), e.comparators[0]
    signs = _signs(x)
    if signs and v is not None:                                             # several signs counted together
        return "%s %s of these %d signs: %s" % ("at least" if up else "at most", _n(v), len(signs), "; ".join(when(s) for s in signs))
    g, b = _call(y)
    if g in ("hi", "lo", "avg") and ast.dump(b[0]) == ast.dump(x):
        return "%s at its %s of %s" % (thing(x), "high" if g == "hi" else "low", _months(b[1])) if g != "avg" else "%s %s its %s-month average" % (thing(x), "above" if up else "below", _n(_num(b[1])))
    if isinstance(x, ast.BinOp) and isinstance(x.op, ast.Sub) and v is not None:
        g, b = _call(x.right)
        if g in ("hi", "lo") and ast.dump(b[0]) == ast.dump(x.left):
            return "%s %s%s %s its %s of %s" % (thing(x.left), _n(abs(v)), " points" if isinstance(x.left, ast.Name) and x.left.id in RATE else "", "above" if g == "lo" else "below", "low" if g == "lo" else "high", _months(b[1]))
    f, a = _call(x)
    if v is not None and f in ("pct", "chg", "yoy"):
        t = thing(a[0]) if _call(a[0])[0] != "yoy" else "the growth of " + thing(_call(a[0])[1][0])
        span = "on a year" if f == "yoy" else "over " + _months(a[1])
        inner = a[0].id if isinstance(a[0], ast.Name) else None
        u = "%" if f in ("pct", "yoy") else " points" if inner in RATE or _call(a[0])[0] == "yoy" else ""
        if v == 0:
            return "%s %s %s" % (t, "up" if up else "down", span)
        same = (v > 0) == up
        return "%s %s %s than %s%s %s" % (t, "up" if v > 0 else "down", "more" if same else "less", _n(abs(v)), u, span)
    if v is not None and f == "from_hi":
        return "%s more than %s%% below its high of %s" % (thing(a[0]), _n(-v), _months(a[1])) if not up else "%s within %s%% of its high of %s" % (thing(a[0]), _n(-v), _months(a[1]))
    if v is not None and f == "from_lo":
        return "%s %s than %s%% above its low of %s" % (thing(a[0]), "more" if up else "less", _n(v), _months(a[1]))
    u = "%" if isinstance(x, ast.Name) and x.id in RATE and v is not None else ""
    return "%s %s %s%s" % (thing(x), "above" if up else "below", thing(e.comparators[0]), u)


def say(r):
    """a rule -> "The 10-year minus 3-month curve below 0%: a recession within 12 months more likely". None when it has no words for it."""
    try:
        a = when(ast.parse(r["expr"], mode="eval").body)
        t, up, dn = THEN[r["target"]]
        return "%s: %s" % (a[0].upper() + a[1:], t.format(up if r["dir"] > 0 else dn))
    except Exception:  # noqa: BLE001
        return None
