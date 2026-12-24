"""px_build - the pure half of justhodl-proven-mix: JustHodl's tools that passed their own tests, held together.

Khalid, 2026-12-23 17:39 UTC: "Get creative and think of features and tools that would enhance my system even further". He
is a small retail investor after the biggest gains for the smallest risk. Each proven tool is one sleeve; this asks what the
sleeves make held side by side, against the plain 60/40 a fund would hold, with the weights set before the test (not fitted):

  index 60/40      60% every S&P 500 member in equal parts, 40% every bond market in equal parts (the picking models' own fields)
  proven 60/40     the same two slots filled by the proven tools: the value + momentum + quality picks and bond momentum
  proven three     50% those picks, 30% bond momentum, 20% the currency carry basket
  risk balanced    the three sleeves sized by the inverse of their own last 36 months' volatility (no borrowing)
  credit guard     the proven three, with the picks moved into bond momentum while Baa credit spreads sit above their own past
                   year at the month before (the quant tools' credit trend, which cuts risk on its own; not fitted here)

Months are rebalanced to the weights. Each sleeve's own trading cost (from its strict test) is taken off every month; the carry
basket has no strict test, so CARRY_COST a year is taken off it. Rules set 1997-2010, judged 2011 on, after costs."""
import math

VERSION = "1.1.0"
CARRY_COST = 0.004          # a year: the carry basket switches currencies a few times a year (no strict test of its own yet)
LOOKBACK = 36
MIXES = [
    {"id": "index", "name": "Index 60/40", "w": {"sp": 0.6, "bonds": 0.4}, "what": "every S&P 500 member and every bond market, 60/40"},
    {"id": "proven6040", "name": "Proven 60/40", "w": {"picks": 0.6, "bondmom": 0.4}, "what": "the value + momentum + quality picks and bond momentum, 60/40"},
    {"id": "three", "name": "Proven three", "w": {"picks": 0.5, "bondmom": 0.3, "carry": 0.2}, "what": "50% the picks, 30% bond momentum, 20% currency carry"},
    {"id": "balanced", "name": "Risk balanced", "w": None, "what": "the three proven sleeves sized by their own last three years' swings, no borrowing"},
    {"id": "credit", "name": "Proven three, credit guard", "w": {"picks": 0.5, "bondmom": 0.3, "carry": 0.2}, "credit": True,
     "what": "the proven three, with the picks moved into bond momentum while Baa credit spreads sit above their own past year (the quant tools' credit trend)"},
]
SLEEVES = {"picks": "Value + momentum + quality picks (S&P 500)", "bondmom": "Bond momentum (20 countries)", "carry": "Currency carry basket",
           "sp": "Every S&P 500 member, equal parts", "bonds": "Every bond market, equal parts"}
RULE = {"weights": "set before the test", "rebalance": "monthly", "fitted": False, "lookback_months": LOOKBACK, "carry_cost": CARRY_COST}


def curve_returns(curve, col):
    """[[day, picks value, field value], ...] -> {YYYY-MM: month's return} from column col"""
    out = {}
    for a, b in zip(curve, curve[1:]):
        if a[col] and b[col]:
            out[b[0][:7]] = b[col] / a[col] - 1
    return out


def sleeves(curves, carry_rows, costs):
    """-> {sleeve: {month: return after its own cost}}"""
    s = {"picks": curve_returns(curves["vmq"]["curve"], 1), "sp": curve_returns(curves["vmq"]["curve"], 2),
         "bondmom": curve_returns(curves["bond_mom"]["curve"], 1), "bonds": curve_returns(curves["bond_mom"]["curve"], 2),
         "carry": {m: r for m, r in carry_rows if isinstance(r, (int, float))}}
    for k, c in (("picks", costs.get("picks", 0.0)), ("bondmom", costs.get("bondmom", 0.0)), ("carry", CARRY_COST)):
        s[k] = {m: r - c / 12.0 for m, r in s[k].items()}
    return s


def _sd(xs):
    mu = sum(xs) / len(xs)
    return math.sqrt(sum((x - mu) ** 2 for x in xs) / (len(xs) - 1))


def credit_wide(days, vs_year):
    """the quant tools' daily Baa spread less its own past year -> {YYYY-MM: True when wider at month end}"""
    out = {}
    for d, v in zip(days, vs_year):
        if isinstance(v, (int, float)):
            out[d[:7]] = v > 0
    return out


def prev_month(m):
    y, n = int(m[:4]), int(m[5:7]) - 1
    return "%04d-%02d" % (y - 1, 12) if n == 0 else "%04d-%02d" % (y, n)


def weights_at(s, months, i, mix, wide=None):
    if mix["w"] and mix.get("credit"):
        w = (wide or {}).get(prev_month(months[i]))
        if w is None:
            return None
        if w:
            out = dict(mix["w"])
            out["bondmom"] = out.get("bondmom", 0) + out.pop("picks", 0)
            return out
        return mix["w"]
    if mix["w"]:
        return mix["w"]
    if i < LOOKBACK:
        return None
    inv = {}
    for k in ("picks", "bondmom", "carry"):
        sd = _sd([s[k][m] for m in months[i - LOOKBACK:i]])
        if sd <= 0:
            return None
        inv[k] = 1.0 / sd
    t = sum(inv.values())
    return {k: v / t for k, v in inv.items()}


def mix_rows(s, months, wide=None):
    """-> {mix id: [(month, weights, return)]} for months every sleeve has (the credit guard only where last month's spread is known)"""
    out = {}
    for mix in MIXES:
        rows = []
        for i, m in enumerate(months):
            w = weights_at(s, months, i, mix, wide)
            if w:
                rows.append((m, {k: round(v, 4) for k, v in w.items()}, sum(v * s[k][m] for k, v in w.items())))
        out[mix["id"]] = rows
    return out


def stats(rets):
    if len(rets) < 12:
        return None
    g = peak = 1.0
    worst = 0.0
    for r in rets:
        g *= 1 + r
        peak = max(peak, g)
        worst = min(worst, g / peak - 1)
    ann = g ** (12.0 / len(rets)) - 1
    vol = _sd(rets) * math.sqrt(12)
    return {"ann": round(ann, 4), "vol": round(vol, 4), "worst": round(worst, 4), "ratio": round(ann / vol, 3) if vol else None, "months": len(rets)}


def periods(rows, split="2011-01", start="1997-01"):
    early = [r for m, _, r in rows if start <= m < split]
    late = [r for m, _, r in rows if m >= split]
    return {"early": stats(early), "late": stats(late), "from": next((m for m, _, _ in rows if m >= start), None)}


def years(rows):
    """{year: return} for whole years only"""
    by = {}
    for m, _, r in rows:
        by.setdefault(m[:4], []).append(r)
    out = {}
    for y, rs in by.items():
        if len(rs) == 12:
            g = 1.0
            for r in rs:
                g *= 1 + r
            out[y] = round(g - 1, 4)
    return out


def strict_rows(rows, base):
    """(month, sleeves held, return, the index 60/40's return) for aws/shared/strict_test (sleeve costs already taken off)"""
    b = {m: r for m, _, r in base}
    return [(m, sorted(w), r, b[m]) for m, w, r in rows if m in b]


def curve(rows):
    g, out = 1.0, []
    for m, _, r in rows:
        g *= 1 + r
        out.append([m, round(g, 4)])
    return out
