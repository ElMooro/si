"""ms_core -- pure arithmetic for the market scatter (no network): field table, medians, rounding, ordering."""
from __future__ import annotations

import math

# id, label, unit, group, source ("wide" or "book"), key, scale, note
# unit: "%" percent, "pp" percentage points, "x" multiple, "n" plain number, "$B" billions
FIELDS = [
    ("ret_1w", "Return, 1 week", "%", "Price", "wide_ret", "x5", 1, None),
    ("ret_1m", "Return, 1 month", "%", "Price", "wide_ret", "x21", 1, None),
    ("ret_3m", "Return, 3 months", "%", "Price", "wide_ret", "x63", 1, None),
    ("ret_6m", "Return, 6 months", "%", "Price", "wide_ret", "x126", 1, None),
    ("ret_1y", "Return, 1 year", "%", "Price", "book", "ret_252d", 1, None),
    ("vs_spx_3m", "Return vs S&P 500, 3 months", "pp", "Price", "wide", "x63", 1, None),
    ("vs_spx_6m", "Return vs S&P 500, 6 months", "pp", "Price", "wide", "x126", 1, None),
    ("rs", "Strength rank vs S&P 500 (0 to 100)", "n", "Price", "wide", "rs", 1, None),
    ("from_high", "From 52-week high", "%", "Price", "book", "from_52w_high_pct", 1, None),
    ("atr", "Daily range (ATR, % of price)", "%", "Price", "wide", "atr", 1, None),
    ("beta", "Beta", "n", "Price", "book", "beta", 1, None),
    ("pe", "Price / earnings", "x", "Valuation", "book", "pe", 1, "positive"),
    ("ps", "Price / sales", "x", "Valuation", "book", "ps", 1, "positive"),
    ("pb", "Price / book", "x", "Valuation", "book", "pb", 1, "positive"),
    ("ev_ebitda", "EV / EBITDA", "x", "Valuation", "book", "ev_ebitda", 1, "positive"),
    ("peg", "PEG ratio", "x", "Valuation", "book", "peg", 1, "positive"),
    ("fcf_yield", "Free cash flow yield", "%", "Valuation", "book", "fcf_yield", 100, None),
    ("earn_yield", "Earnings yield", "%", "Valuation", "book", "earnings_yield", 100, None),
    ("div_yield", "Dividend yield", "%", "Valuation", "book", "dividend_yield", 100, None),
    ("roe", "Return on equity", "%", "Quality", "book", "roe", 100, None),
    ("roic", "Return on invested capital", "%", "Quality", "book", "roic", 100, None),
    ("gross_margin", "Gross margin", "%", "Quality", "book", "gross_margin", 100, None),
    ("op_margin", "Operating margin", "%", "Quality", "book", "operating_margin", 100, None),
    ("net_margin", "Net margin", "%", "Quality", "book", "net_margin", 100, None),
    ("piotroski", "Piotroski score (0 to 9)", "n", "Quality", "book", "piotroski", 1, None),
    ("altman_z", "Altman Z score", "n", "Quality", "book", "altman_z", 1, None),
    ("rev_growth", "Revenue growth, last fiscal year", "%", "Growth", "book", "revenue_growth", 100, None),
    ("eps_growth", "EPS growth, last fiscal year", "%", "Growth", "book", "eps_growth", 100, None),
    ("beat_rate", "Earnings beats, last 4 quarters", "%", "Growth", "book", "beat_rate_4q", 100, None),
    ("pt_upside", "Analyst target upside", "%", "Street", "book", "pt_upside_pct", 1, None),
    ("short_float", "Short interest, % of float", "%", "Street", "book", "short_pct_float", 1, None),
    ("mcap", "Market value", "$B", "Size", "wide", "mcap", 1e-9, None),
]

SPY_RET = {"x5": "w", "x21": "m", "x63": "q", "x126": "h"}

PRESETS = [
    {"id": "value_quality", "name": "Cheap and profitable", "x": "pe", "y": "roe", "xlog": True,
     "read": "Bottom right is expensive and less profitable; top left is cheap and profitable."},
    {"id": "growth_price", "name": "Growth against price", "x": "ps", "y": "rev_growth", "xlog": True,
     "read": "Names above the crowd at the same price-to-sales grow faster than the market pays for."},
    {"id": "trend", "name": "Trend and pullback", "x": "from_high", "y": "ret_6m",
     "read": "Top right is strong and still near its high; top left is strong but pulled back."},
    {"id": "street", "name": "Analysts against the tape", "x": "ret_3m", "y": "pt_upside",
     "read": "Top left: analysts see room although the stock fell; bottom right: rallied past the targets."},
    {"id": "squeeze", "name": "Short interest and the last month", "x": "short_float", "y": "ret_1m",
     "read": "Far right and high: heavily shorted names that are rising."},
    {"id": "risk", "name": "Risk against return", "x": "atr", "y": "ret_1y",
     "read": "Higher and further left is more return for each unit of daily swing."},
    {"id": "yield", "name": "Dividend against cash flow", "x": "div_yield", "y": "fcf_yield",
     "read": "Below the diagonal a dividend is larger than the cash flow that pays it."},
]


def num(v):
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def sig(v, n=4):
    """round to n significant figures (keeps the file small, never invents precision)."""
    if v is None:
        return None
    if v == 0:
        return 0
    d = n - 1 - int(math.floor(math.log10(abs(v))))
    out = round(v, max(-6, d))
    return int(out) if d <= 0 else out


def value(field, wide_row, book_row, spy):
    fid, _, _, _, src, key, scale, rule = field
    if src == "book":
        v = num((book_row or {}).get(key))
    else:
        v = num((wide_row or {}).get(key))
        if v is not None and src == "wide_ret":
            s = num((spy or {}).get(SPY_RET[key]))
            v = None if s is None else v + s
    if v is None:
        return None
    v *= scale
    if rule == "positive" and v <= 0:
        return None          # a negative multiple is not "cheap"; left off the axis
    if fid == "pe" and v > 1000 or fid in ("ps", "pb", "ev_ebitda") and v > 500 or fid == "peg" and v > 100:
        return None          # a multiple that large carries no information on a chart
    return sig(v)


def median(xs):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    n = len(xs)
    m = xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2
    return sig(m)


def order_rows(rows, leaders, mcap_idx, t_idx):
    """the industry leaders first, largest first (the Leaders desk's order); then every other stock by market value.
    The page puts the S&P 500 row above them all."""
    rank = {t: i for i, t in enumerate(leaders)}

    def key(r):
        lead = rank.get(r[t_idx])
        return (0 if lead is not None else 1, lead if lead is not None else 0, -(r[mcap_idx] or 0))
    return sorted(rows, key=key)
