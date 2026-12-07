"""China's money and credit as the People's Bank publishes them: the panel of every month, and the reading made from it.

Arithmetic only (no network, no storage). Units as published are kept in the panel (money and flows in 100 million
yuan, stocks in trillion yuan); the reading says trillion yuan throughout. Growth is percent on the year.

Rules the reading follows:
  * Money growth is worked from the published balances. Where the bank changed a definition and published its own
    comparable figures (narrow money from January 2025), those are used for the base month; where it published the
    restated growth itself, that growth is used as it stands.
  * Aggregate financing's growth is the bank's own (its stock table states it on a comparable basis).
  * The credit impulse here is stated without a GDP figure: new financing over the last twelve months as a percent of
    the stock a year earlier, less the same measure a year before - in percentage points. Its plain cousin is the
    change in the bank's own stock growth over twelve months.
  * A month the bank has not published is absent: no figure is carried forward or filled in.
  * Words (quickening, steady, slowing) describe the last three months against the three before; they are a
    description, not a call.
"""
from datetime import date

VERSION = "1.0.0"
SCHEMA = "china-money.v1"
FIRST_YEAR = 2016
HISTORY_MONTHS = 132
STEADY_PP = 0.2                 # a three-month change smaller than this, in points of growth, is "steady"
STALE_MONTHS = 3                # the bank publishes a month about the 10th-15th of the next: more than this behind is stale
TRN = 10000.0                   # 100 million yuan in a trillion
MONEY = ("m2", "m1", "m0")
PUBLISHER = "The People's Bank of China, Survey and Statistics Department"


def new_panel():
    return {"schema": "china-money-panel.v1", "units": {"money": "100 million yuan", "flow": "100 million yuan", "stock": "trillion yuan", "growth": "percent on the year"},
            "money": {k: {} for k in MONEY}, "money_comparable": {}, "money_comparable_growth": {}, "flow": {}, "stock": {}, "stock_growth": {}}


def month_add(month, n):
    y, m = int(month[:4]), int(month[5:7])
    k = y * 12 + (m - 1) + n
    return "%04d-%02d" % (k // 12, k % 12 + 1)


def months_between(a, b):
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


def merge_year(panel, year, key, parsed):
    """Put one year's parsed table into the panel: that year's months of that table are replaced, every other month kept.
    Returns how many figures changed."""
    y = "%04d-" % year
    changed = 0

    def put(series, new):
        nonlocal changed
        old = {m: v for m, v in series.items() if m.startswith(y)}
        if old != new:
            changed += len(set(old.items()) ^ set(new.items()))
            for m in old:
                del series[m]
            series.update(new)

    if key == "money":
        for k in MONEY:
            put(panel["money"].setdefault(k, {}), {m: v for m, v in parsed["series"].get(k, {}).items() if m.startswith(y)})
        for name, target in (("comparable", "money_comparable"), ("comparable_growth", "money_comparable_growth")):
            for k, series in (parsed.get(name) or {}).items():       # restated months of an EARLIER year: kept beside, never over the published ones
                box = panel[target].setdefault(k, {})
                for m, v in series.items():
                    if box.get(m) != v:
                        box[m] = v
                        changed += 1
    elif key == "afre_flow":
        columns = set(parsed["columns"])
        for k in columns | set(panel["flow"]):
            put(panel["flow"].setdefault(k, {}), {m: row[k] for m, row in parsed["rows"].items() if m.startswith(y) and k in row})
    elif key == "afre_stock":
        for k in set(parsed["rows"]) | set(panel["stock"]):
            series = parsed["rows"].get(k, {})
            put(panel["stock"].setdefault(k, {}), {m: v["stock"] for m, v in series.items() if m.startswith(y)})
            put(panel["stock_growth"].setdefault(k, {}), {m: v["growth"] for m, v in series.items() if m.startswith(y) and v.get("growth") is not None})
    else:
        raise KeyError(key)
    return changed


def r2(v, n=2):
    return None if v is None else round(v, n)


def money_yoy(panel, key, month):
    """Growth of a money aggregate on the year, percent; None when either month is missing."""
    restated = (panel.get("money_comparable_growth") or {}).get(key, {}).get(month)
    if restated is not None:
        return restated
    now = panel["money"].get(key, {}).get(month)
    back = month_add(month, -12)
    base = (panel.get("money_comparable") or {}).get(key, {}).get(back)
    if base is None:
        base = panel["money"].get(key, {}).get(back)
    if now is None or not base:
        return None
    return (now / base - 1.0) * 100.0


def flow_sum(panel, key, month, n=12):
    """The last n months' flow ending at `month`, 100 million yuan; None unless every month is there."""
    series = panel["flow"].get(key, {})
    values = [series.get(month_add(month, -i)) for i in range(n)]
    if any(v is None for v in values):
        return None
    return sum(values)


def impulse(panel, month):
    """Twelve months' new financing as a percent of the stock a year earlier, less the same a year before; points."""
    def share(m):
        f, s = flow_sum(panel, "total", m), panel["stock"].get("total", {}).get(month_add(m, -12))
        return None if f is None or not s else f / TRN / s * 100.0
    a, b = share(month), share(month_add(month, -12))
    return None if a is None or b is None else a - b


def private_growth(panel, month):
    """Financing other than government bonds, growth on the year from the published balances; percent."""
    def level(m):
        t, g = panel["stock"].get("total", {}).get(m), panel["stock"].get("government_bonds", {}).get(m)
        return None if t is None or g is None else t - g
    a, b = level(month), level(month_add(month, -12))
    return None if a is None or not b else (a / b - 1.0) * 100.0


def word(series, month):
    """quickening / steady / slowing: the last three months' average against the three before."""
    last = [series.get(month_add(month, -i)) for i in range(3)]
    prev = [series.get(month_add(month, -i)) for i in range(3, 6)]
    if any(v is None for v in last + prev):
        return None
    change = sum(last) / 3.0 - sum(prev) / 3.0
    return "quickening" if change > STEADY_PP else "slowing" if change < -STEADY_PP else "steady"


def latest_month(panel):
    """The newest month with broad money AND the financing stock: the reading's month."""
    both = set(panel["money"].get("m2", {})) & set(panel["stock"].get("total", {}))
    return max(both) if both else None


def build(panel, today, stamp, first_seen=None, tables=None, problems=None, names=None):
    """The published reading. `today` is a date; `first_seen` {month: day the bank first held it}."""
    month = latest_month(panel)
    doc = {"schema": SCHEMA, "engine": "justhodl-china-money", "version": VERSION, "generated_at": stamp, "ok": month is not None,
           "source": {"publisher": PUBLISHER, "page": "https://www.pbc.gov.cn/diaochatongjisi/116219/116319/index.html",
                      "tables": ["Money Supply", "Aggregate Financing to the Real Economy (Flow)", "Aggregate Financing to the Real Economy (Stock)"],
                      "how": "the bank's own monthly tables, read once a day; figures as published, growth as stated in the notes below"},
           "problems": list(problems or [])[:12]}
    if month is None:
        doc["why"] = "no month holds both broad money and the financing stock"
        return doc
    behind = months_between(month, "%04d-%02d" % (today.year, today.month))
    yoy = {k: {m: money_yoy(panel, k, m) for m in panel["money"].get(k, {})} for k in MONEY}
    yoy = {k: {m: v for m, v in s.items() if v is not None} for k, s in yoy.items()}
    growth = panel["stock_growth"].get("total", {})
    months = sorted(m for m in panel["money"].get("m2", {}) if m <= month)[-HISTORY_MONTHS:]
    imp = {m: impulse(panel, m) for m in months}
    f12 = {m: flow_sum(panel, "total", m) for m in months}
    gap = {m: yoy["m1"][m] - yoy["m2"][m] for m in months if m in yoy["m1"] and m in yoy["m2"]}
    priv = {m: private_growth(panel, m) for m in months}

    def at(series, m=month):
        return series.get(m)

    def money_block(k):
        level = panel["money"][k].get(month)
        return {"level_trn": r2(None if level is None else level / TRN), "yoy_pct": r2(at(yoy[k])), "yoy_pct_3m_ago": r2(at(yoy[k], month_add(month, -3))),
                "yoy_pct_12m_ago": r2(at(yoy[k], month_add(month, -12))), "trend": word(yoy[k], month)}

    year_start = month[:4] + "-01"
    ytd = [panel["flow"].get("total", {}).get(month_add(year_start, i)) for i in range(int(month[5:7]))]
    ytd_prev = [panel["flow"].get("total", {}).get(month_add(year_start, i - 12)) for i in range(int(month[5:7]))]
    flow_now = panel["flow"].get("total", {}).get(month)
    gov12, tot12 = flow_sum(panel, "government_bonds", month), f12.get(month)
    prev12 = flow_sum(panel, "total", month_add(month, -12))
    doc.update({
        "month": month, "months_behind": behind, "stale": behind > STALE_MONTHS,
        "seen_on_or_before": (first_seen or {}).get(month),
        "money": {k: money_block(k) for k in MONEY},
        "m1_less_m2_pp": r2(gap.get(month)),
        "financing": {
            "stock_trn": r2(panel["stock"]["total"].get(month)), "stock_yoy_pct": r2(growth.get(month), 1),
            "stock_yoy_pct_3m_ago": r2(growth.get(month_add(month, -3)), 1), "stock_yoy_pct_12m_ago": r2(growth.get(month_add(month, -12)), 1),
            "trend": word(growth, month),
            "flow_month_trn": r2(None if flow_now is None else flow_now / TRN), "flow_12m_trn": r2(None if tot12 is None else tot12 / TRN),
            "flow_12m_yoy_pct": r2(None if tot12 is None or not prev12 else (tot12 / prev12 - 1.0) * 100.0, 1),
            "flow_year_to_date_trn": r2(None if any(v is None for v in ytd) else sum(ytd) / TRN),
            "flow_year_to_date_change_trn": r2(None if any(v is None for v in ytd + ytd_prev) else (sum(ytd) - sum(ytd_prev)) / TRN),
            "government_bonds_share_of_12m_flow_pct": r2(None if gov12 is None or not tot12 else gov12 / tot12 * 100.0, 1),
            "other_than_government_bonds_yoy_pct": r2(priv.get(month), 1)},
        "credit_impulse": {
            "pp": r2(imp.get(month)), "pp_3m_ago": r2(imp.get(month_add(month, -3))), "pp_12m_ago": r2(imp.get(month_add(month, -12))),
            "stock_growth_change_12m_pp": r2(None if growth.get(month) is None or growth.get(month_add(month, -12)) is None else growth[month] - growth[month_add(month, -12)], 1),
            "definition": "new financing over twelve months as a percent of the stock a year earlier, less the same a year before; no GDP figure is used"},
        "components": components(panel, month, names or {}),
        "history": {"months": months,
                    "m2_yoy": [r2(yoy["m2"].get(m)) for m in months], "m1_yoy": [r2(yoy["m1"].get(m)) for m in months], "m0_yoy": [r2(yoy["m0"].get(m)) for m in months],
                    "m1_less_m2": [r2(gap.get(m)) for m in months], "financing_stock_yoy": [r2(growth.get(m), 1) for m in months],
                    "financing_other_than_government_bonds_yoy": [r2(priv.get(m), 1) for m in months],
                    "financing_flow_trn": [r2(None if panel["flow"].get("total", {}).get(m) is None else panel["flow"]["total"][m] / TRN, 3) for m in months],
                    "financing_flow_12m_trn": [r2(None if f12.get(m) is None else f12[m] / TRN) for m in months],
                    "credit_impulse_pp": [r2(imp.get(m)) for m in months],
                    "m2_trn": [r2(panel["money"]["m2"].get(m) / TRN) for m in months]},
        "tables": tables or {},
        "held": {"first_month": min(panel["money"]["m2"]), "months_of_money": len(panel["money"]["m2"]), "months_of_financing_stock": len(panel["stock"]["total"]),
                 "months_of_financing_flow": len(panel["flow"].get("total", {}))},
        "notes": [
            "Figures are the People's Bank of China's own, from its monthly tables; nothing is estimated and a month it has not published is absent.",
            "Narrow money (M1) follows the bank's revised definition from January 2025: growth in 2025 is worked against the comparable 2024 balances the bank published, growth in 2024 is the bank's own restated figure, and earlier years are on the old definition.",
            "Aggregate financing's growth is the bank's own figure, stated on a comparable basis. Its coverage widened over the years (government bonds in full from December 2019).",
            "The credit impulse uses no GDP figure: see its definition. It is a description of the credit cycle's turn, not a forecast.",
            "quickening, steady and slowing compare the last three months' average growth with the three months before (a change under %.1f point is steady)." % STEADY_PP,
            "The bank publishes a month about the 10th to the 15th of the next one. A reading more than %d months behind is marked stale." % STALE_MONTHS],
    })
    doc["headline"] = headline(doc)
    return doc


def components(panel, month, names):
    out = []
    keys = [k for k in panel["stock"] if k != "total" and panel["stock"][k].get(month) is not None]
    total = panel["stock"]["total"].get(month)
    for k in sorted(keys, key=lambda k: -panel["stock"][k][month]):
        f, f12, p12 = panel["flow"].get(k, {}).get(month), flow_sum(panel, k, month), flow_sum(panel, k, month_add(month, -12))
        out.append({"key": k, "name": names.get(k, k), "stock_trn": r2(panel["stock"][k][month]), "share_of_stock_pct": r2(panel["stock"][k][month] / total * 100.0 if total else None, 1),
                    "stock_yoy_pct": r2(panel["stock_growth"].get(k, {}).get(month), 1), "flow_month_trn": r2(None if f is None else f / TRN, 3),
                    "flow_12m_trn": r2(None if f12 is None else f12 / TRN), "flow_12m_change_trn": r2(None if f12 is None or p12 is None else (f12 - p12) / TRN)})
    return out


def headline(doc):
    m2, fin, imp = doc["money"]["m2"], doc["financing"], doc["credit_impulse"]
    parts = ["China, %s: broad money %s on the year" % (doc["month"], pct(m2["yoy_pct"]))]
    if doc["money"]["m1"]["yoy_pct"] is not None:
        parts.append("narrow money %s" % pct(doc["money"]["m1"]["yoy_pct"]))
    parts.append("financing outstanding %s (%s)" % (pct(fin["stock_yoy_pct"], 1), fin["trend"] or "trend not yet known"))
    if imp["pp"] is not None:
        parts.append("credit impulse %s points" % signed(imp["pp"]))
    text = ", ".join(parts) + "."
    if doc.get("stale"):
        text += " STALE: the newest month is %d months old." % doc["months_behind"]
    return text


def pct(v, n=2):
    return "not published" if v is None else ("%+." + str(n) + "f%%") % v


def signed(v):
    return "%+.2f" % v


def to_date(text):
    return date.fromisoformat(str(text)[:10])
