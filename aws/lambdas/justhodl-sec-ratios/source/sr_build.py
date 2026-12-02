"""sr_build - the pure half of justhodl-sec-ratios: a company's own facts as filed with the SEC -> its last twelve
months and newest balance sheet -> the ratios, under the field names FMP gives them.

No network, no AWS, no clock of its own.  `facts` is the SEC's company-facts document of one filer, exactly as the
warehouse keeps it (data/xbrl-raw/): {"facts": {"us-gaap": {tag: {"units": {unit: [{start, end, val, filed, form}]}}}}}.
Only what a company reports in US dollars under US accounting tags is read (Khalid, 2026-12-02: "yes for US
companies").  What was measured is in ops 7164 and 7165 (2026-12-02).
"""
from datetime import date

VERSION = "1.0.0"
LOOK_BACK = 800                 # days: a period that ended longer before the newest one is not read
OLD_AFTER = 200                 # days since the last period ended: the figures are marked old (a late or yearly filer)

# A figure's tags, most usual first.  The tag whose newest period is the latest is the one the company uses now.
FLOWS = {
    "revenue": ("RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet", "RevenueFromContractWithCustomerIncludingAssessedTax", "SalesRevenueGoodsNet"),
    "cost_of_revenue": ("CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfGoodsSold"),
    "gross_profit": ("GrossProfit",),
    "operating_income": ("OperatingIncomeLoss",),
    "pretax_income": ("IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
                      "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments"),
    "income_tax": ("IncomeTaxExpenseBenefit",),
    "net_income": ("NetIncomeLoss", "ProfitLoss", "NetIncomeLossAvailableToCommonStockholdersBasic"),
    "interest_expense": ("InterestExpense", "InterestExpenseNonoperating", "InterestExpenseDebt", "InterestAndDebtExpense"),
    "depreciation": ("DepreciationDepletionAndAmortization", "DepreciationAndAmortization", "DepreciationAmortizationAndAccretionNet", "Depreciation"),
    "operating_cash_flow": ("NetCashProvidedByUsedInOperatingActivities", "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations"),
    "capex": ("PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets"),
    "dividends_paid": ("PaymentsOfDividendsCommonStock", "PaymentsOfDividends"),
}
PER_SHARE = {"eps_diluted": ("EarningsPerShareDiluted", "EarningsPerShareBasicAndDiluted", "EarningsPerShareBasic")}
STOCKS = {
    "assets": ("Assets",),
    "current_assets": ("AssetsCurrent",),
    "liabilities": ("Liabilities",),
    "current_liabilities": ("LiabilitiesCurrent",),
    "equity": ("StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"),
    "cash": ("CashAndCashEquivalentsAtCarryingValue", "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents", "Cash"),
    "short_term_investments": ("ShortTermInvestments", "MarketableSecuritiesCurrent", "AvailableForSaleSecuritiesDebtSecuritiesCurrent"),
    "inventory": ("InventoryNet",),
    "receivables": ("AccountsReceivableNetCurrent",),
    "debt_long": ("LongTermDebtNoncurrent", "LongTermDebtAndCapitalLeaseObligations", "LongTermDebt"),
    "debt_current": ("LongTermDebtCurrent", "LongTermDebtAndCapitalLeaseObligationsCurrent", "DebtCurrent"),
    "short_borrowings": ("ShortTermBorrowings", "CommercialPaper"),
    "lease_long": ("OperatingLeaseLiabilityNoncurrent",),
    "lease_current": ("OperatingLeaseLiabilityCurrent",),
}
WHOLE_DEBT = ("LongTermDebt",)                  # a tag that already holds the part due within a year
ADDED = ("short_term_investments", "inventory", "receivables", "debt_long", "debt_current", "short_borrowings", "lease_long", "lease_current")   # absent on the newest balance sheet = none


def _number(v):
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    f = float(v)
    return f if f == f and f not in (float("inf"), float("-inf")) else None


def days(a, b):
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def _rows(facts, tag, unit, family="us-gaap"):
    node = (((facts or {}).get("facts") or {}).get(family) or {}).get(tag) or {}
    rows = (node.get("units") or {}).get(unit)
    return rows if isinstance(rows, list) else []


def durations(facts, tags, unit="USD"):
    """({(start, end): (value, filed, form)}, tag) of the tag that reports the newest period.  A period two filings
    give (a later one restating it) keeps the later filing's word."""
    best, best_end, best_tag = {}, "", None
    for tag in tags:
        got = {}
        for o in _rows(facts, tag, unit):
            s, e, v = o.get("start"), o.get("end"), _number(o.get("val"))
            if not s or not e or v is None:
                continue
            filed = str(o.get("filed") or "")
            if (s, e) not in got or filed > got[(s, e)][1]:
                got[(s, e)] = (v, filed, str(o.get("form") or ""))
        if got:
            newest = max(e for _, e in got)
            if newest > best_end:
                best, best_end, best_tag = got, newest, tag
    if best:
        floor = (date.fromisoformat(best_end).toordinal() - LOOK_BACK)
        best = {k: v for k, v in best.items() if date.fromisoformat(k[1]).toordinal() >= floor}
    return best, best_tag


def instants(facts, tags, unit="USD", family="us-gaap"):
    """({end: (value, filed)}, tag) of the tag with the newest balance-sheet day."""
    best, best_end, best_tag = {}, "", None
    for tag in tags:
        got = {}
        for o in _rows(facts, tag, unit, family):
            e, v = o.get("end"), _number(o.get("val"))
            if o.get("start") or not e or v is None:
                continue
            filed = str(o.get("filed") or "")
            if e not in got or filed > got[e][1]:
                got[e] = (v, filed)
        if got and max(got) > best_end:
            best, best_end, best_tag = got, max(got), tag
    return best, best_tag


def ttm(per):
    """The last twelve months of a figure reported by period: (value, the day they end, the newest filing used, its
    form) or (None, None, None, None).

    The newest full year, plus the year so far, less the same stretch a year before - or, where a company reports only
    single quarters, the newest full year plus each later quarter less the same quarter a year before."""
    years = [k for k in per if 350 <= days(*k) <= 380]
    if not years:
        return None, None, None, None
    fy = max(years, key=lambda k: k[1])
    later = [k for k in per if k[1] > fy[1] and abs(days(fy[1], k[0]) - 1) <= 7 and days(*k) <= 290]
    if not later:
        return per[fy][0], fy[1], per[fy][1], per[fy][2]
    cur = max(later, key=lambda k: (k[1], days(*k)))
    same = [k for k in per if abs(days(k[0], cur[0]) - 365) <= 10 and abs(days(k[1], cur[1]) - 365) <= 10]
    if same:
        return per[fy][0] + per[cur][0] - per[same[0]][0], cur[1], max(per[cur][1], per[fy][1]), per[cur][2]
    total, last, filed, form = per[fy][0], None, per[fy][1], None
    for q in sorted((k for k in per if 80 <= days(*k) <= 100 and k[1] > fy[1]), key=lambda k: k[1]):
        before = [k for k in per if 80 <= days(*k) <= 100 and abs(days(k[1], q[1]) - 365) <= 10]
        if not before:
            return None, None, None, None
        total, last, filed, form = total + per[q][0] - per[before[0]][0], q[1], max(filed, per[q][1]), per[q][2]
    if last:
        return total, last, filed, form
    return None, None, None, None


def fundamentals(facts):
    """One filer's last twelve months and newest balance sheet, or None when it reports nothing usable in US dollars.

    {"through": the day the twelve months end, "filed": the newest filing used, "form", "flows": {name: value},
     "balance_day", "stocks": {name: value}, "year_before": {"equity", "assets"}, "tags": {name: tag}, "cover_shares"}"""
    flows, tags, ends, filed_by, forms = {}, {}, {}, {}, {}
    for name, group in list(FLOWS.items()) + list(PER_SHARE.items()):
        per, tag = durations(facts, group, "USD/shares" if name in PER_SHARE else "USD")
        value, end, filed, form = ttm(per) if per else (None, None, None, None)
        if value is not None:
            flows[name], ends[name], filed_by[name], tags[name], forms[name] = value, end, filed, tag, form
    lead = next((n for n in ("net_income", "revenue", "operating_income") if n in ends), None)
    if lead is None:
        return None
    through = max(ends[n] for n in ("net_income", "revenue") if n in ends) if any(n in ends for n in ("net_income", "revenue")) else ends[lead]
    flows = {n: v for n, v in flows.items() if abs(days(ends[n], through)) <= 10}        # a figure of another period is not mixed in
    if not flows:
        return None
    out = {"through": through, "filed": max(filed_by[n] for n in flows), "form": next((forms[n] for n in ("net_income", "revenue", "operating_income") if n in flows), None),
           "flows": flows, "tags": {n: tags[n] for n in flows}}
    assets, _ = instants(facts, STOCKS["assets"])
    balance_day = max(assets) if assets else None
    stocks, before = {}, {}
    if balance_day:
        for name, group in STOCKS.items():
            got, tag = instants(facts, group)
            near = [e for e in got if abs(days(e, balance_day)) <= 3]
            if near:
                stocks[name] = got[max(near)][0]
                out["tags"][name] = tag
            elif name in ADDED:
                stocks[name] = 0.0
            if name in ("equity", "assets"):
                old = [e for e in got if abs(days(e, balance_day) - 365) <= 10]
                if old:
                    before[name] = got[max(old)][0]
    out.update({"balance_day": balance_day, "stocks": stocks, "year_before": before})
    cover, _ = instants(facts, ("EntityCommonStockSharesOutstanding",), "shares", "dei")
    if not cover:
        cover, _ = instants(facts, ("CommonStockSharesOutstanding",), "shares")
    if cover:
        out["cover_shares"] = [cover[max(cover)][0], max(cover)]
    return out


def total_debt(f, leases=False):
    """What the company owes lenders on its newest balance sheet, or None when it tags no debt at all."""
    s, tags = f.get("stocks") or {}, f.get("tags") or {}
    if not any(n in tags for n in ("debt_long", "debt_current", "short_borrowings")):
        return None
    debt = s.get("debt_long", 0.0) + s.get("short_borrowings", 0.0)
    if tags.get("debt_long") not in WHOLE_DEBT:
        debt += s.get("debt_current", 0.0)
    if leases:
        debt += s.get("lease_long", 0.0) + s.get("lease_current", 0.0)
    return debt


def _div(a, b):
    return a / b if a is not None and b not in (None, 0) else None


def ratios(f, price, shares):
    """The ratios of one ticker under FMP's own field names.  price: the newest close; shares: shares outstanding (may
    be None: then only what needs no market value is given).  A ratio whose inputs are missing is left out."""
    fl, st = f.get("flows") or {}, f.get("stocks") or {}
    g, s = fl.get, st.get
    cap = price * shares if price and shares else None
    revenue, income, equity, assets = g("revenue"), g("net_income"), s("equity"), s("assets")
    gross = g("gross_profit") if g("gross_profit") is not None else (revenue - g("cost_of_revenue") if revenue is not None and g("cost_of_revenue") is not None else None)
    fcf = g("operating_cash_flow") - g("capex", 0.0) if g("operating_cash_flow") is not None else None
    ebitda = g("operating_income") + g("depreciation") if g("operating_income") is not None and g("depreciation") is not None else None
    debt = total_debt(f)
    cash = s("cash")
    ev = cap + (debt or 0.0) - (cash or 0.0) if cap is not None and (debt is not None or cash is not None) else None
    out = {
        "marketCap": cap,
        "priceToEarningsRatioTTM": _div(price, g("eps_diluted")) if g("eps_diluted") is not None else _div(cap, income),
        "priceToSalesRatioTTM": _div(cap, revenue),
        "priceToBookRatioTTM": _div(cap, equity),
        "priceToFreeCashFlowRatioTTM": _div(cap, fcf),
        "grossProfitMarginTTM": _div(gross, revenue),
        "operatingProfitMarginTTM": _div(g("operating_income"), revenue),
        "netProfitMarginTTM": _div(income, revenue),
        "returnOnEquityTTM": _div(income, equity),
        "returnOnAssetsTTM": _div(income, assets),
        "currentRatioTTM": _div(s("current_assets"), s("current_liabilities")),
        "quickRatioTTM": _div((s("cash") or 0.0) + s("short_term_investments", 0.0) + s("receivables", 0.0), s("current_liabilities")) if s("cash") is not None else None,
        "debtToEquityRatioTTM": _div(debt, equity),
        "interestCoverageRatioTTM": _div(g("operating_income"), g("interest_expense")),
        "effectiveTaxRateTTM": _div(g("income_tax"), g("pretax_income")),
        "enterpriseValueTTM": ev,
        "evToSalesTTM": _div(ev, revenue),
        "evToEBITDATTM": _div(ev, ebitda),
        "netDebtToEBITDATTM": _div(debt - (cash or 0.0), ebitda) if debt is not None else None,
        "freeCashFlowYieldTTM": _div(fcf, cap),
        "earningsYieldTTM": _div(income, cap),
        "dividendYieldTTM": _div(g("dividends_paid"), cap),
        "dividendPayoutRatioTTM": _div(g("dividends_paid"), income),
        "revenuePerShareTTM": _div(revenue, shares),
        "netIncomePerShareTTM": _div(income, shares),
        "freeCashFlowPerShareTTM": _div(fcf, shares),
        "bookValuePerShareTTM": _div(equity, shares),
    }
    return {k: _tidy(v) for k, v in out.items() if v is not None}


def _tidy(v):
    return float("%.6g" % v)


def old(f, today):
    """Are a filer's figures old: has the last period ended more than OLD_AFTER days ago?"""
    return days(f["through"], today) > OLD_AFTER


def beside(ours, theirs):
    """One ticker's ratios beside FMP's: {field: [ours, FMP's]} for every field both give."""
    return {k: [ours[k], _tidy(float(theirs[k]))] for k in ours if _number(theirs.get(k)) is not None and theirs[k] != 0}


def score(pairs):
    """{field: {"n", "within_2", "within_5", "within_10", "median"}} from [{field: [ours, FMP's]}, ...] (percent apart)."""
    by = {}
    for one in pairs:
        for k, (a, b) in one.items():
            by.setdefault(k, []).append(abs(a / b - 1) * 100 if b else 0.0)
    out = {}
    for k, d in sorted(by.items()):
        d.sort()
        out[k] = {"n": len(d), "within_2": sum(1 for x in d if x <= 2), "within_5": sum(1 for x in d if x <= 5), "within_10": sum(1 for x in d if x <= 10), "median": round(d[len(d) // 2], 2)}
    return out
