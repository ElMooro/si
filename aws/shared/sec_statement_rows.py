"""sec_statement_rows - a company's income statement, balance sheet and cash flow statement in the paid source's own
shape, worked out from its document in the system's own bank of SEC filings (justhodl-fundamentals-history).

Khalid, 2026-12-07: "Everything should read the new bank. We are moving away from all paid sources so we should rely
on our bank and data.html to feed all engines."

THE BANK imports this module, and only the bank: it works the three statements out once for every company and keeps
them inside the company's document (`statements`).  Engines never import it - they read what the bank kept, through
aws/shared/sec_statements.  So a better mapping is one engine redeployed and one rebuild, never the fleet.

    block(doc)                 -> the `statements` block of a company's document (columns once, rows as lists)
    rows_from(doc, path, ...)  -> [row, ...] newest first as the paid source serves them, or None

What a row is made of:
  * a figure the company filed, under the bank's line for it (as it stands now; share counts and per-share figures on
    today's shares, so twenty years sit on one footing)
  * a figure worked out from filed ones the way the paid source works it out: cash and short-term investments, EBITDA,
    free cash flow, net debt, the "other" lines as what is left of a total after its named parts
  * 0 where the company files no such line - the paid source's own way of writing "nothing"
  * spending as the paid source signs it: capital spending, shares bought back, dividends paid and investments bought
    are negative; an increase in receivables or inventory is negative, an increase in payables positive
A row is not the paid source's row: where that source splits a line by its own method and the company does not, the
split is 0 here.  No registration number is carried (the bank keeps none).

A statement is made only when the company's document holds its leading lines for the newest period and for enough
periods (the newest four, or all it has); otherwise None - the bank writes no rows, and a reader goes on to the paid
bank as before.  Pure: no network, no clock.
"""
VERSION = "1.0.0"
SCHEMA = "sec-statements.v1"
BANK_SCHEMA = "fundamentals-history.v1"
MIN_ROWS = 4
PATHS = ("income-statement", "balance-sheet-statement", "cash-flow-statement")
LEAD = {"income-statement": ("revenue", "net_income"), "balance-sheet-statement": ("assets",), "cash-flow-statement": ("operating_cash_flow",)}
COLUMNS = {
    "income-statement": (
        "date", "symbol", "reportedCurrency", "filingDate", "acceptedDate", "fiscalYear", "period", "revenue", "costOfRevenue", "grossProfit",
        "researchAndDevelopmentExpenses", "generalAndAdministrativeExpenses", "sellingAndMarketingExpenses", "sellingGeneralAndAdministrativeExpenses", "otherExpenses",
        "operatingExpenses", "costAndExpenses", "netInterestIncome", "interestIncome", "interestExpense", "depreciationAndAmortization", "ebitda", "ebit",
        "nonOperatingIncomeExcludingInterest", "operatingIncome", "totalOtherIncomeExpensesNet", "incomeBeforeTax", "incomeTaxExpense", "netIncomeFromContinuingOperations",
        "netIncomeFromDiscontinuedOperations", "otherAdjustmentsToNetIncome", "netIncome", "netIncomeDeductions", "bottomLineNetIncome", "eps", "epsDiluted",
        "weightedAverageShsOut", "weightedAverageShsOutDil"),
    "balance-sheet-statement": (
        "date", "symbol", "reportedCurrency", "filingDate", "acceptedDate", "fiscalYear", "period", "cashAndCashEquivalents", "shortTermInvestments",
        "cashAndShortTermInvestments", "netReceivables", "accountsReceivables", "otherReceivables", "inventory", "prepaids", "otherCurrentAssets", "totalCurrentAssets",
        "propertyPlantEquipmentNet", "goodwill", "intangibleAssets", "goodwillAndIntangibleAssets", "longTermInvestments", "taxAssets", "otherNonCurrentAssets",
        "totalNonCurrentAssets", "otherAssets", "totalAssets", "totalPayables", "accountPayables", "otherPayables", "accruedExpenses", "shortTermDebt",
        "capitalLeaseObligationsCurrent", "taxPayables", "deferredRevenue", "otherCurrentLiabilities", "totalCurrentLiabilities", "longTermDebt",
        "capitalLeaseObligationsNonCurrent", "deferredRevenueNonCurrent", "deferredTaxLiabilitiesNonCurrent", "otherNonCurrentLiabilities", "totalNonCurrentLiabilities",
        "otherLiabilities", "capitalLeaseObligations", "totalLiabilities", "treasuryStock", "preferredStock", "commonStock", "retainedEarnings", "additionalPaidInCapital",
        "accumulatedOtherComprehensiveIncomeLoss", "otherTotalStockholdersEquity", "totalStockholdersEquity", "totalEquity", "minorityInterest",
        "totalLiabilitiesAndTotalEquity", "totalInvestments", "totalDebt", "netDebt"),
    "cash-flow-statement": (
        "date", "symbol", "reportedCurrency", "filingDate", "acceptedDate", "fiscalYear", "period", "netIncome", "depreciationAndAmortization", "deferredIncomeTax",
        "stockBasedCompensation", "changeInWorkingCapital", "accountsReceivables", "inventory", "accountsPayables", "otherWorkingCapital", "otherNonCashItems",
        "netCashProvidedByOperatingActivities", "investmentsInPropertyPlantAndEquipment", "acquisitionsNet", "purchasesOfInvestments", "salesMaturitiesOfInvestments",
        "otherInvestingActivities", "netCashProvidedByInvestingActivities", "netDebtIssuance", "longTermNetDebtIssuance", "shortTermNetDebtIssuance", "netStockIssuance",
        "netCommonStockIssuance", "commonStockIssuance", "commonStockRepurchased", "netPreferredStockIssuance", "netDividendsPaid", "commonDividendsPaid",
        "preferredDividendsPaid", "otherFinancingActivities", "netCashProvidedByFinancingActivities", "effectOfForexChangesOnCash", "netChangeInCash", "cashAtEndOfPeriod",
        "cashAtBeginningOfPeriod", "operatingCashFlow", "capitalExpenditure", "freeCashFlow", "incomeTaxesPaid", "interestPaid"),
}
LABELS = ("date", "symbol", "reportedCurrency", "filingDate", "acceptedDate", "fiscalYear", "period")
PER_SHARE = ("eps", "epsDiluted")


def spell(symbol):
    """The bank writes a share class with a dash (BRK-B); the paid source's callers write either."""
    return str(symbol or "").strip().upper().replace(".", "-").replace("/", "-")


def _newest(cell):
    return None if not cell else (cell[2] if len(cell) == 4 else cell[0])


def _column(doc, key, axis):
    """A line across the years ("y") or quarters ("q") as it stands now, on today's shares where shares come into it."""
    row = (doc.get("items") or {}).get(key)
    if not row:
        return None
    if axis + "a" in row:
        return row[axis + "a"]
    return [_newest(c) for c in row[axis]]


def _z(v):
    return 0 if v is None else v


def _n(v):
    """A figure as the paid source writes one: a whole number where it is one; nothing = 0."""
    if v is None:
        return 0
    if isinstance(v, float) and v == int(v) and abs(v) < 1e17:
        return int(v)
    return v


def _less(total, *parts):
    """What is left of a total after its named parts; 0 when there is no total."""
    return None if total is None else total - sum(_z(p) for p in parts)


def _other(total, filed, *parts):
    """An "other" line the way the paid source writes one: what is left of the total after the parts named beside it,
    so the parts add up to the total (a company's own "other" line often holds a part named here: its leases, its tax
    assets).  With no total, or where the named parts overrun it, the company's own "other" line."""
    left = _less(total, *parts)
    if left is None or (left < 0 and filed is not None):
        return filed
    return left


def _income(c, i):
    rev, cost, gp, filed_op = c("revenue", i), c("cost_of_revenue", i), c("gross_profit", i), c("operating_income", i)
    if cost is None and rev is not None and gp is not None:
        cost = rev - gp
    rd, ga, sm, sga = c("research", i), c("general_admin", i), c("selling_marketing", i), c("selling_general_admin", i)
    if sga is None and (ga is not None or sm is not None):
        sga = _z(ga) + _z(sm)
    interest_in, interest_out, da = c("interest_income", i), c("interest_expense", i), c("depreciation", i)
    pretax, tax, ni = c("pretax_income", i), c("income_tax", i), c("net_income", i)
    # Operating profit: the company's own line; else gross profit less its operating expenses; else - a lender, an
    # insurer, anyone who files no operating line - profit before tax, which is what the paid source writes there.
    op = filed_op
    if op is None and gp is not None and c("operating_expenses", i) is not None:
        op = gp - c("operating_expenses", i)
    if op is None:
        op = pretax
    # Operating expenses and all costs the way the paid source nets them: from the profit lines when both are filed
    # (a company's own "operating expenses" tag often holds its cost of revenue too), else the company's own line.
    opex = (gp - filed_op) if gp is not None and filed_op is not None else c("operating_expenses", i)
    other = _less(opex, rd, sga) if opex is not None and (rd is not None or sga is not None) else None
    costs = (rev - filed_op) if rev is not None and filed_op is not None else c("costs_and_expenses", i)
    if costs is None and cost is not None and opex is not None:
        costs = cost + opex
    # EBIT as the paid source writes it: profit before tax with interest expense added back (not operating profit)
    ebit = (pretax + _z(interest_out)) if pretax is not None else filed_op
    ebitda = ebit + _z(da) if ebit is not None else None
    below = pretax - op if pretax is not None and op is not None else None
    continuing = c("income_continuing", i)
    return {
        "revenue": rev, "costOfRevenue": cost, "grossProfit": gp, "researchAndDevelopmentExpenses": rd, "generalAndAdministrativeExpenses": ga,
        "sellingAndMarketingExpenses": sm, "sellingGeneralAndAdministrativeExpenses": sga, "otherExpenses": other, "operatingExpenses": opex, "costAndExpenses": costs,
        "netInterestIncome": (_z(interest_in) - _z(interest_out)) if interest_in is not None or interest_out is not None else None,
        "interestIncome": interest_in, "interestExpense": interest_out, "depreciationAndAmortization": da, "ebitda": ebitda, "ebit": ebit,
        # signed as the paid source signs it: what operating profit loses on the way to profit before tax, interest expense apart
        "nonOperatingIncomeExcludingInterest": (-below - _z(interest_out)) if below is not None and filed_op is not None else None,
        "operatingIncome": op, "totalOtherIncomeExpensesNet": below, "incomeBeforeTax": pretax, "incomeTaxExpense": tax,
        "netIncomeFromContinuingOperations": continuing if continuing is not None else ni, "netIncomeFromDiscontinuedOperations": c("income_discontinued", i),
        "otherAdjustmentsToNetIncome": 0, "netIncome": ni, "netIncomeDeductions": 0, "bottomLineNetIncome": ni,
        "eps": c("eps_basic", i), "epsDiluted": c("eps_diluted", i), "weightedAverageShsOut": c("shares_basic", i), "weightedAverageShsOutDil": c("shares_diluted", i)}


def _balance(c, i):
    cash, sti, trade, other_recv = c("cash", i), c("short_term_investments", i), c("receivables", i), c("other_receivables", i)
    receivables = (_z(trade) + _z(other_recv)) if trade is not None or other_recv is not None else None
    inventory, prepaid, current = c("inventory", i), c("prepaids", i), c("current_assets", i)
    other_current = _other(current, c("other_current_assets", i), cash, sti, receivables, inventory, prepaid)
    ppe, goodwill, intangibles, lti, tax_assets, assets = (c("property_plant_equipment", i), c("goodwill", i), c("intangibles", i), c("long_term_investments", i),
                                                           c("tax_assets", i), c("assets", i))
    # total assets less current assets (the tag for "non-current assets" is mostly a note about where long-lived assets sit)
    noncurrent = (assets - current) if assets is not None and current is not None else c("noncurrent_assets", i)
    other_noncurrent = _other(noncurrent, c("other_noncurrent_assets", i), ppe, goodwill, intangibles, lti, tax_assets)
    payables, accrued = c("payables", i), c("accrued_liabilities", i)
    due, borrowed = c("debt_current", i), c("short_borrowings", i)
    short_debt = (_z(due) + _z(borrowed)) if due is not None or borrowed is not None else None
    lease_now = _z(c("lease_current", i)) + _z(c("finance_lease_current", i))
    lease_later = _z(c("lease_long", i)) + _z(c("finance_lease_long", i))
    tax_due, deferred, current_liabilities = c("tax_payables", i), c("deferred_revenue", i), c("current_liabilities", i)
    other_current_liabilities = _other(current_liabilities, c("other_current_liabilities", i), payables, accrued, short_debt, lease_now, tax_due, deferred)
    long_debt, deferred_later, tax_later, liabilities = c("debt_long", i), c("deferred_revenue_long", i), c("deferred_tax_liabilities", i), c("liabilities", i)
    noncurrent_liabilities = (liabilities - current_liabilities) if liabilities is not None and current_liabilities is not None else c("noncurrent_liabilities", i)
    other_noncurrent_liabilities = _other(noncurrent_liabilities, c("other_noncurrent_liabilities", i), long_debt, lease_later, deferred_later, tax_later)
    equity, minority = c("equity", i), c("minority_interest", i)
    whole = c("equity_total", i)
    if whole is None and equity is not None:
        whole = equity + _z(minority)
    preferred, common, kept, paid_in, aoci, treasury = (c("preferred_stock", i), c("common_stock", i), c("retained_earnings", i), c("paid_in_capital", i),
                                                        c("other_comprehensive", i), c("treasury_stock", i))
    both = c("liabilities_and_equity", i)
    # Total debt as the paid source most often counts it: what is borrowed, and what is owed on leases
    borrowed_all = [x for x in (due, borrowed, long_debt) if x is not None]
    debt = (sum(borrowed_all) + lease_now + lease_later) if borrowed_all or lease_now or lease_later else None
    return {
        "cashAndCashEquivalents": cash, "shortTermInvestments": sti, "cashAndShortTermInvestments": (_z(cash) + _z(sti)) if cash is not None or sti is not None else None,
        "netReceivables": receivables, "accountsReceivables": trade, "otherReceivables": other_recv, "inventory": inventory, "prepaids": prepaid,
        "otherCurrentAssets": other_current, "totalCurrentAssets": current, "propertyPlantEquipmentNet": ppe, "goodwill": goodwill, "intangibleAssets": intangibles,
        "goodwillAndIntangibleAssets": (_z(goodwill) + _z(intangibles)) if goodwill is not None or intangibles is not None else None,
        "longTermInvestments": lti, "taxAssets": tax_assets, "otherNonCurrentAssets": other_noncurrent, "totalNonCurrentAssets": noncurrent, "otherAssets": 0,
        "totalAssets": assets, "totalPayables": payables, "accountPayables": payables, "otherPayables": 0, "accruedExpenses": accrued, "shortTermDebt": short_debt,
        "capitalLeaseObligationsCurrent": lease_now, "taxPayables": tax_due, "deferredRevenue": deferred, "otherCurrentLiabilities": other_current_liabilities,
        "totalCurrentLiabilities": current_liabilities, "longTermDebt": long_debt, "capitalLeaseObligationsNonCurrent": lease_later,
        "deferredRevenueNonCurrent": deferred_later, "deferredTaxLiabilitiesNonCurrent": tax_later, "otherNonCurrentLiabilities": other_noncurrent_liabilities,
        "totalNonCurrentLiabilities": noncurrent_liabilities, "otherLiabilities": 0, "capitalLeaseObligations": lease_now + lease_later, "totalLiabilities": liabilities,
        "treasuryStock": -treasury if treasury is not None else None, "preferredStock": preferred, "commonStock": common, "retainedEarnings": kept,
        "additionalPaidInCapital": paid_in, "accumulatedOtherComprehensiveIncomeLoss": aoci,
        "otherTotalStockholdersEquity": (equity - _z(preferred) - _z(common) - _z(kept) - _z(paid_in) - _z(aoci) + _z(treasury)) if equity is not None else None,
        "totalStockholdersEquity": equity, "totalEquity": whole, "minorityInterest": minority,
        "totalLiabilitiesAndTotalEquity": both if both is not None else assets,
        "totalInvestments": (_z(sti) + _z(lti)) if sti is not None or lti is not None else None,
        "totalDebt": debt, "netDebt": (debt - _z(cash)) if debt is not None else None}


def _cash_flow(c, i, before):
    """`before` = the place of the period just before this one, or None."""
    ni, da, deferred, sbc, ocf = c("net_income", i), c("depreciation", i), c("deferred_tax", i), c("stock_compensation", i), c("operating_cash_flow", i)
    receivables, inventory, payables = c("change_receivables", i), c("change_inventory", i), c("change_payables", i)
    receivables, inventory = (None if receivables is None else -receivables), (None if inventory is None else -inventory)     # a rise uses cash
    # the paid source's working-capital line: what cash from operations holds beyond profit and the non-cash lines named (other non-cash items fall in it)
    working = (ocf - _z(ni) - _z(da) - _z(deferred) - _z(sbc)) if ocf is not None and ni is not None else None
    capex, acquired, bought = c("capex", i), c("acquisitions", i), c("investments_bought", i)
    sold = c("investments_sold", i)
    if sold is None and (c("investments_matured", i) is not None or c("investments_sales", i) is not None):
        sold = _z(c("investments_matured", i)) + _z(c("investments_sales", i))
    investing = c("investing_cash_flow", i)
    spent = None if capex is None else -capex
    issued_debt, repaid, short_net = c("debt_issued", i), c("debt_repaid", i), c("short_debt_net", i)
    long_net = (_z(issued_debt) - _z(repaid)) if issued_debt is not None or repaid is not None else None
    debt_net = (_z(long_net) + _z(short_net)) if long_net is not None or short_net is not None else None
    stock_in, bought_back, dividends = c("stock_issued", i), c("buybacks", i), c("dividends_paid", i)
    stock_net = (_z(stock_in) - _z(bought_back)) if stock_in is not None or bought_back is not None else None
    financing = c("financing_cash_flow", i)
    forex, change, end = c("forex_on_cash", i), c("change_in_cash", i), c("cash_at_end", i)
    if change is None and ocf is not None and investing is not None and financing is not None:
        change = ocf + investing + financing + _z(forex)
    start = c("cash_at_end", before) if before is not None else None
    if start is None and end is not None and change is not None:
        start = end - change
    return {
        "netIncome": ni, "depreciationAndAmortization": da, "deferredIncomeTax": deferred, "stockBasedCompensation": sbc, "changeInWorkingCapital": working,
        "accountsReceivables": receivables, "inventory": inventory, "accountsPayables": payables,
        "otherWorkingCapital": _less(working, receivables, inventory, payables) if working is not None else None, "otherNonCashItems": 0,
        "netCashProvidedByOperatingActivities": ocf, "investmentsInPropertyPlantAndEquipment": spent,
        "acquisitionsNet": None if acquired is None else -acquired, "purchasesOfInvestments": None if bought is None else -bought, "salesMaturitiesOfInvestments": sold,
        "otherInvestingActivities": _less(investing, spent, None if acquired is None else -acquired, None if bought is None else -bought, sold) if investing is not None else None,
        "netCashProvidedByInvestingActivities": investing, "netDebtIssuance": debt_net, "longTermNetDebtIssuance": long_net, "shortTermNetDebtIssuance": short_net,
        "netStockIssuance": stock_net, "netCommonStockIssuance": stock_net, "commonStockIssuance": stock_in,
        "commonStockRepurchased": None if bought_back is None else -bought_back, "netPreferredStockIssuance": 0,
        "netDividendsPaid": None if dividends is None else -dividends, "commonDividendsPaid": None if dividends is None else -dividends, "preferredDividendsPaid": 0,
        "otherFinancingActivities": _less(financing, debt_net, stock_net, None if dividends is None else -dividends) if financing is not None else None,
        "netCashProvidedByFinancingActivities": financing, "effectOfForexChangesOnCash": forex, "netChangeInCash": change, "cashAtEndOfPeriod": end,
        "cashAtBeginningOfPeriod": start, "operatingCashFlow": ocf, "capitalExpenditure": spent,
        "freeCashFlow": (ocf - _z(capex)) if ocf is not None else None, "incomeTaxesPaid": c("taxes_paid", i), "interestPaid": c("interest_paid", i)}


def rows_from(doc, path, period="annual", limit=None, symbol=None):
    """The statement rows of one company's bank document under the paid source's field names, newest first - or None
    when the bank cannot stand in for the paid source (see the module's notes).  period: 'annual' | 'FY' | 'quarter' |
    'Q1'..'Q4'."""
    if path not in COLUMNS or not isinstance(doc, dict) or doc.get("schema") != BANK_SCHEMA or not isinstance(doc.get("items"), dict):
        return None
    p = str(period or "annual")
    axis = "y" if p.lower() in ("annual", "fy") else "q"
    places = doc.get("years" if axis == "y" else "quarters") or []
    if not places:
        return None
    cache = {}

    def c(key, i):
        if i is None:
            return None
        if key not in cache:
            cache[key] = _column(doc, key, axis)
        col = cache[key]
        return col[i] if col and 0 <= i < len(col) else None

    whole = [i for i in range(len(places)) if all(c(k, i) is not None for k in LEAD[path])]
    if not whole or whole[-1] != len(places) - 1 or len(whole) < min(MIN_ROWS, len(places)):
        return None                                  # the newest period lacks the statement's leading lines, or too few periods have them
    make = _income if path == "income-statement" else _balance if path == "balance-sheet-statement" else None
    out = []
    for i in reversed(whole):
        at = places[i]
        label = "FY" if axis == "y" else "Q%d" % at["q"]
        if axis == "q" and p.upper() in ("Q1", "Q2", "Q3", "Q4") and label != p.upper():
            continue
        if make is not None:
            figures = make(c, i)
        else:
            before = i - 1 if i > 0 and str(places[i - 1].get("end")) < str(at.get("start") or at["end"]) else None
            figures = _cash_flow(c, i, before)
        filed = at.get("filed") or at["end"]
        row = {"date": at["end"], "symbol": str(symbol or doc.get("ticker") or "").upper(), "reportedCurrency": str(doc.get("currency") or "USD"), "filingDate": filed,
               "acceptedDate": "%s 00:00:00" % filed, "fiscalYear": str(at["fy"]), "period": label}
        for name in COLUMNS[path][len(LABELS):]:
            row[name] = _n(figures.get(name))
        out.append(row)
        if limit and len(out) >= int(limit):
            break
    return out or None


def block(doc):
    """The `statements` block the bank keeps in a company's document: the columns of each statement once, then each
    statement's rows by fiscal year and by quarter as lists in the columns' order, newest first - or None where the
    statement cannot be made (see the module's notes)."""
    out = {"schema": SCHEMA, "mapping": VERSION, "columns": {path: list(COLUMNS[path]) for path in PATHS}}
    for path in PATHS:
        kept = {}
        for name, period in (("annual", "annual"), ("quarter", "quarter")):
            rows = rows_from(doc, path, period)
            kept[name] = None if rows is None else [[row[c] for c in COLUMNS[path]] for row in rows]
        out[path] = kept
    return out
