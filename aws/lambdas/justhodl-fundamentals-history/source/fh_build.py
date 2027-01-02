"""fh_build - the pure half of justhodl-fundamentals-history: one company's own facts as filed with the SEC -> its
financial statements by fiscal year and by quarter, as far back as it has filed them, each figure as it was FIRST
filed (with the day) and as it stands now when a later filing changed it.

No network, no AWS, no clock of its own.  `facts` is the SEC's company-facts document of one filer exactly as the
warehouse keeps it (data/xbrl-raw/): {"entityName", "facts": {"us-gaap": {tag: {"units": {unit: [{start, end, val,
filed, form, fy, fp}]}}}, "dei": {...}}}.  What was measured before this was written is in ops 7320 (2026-12-07):
seventeen to nineteen fiscal years for old filers, a figure's tag changing over the years (revenue in 2018), several
values filed for one period in 3-20% of periods, share splits restating only the years a later filing still shows.

What it does about each:
  the calendar   a fiscal year is a period of about a year that a 10-K reports; the year a 10-K was FILED FOR comes
                 first, a year known only as a comparative fills in behind it.  Quarters are found from the periods
                 that start with the year (three, six and nine months) and from single quarters.
  the tags       each line has its tags in order; a year takes the first tag that reports it (revenue: the largest),
                 its quarters take the same tag
  the quarters   a company files the year so far, not the fourth quarter: a quarter not filed on its own is the year
                 so far less the year so far a quarter earlier (marked as worked out)
  restatements   every value filed for a period is kept in order; a cell holds the first one and, when it differs,
                 the newest one, each with the day it was filed
  splits         a share count restated by a clean ratio in a later filing dates a split between two filings; every
                 per-share figure and share count is also given on today's share basis

Only what a company reports in US dollars under US accounting tags in 10-K / 10-Q filings is read (as the ratios
bank reads them).  No registration number and no filing number is read or kept: a company is its ticker.
"""
from collections import Counter
from datetime import date

VERSION = "1.4.0"               # 1.4.0 (2026-12-23): a renamed tag takes its first filing day from the old name (_renamed); 1.3.0 (2026-12-08): tags and lines found by ops 7343 (which filed tag is the paid figure); 1.2.0: the statements block;
                                # 1.1.0 (2026-12-07): the lines the engines read from the paid statements, so those can be answered from here (ops 7335-)
SCHEMA = "fundamentals-history.v1"
SOURCE = "the company's own 10-K and 10-Q filings with the SEC (the SEC's company-facts data, public domain)"
DOMESTIC = ("10-K", "10-Q", "10-K/A", "10-Q/A", "10-KT", "10-QT", "10-KT/A", "10-QT/A")
ANNUAL_FORMS = ("10-K", "10-K/A", "10-KT", "10-KT/A")
YEAR, QUARTER, HALF, NINE = (350, 380), (76, 120), (160, 200), (245, 290)       # days: 52 / 53 weeks; 12 to 16 weeks; and so on
END_SLACK, START_SLACK, INSTANT_SLACK = 4, 8, 3     # days a period's end, its start and a balance-sheet day may differ between filings
COVER_WITHIN = 100              # days after a period's end within which the cover page's share count belongs to it
LABEL_SHIFT = 10                # a fiscal year is named for the calendar year this many days before it ends (a year ending 2 January belongs to the year before)
OVERLAP = 20                    # days two neighbouring fiscal years may share (a changed year end)
SPLIT_FLOOR = 1.19              # a share count restated by less than this is not a split (a small stock dividend is left as filed)
SPLIT_CEILING = 200.0           # ... and by more than this it is a correction of units, not a split
SNAP = 0.015
FORWARD = (1.2, 1.25, 4 / 3.0, 1.5, 2.0, 2.5, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 10.0, 12.0, 15.0, 20.0, 25.0, 30.0, 40.0, 50.0, 100.0)
BANK_REVENUE = ("InterestAndDividendIncomeOperating", "NoninterestIncome")       # a bank's revenue before interest paid
WHOLE_DEBT = ("LongTermDebt", "NotesPayable", "SecuredDebt", "ConvertibleNotesPayable")    # a tag that already holds the part due within a year
WHOLE_CURRENT = ("DebtCurrent",)                                                 # ... and one that already holds the short-term borrowings
EQUITY_WHOLE = ("StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest", "StockholdersEquity")
SHARE_TAGS = ("WeightedAverageNumberOfDilutedSharesOutstanding", "WeightedAverageNumberOfSharesOutstandingBasic",
              "WeightedAverageNumberOfSharesOutstandingBasicAndDiluted", "CommonStockSharesOutstanding", "CommonStockSharesIssued")
EPS_TAGS = ("EarningsPerShareDiluted", "EarningsPerShareBasic", "EarningsPerShareBasicAndDiluted")


def _item(key, label, statement, kind, unit, tags, **more):
    return dict(key=key, label=label, statement=statement, kind=kind, unit=unit, tags=tuple(tags), **more)


# kind: flow = adds up over a year; per_share = adds up, on a share basis; average = a weighted share count; stock = a balance-sheet day
ITEMS = (
    _item("revenue", "Revenue", "income", "flow", "USD",
          ("RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet", "RevenueFromContractWithCustomerIncludingAssessedTax",
           "SalesRevenueGoodsNet", "RevenuesNetOfInterestExpense", "SalesRevenueServicesNet", "RealEstateRevenueNet", "RegulatedAndUnregulatedOperatingRevenue",
           "FoodAndBeverageRevenue", "ContractsRevenue", "HealthCareOrganizationRevenue", "RevenueMineralSales", "OperatingLeasesIncomeStatementLeaseRevenue",
           "ElectricUtilityRevenue", "OilAndGasRevenue", "RevenuesExcludingInterestAndDividends", "OperatingLeaseLeaseIncome",
           "RevenueFromCollaborativeArrangementExcludingRevenueFromContractWithCustomer", "GrossInvestmentIncomeOperating", "InterestAndDividendIncomeOperating"),
          largest=True),      # the last ten: ops 7332, companies with profit and no revenue under the usual tags
    _item("cost_of_revenue", "Cost of revenue", "income", "flow", "USD", ("CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfGoodsSold",
                                                                          "CostOfGoodsAndServiceExcludingDepreciationDepletionAndAmortization")),
    _item("gross_profit", "Gross profit", "income", "flow", "USD", ("GrossProfit",)),
    _item("research", "Research and development", "income", "flow", "USD",
          ("ResearchAndDevelopmentExpense", "ResearchAndDevelopmentExpenseExcludingAcquiredInProcessCost", "ResearchAndDevelopmentExpenseSoftwareExcludingAcquiredInProcessCost")),
    _item("selling_general_admin", "Selling, general and administrative", "income", "flow", "USD", ("SellingGeneralAndAdministrativeExpense",)),
    _item("general_admin", "General and administrative", "income", "flow", "USD", ("GeneralAndAdministrativeExpense",)),
    _item("selling_marketing", "Selling and marketing", "income", "flow", "USD", ("SellingAndMarketingExpense", "SellingExpense")),
    _item("operating_expenses", "Operating expenses", "income", "flow", "USD", ("OperatingExpenses",)),
    _item("noninterest_expense", "Non-interest expense (a lender's running costs)", "income", "flow", "USD", ("NoninterestExpense",)),
    _item("costs_and_expenses", "Costs and expenses", "income", "flow", "USD", ("CostsAndExpenses",)),
    _item("operating_income", "Operating income", "income", "flow", "USD", ("OperatingIncomeLoss",)),
    _item("interest_expense", "Interest expense", "income", "flow", "USD",
          ("InterestExpenseNonoperating", "InterestExpense", "InterestAndDebtExpense", "InterestExpenseDebt", "InterestExpenseOperating", "InterestExpenseOther")),
    _item("interest_net", "Interest, net (income less expense)", "income", "flow", "USD", ("InterestIncomeExpenseNonoperatingNet", "InterestIncomeExpenseNet")),
    _item("interest_income", "Interest income", "income", "flow", "USD", ("InvestmentIncomeInterest", "InvestmentIncomeInterestAndDividend", "InterestIncomeOther")),
    _item("pretax_income", "Income before tax", "income", "flow", "USD",
          ("IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
           "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments")),
    _item("income_tax", "Income tax", "income", "flow", "USD", ("IncomeTaxExpenseBenefit",)),
    _item("income_continuing", "Income from continuing operations", "income", "flow", "USD",
          ("IncomeLossFromContinuingOperations", "IncomeLossFromContinuingOperationsIncludingPortionAttributableToNoncontrollingInterest")),
    _item("income_discontinued", "Income from discontinued operations", "income", "flow", "USD", ("IncomeLossFromDiscontinuedOperationsNetOfTax",)),
    _item("net_income", "Net income", "income", "flow", "USD", ("NetIncomeLoss", "ProfitLoss", "NetIncomeLossAvailableToCommonStockholdersBasic")),
    _item("eps_basic", "Earnings per share, basic", "income", "per_share", "USD/shares",
          ("EarningsPerShareBasic", "EarningsPerShareBasicAndDiluted", "NetIncomeLossPerOutstandingLimitedPartnershipUnitBasicNetOfTax")),
    _item("eps_diluted", "Earnings per share, diluted", "income", "per_share", "USD/shares",
          ("EarningsPerShareDiluted", "EarningsPerShareBasicAndDiluted", "NetIncomeLossNetOfTaxPerOutstandingLimitedPartnershipUnitDiluted")),
    _item("shares_basic", "Weighted shares, basic", "income", "average", "shares",
          ("WeightedAverageNumberOfSharesOutstandingBasic", "WeightedAverageNumberOfSharesOutstandingBasicAndDiluted", "WeightedAverageLimitedPartnershipUnitsOutstanding")),
    _item("shares_diluted", "Weighted shares, diluted", "income", "average", "shares",
          ("WeightedAverageNumberOfDilutedSharesOutstanding", "WeightedAverageNumberOfSharesOutstandingBasicAndDiluted", "WeightedAverageLimitedPartnershipUnitsOutstandingDiluted")),
    _item("dividends_per_share", "Dividends declared per share", "income", "per_share", "USD/shares",
          ("CommonStockDividendsPerShareDeclared", "CommonStockDividendsPerShareCashPaid")),
    _item("operating_cash_flow", "Cash from operations", "cash_flow", "flow", "USD",
          ("NetCashProvidedByUsedInOperatingActivities", "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations")),
    _item("capex", "Capital spending", "cash_flow", "flow", "USD",
          ("PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets", "PaymentsToAcquireOtherPropertyPlantAndEquipment",
           "PaymentsForCapitalImprovements", "PaymentsToAcquireOilAndGasPropertyAndEquipment", "PaymentsToAcquireOilAndGasProperty",
           "PaymentsToExploreAndDevelopOilAndGasProperties", "PaymentsForProceedsFromProductiveAssets", "PaymentsToAcquireRealEstateHeldForInvestment",
           "PaymentsToDevelopRealEstateAssets", "PaymentsForConstructionInProcess", "PaymentsToAcquireRealEstate")),
    _item("capex_software", "Software bought", "cash_flow", "flow", "USD", ("PaymentsForSoftware",)),
    _item("capex_leased_equipment", "Equipment bought to lease out", "cash_flow", "flow", "USD", ("PaymentsToAcquireEquipmentOnLease",)),
    # the tags that hold depreciation and amortization together; where a company files none of them the line is worked out from the two below
    _item("depreciation", "Depreciation and amortization", "cash_flow", "flow", "USD",
          ("DepreciationAmortizationAndAccretionNet", "DepreciationDepletionAndAmortization", "DepreciationAndAmortization", "DepreciationAmortizationAndOther")),
    _item("depreciation_plain", "Depreciation alone", "cash_flow", "flow", "USD", ("Depreciation", "DepreciationNonproduction")),
    _item("amortization_intangibles", "Amortization of intangible assets", "cash_flow", "flow", "USD", ("AmortizationOfIntangibleAssets", "AdjustmentForAmortization")),
    _item("deferred_tax", "Deferred income tax", "cash_flow", "flow", "USD", ("DeferredIncomeTaxExpenseBenefit", "DeferredIncomeTaxesAndTaxCredits")),
    _item("stock_compensation", "Stock-based compensation", "cash_flow", "flow", "USD", ("ShareBasedCompensation", "AllocatedShareBasedCompensationExpense")),
    _item("change_receivables", "Increase in receivables", "cash_flow", "flow", "USD", ("IncreaseDecreaseInAccountsReceivable", "IncreaseDecreaseInAccountsAndNotesReceivable",
           "IncreaseDecreaseInReceivables", "IncreaseDecreaseInAccountsAndOtherReceivables", "IncreaseDecreaseInAccountsReceivableAndOtherOperatingAssets",
           "IncreaseDecreaseInAccruedInterestReceivableNet")),
    _item("change_inventory", "Increase in inventory", "cash_flow", "flow", "USD", ("IncreaseDecreaseInInventories", "IncreaseDecreaseInRetailRelatedInventories")),
    _item("change_payables", "Increase in payables", "cash_flow", "flow", "USD", ("IncreaseDecreaseInAccountsPayable", "IncreaseDecreaseInAccountsPayableAndAccruedLiabilities",
           "IncreaseDecreaseInAccountsPayableTrade", "IncreaseDecreaseInAccountsPayableAndOtherOperatingLiabilities", "IncreaseDecreaseInInterestPayableNet")),
    _item("taxes_paid", "Income taxes paid", "cash_flow", "flow", "USD", ("IncomeTaxesPaidNet", "IncomeTaxesPaid")),
    _item("interest_paid", "Interest paid", "cash_flow", "flow", "USD", ("InterestPaidNet", "InterestPaid")),
    _item("investments_bought", "Investments bought", "cash_flow", "flow", "USD",
          ("PaymentsToAcquireInvestments", "PaymentsToAcquireAvailableForSaleSecuritiesDebt", "PaymentsToAcquireMarketableSecurities", "PaymentsToAcquireAvailableForSaleSecurities")),
    _item("investments_sold", "Investments sold or matured", "cash_flow", "flow", "USD",
          ("ProceedsFromSaleMaturityAndCollectionsOfInvestments", "ProceedsFromSaleAndMaturityOfMarketableSecurities")),
    _item("investments_matured", "Investments matured", "cash_flow", "flow", "USD", ("ProceedsFromMaturitiesPrepaymentsAndCallsOfAvailableForSaleSecurities",)),
    _item("investments_sales", "Investments sold", "cash_flow", "flow", "USD", ("ProceedsFromSaleOfAvailableForSaleSecuritiesDebt", "ProceedsFromSaleOfAvailableForSaleSecurities")),
    _item("investing_cash_flow", "Cash from investing", "cash_flow", "flow", "USD",
          ("NetCashProvidedByUsedInInvestingActivities", "NetCashProvidedByUsedInInvestingActivitiesContinuingOperations")),
    _item("debt_issued", "Debt issued", "cash_flow", "flow", "USD",
          ("ProceedsFromIssuanceOfLongTermDebt", "ProceedsFromIssuanceOfDebt", "ProceedsFromIssuanceOfSeniorLongTermDebt", "ProceedsFromDebtNetOfIssuanceCosts")),
    _item("debt_repaid", "Debt repaid", "cash_flow", "flow", "USD", ("RepaymentsOfLongTermDebt", "RepaymentsOfDebt", "RepaymentsOfSeniorDebt")),
    _item("short_debt_net", "Short-term borrowing, net", "cash_flow", "flow", "USD", ("ProceedsFromRepaymentsOfCommercialPaper", "ProceedsFromRepaymentsOfShortTermDebt")),
    _item("stock_issued", "Stock issued", "cash_flow", "flow", "USD",
          ("ProceedsFromIssuanceOfCommonStock", "ProceedsFromStockOptionsExercised", "ProceedsFromIssuanceOfSharesUnderIncentiveAndShareBasedCompensationPlansIncludingStockOptions")),
    _item("financing_cash_flow", "Cash from financing", "cash_flow", "flow", "USD",
          ("NetCashProvidedByUsedInFinancingActivities", "NetCashProvidedByUsedInFinancingActivitiesContinuingOperations")),
    _item("forex_on_cash", "Effect of exchange rates on cash", "cash_flow", "flow", "USD",
          ("EffectOfExchangeRateOnCashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents", "EffectOfExchangeRateOnCashAndCashEquivalents")),
    _item("change_in_cash", "Change in cash", "cash_flow", "flow", "USD",
          ("CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect", "CashAndCashEquivalentsPeriodIncreaseDecrease",
           "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseExcludingExchangeRateEffect")),
    _item("cash_at_end", "Cash at the end of the period, with restricted cash", "cash_flow", "stock", "USD",
          ("CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents", "CashAndCashEquivalentsAtCarryingValue")),
    _item("dividends_paid", "Dividends paid", "cash_flow", "flow", "USD", ("PaymentsOfDividendsCommonStock", "PaymentsOfDividends")),
    _item("buybacks", "Shares bought back", "cash_flow", "flow", "USD",
          ("PaymentsForRepurchaseOfCommonStock", "PaymentsForRepurchaseOfEquity", "TreasuryStockValueAcquiredCostMethod")),
    _item("tax_withholding_paid", "Shares withheld to pay employees' tax", "cash_flow", "flow", "USD",
          ("PaymentsRelatedToTaxWithholdingForShareBasedCompensation", "AdjustmentsRelatedToTaxWithholdingForShareBasedCompensation")),
    _item("acquisitions", "Acquisitions, net of cash", "cash_flow", "flow", "USD", ("PaymentsToAcquireBusinessesNetOfCashAcquired", "PaymentsToAcquireBusinessesGross")),
    _item("cash", "Cash and equivalents", "balance", "stock", "USD",
          ("CashAndCashEquivalentsAtCarryingValue", "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents", "Cash", "CashAndDueFromBanks",
           "CashCashEquivalentsAndFederalFundsSold")),
    _item("short_term_investments", "Short-term investments", "balance", "stock", "USD",
          ("ShortTermInvestments", "MarketableSecuritiesCurrent", "AvailableForSaleSecuritiesDebtSecuritiesCurrent")),
    _item("receivables", "Receivables", "balance", "stock", "USD", ("AccountsReceivableNetCurrent", "AccountsReceivableNet")),
    _item("receivables_all", "Receivables of every kind, where only the total is filed", "balance", "stock", "USD",
          ("ReceivablesNetCurrent", "AccountsNotesAndLoansReceivableNetCurrent", "AccountsAndOtherReceivablesNetCurrent", "PremiumsAndOtherReceivablesNet", "InterestReceivable")),
    _item("other_receivables", "Other receivables", "balance", "stock", "USD", ("NontradeReceivablesCurrent", "OtherReceivablesNetCurrent", "OtherReceivables")),
    _item("inventory", "Inventory", "balance", "stock", "USD", ("InventoryNet",)),
    _item("prepaids", "Prepaid expenses", "balance", "stock", "USD", ("PrepaidExpenseCurrent",)),
    _item("other_current_assets", "Other current assets", "balance", "stock", "USD", ("OtherAssetsCurrent", "PrepaidExpenseAndOtherAssetsCurrent")),
    _item("current_assets", "Current assets", "balance", "stock", "USD", ("AssetsCurrent",)),
    _item("property_plant_equipment", "Property, plant and equipment, net", "balance", "stock", "USD",
          ("PropertyPlantAndEquipmentNet", "PropertyPlantAndEquipmentAndFinanceLeaseRightOfUseAssetAfterAccumulatedDepreciationAndAmortization",
           "PublicUtilitiesPropertyPlantAndEquipmentNet")),
    _item("lease_asset", "Leased assets in use (operating leases)", "balance", "stock", "USD", ("OperatingLeaseRightOfUseAsset",)),
    _item("finance_lease_asset", "Leased assets in use (finance leases)", "balance", "stock", "USD", ("FinanceLeaseRightOfUseAsset",)),
    _item("goodwill", "Goodwill", "balance", "stock", "USD", ("Goodwill",)),
    _item("intangibles", "Other intangible assets", "balance", "stock", "USD", ("IntangibleAssetsNetExcludingGoodwill", "FiniteLivedIntangibleAssetsNet")),
    _item("long_term_investments", "Long-term investments", "balance", "stock", "USD",
          ("MarketableSecuritiesNoncurrent", "LongTermInvestments", "AvailableForSaleSecuritiesDebtSecuritiesNoncurrent", "OtherLongTermInvestments")),
    _item("tax_assets", "Deferred tax assets", "balance", "stock", "USD", ("DeferredIncomeTaxAssetsNet", "DeferredTaxAssetsNetNoncurrent")),
    _item("other_noncurrent_assets", "Other non-current assets", "balance", "stock", "USD", ("OtherAssetsNoncurrent",)),
    _item("noncurrent_assets", "Non-current assets", "balance", "stock", "USD", ("AssetsNoncurrent", "NoncurrentAssets")),
    _item("assets", "Total assets", "balance", "stock", "USD", ("Assets",)),
    _item("payables", "Accounts payable", "balance", "stock", "USD", ("AccountsPayableCurrent",)),
    _item("accrued_liabilities", "Accrued liabilities", "balance", "stock", "USD", ("AccruedLiabilitiesCurrent",)),
    _item("tax_payables", "Income taxes payable", "balance", "stock", "USD", ("AccruedIncomeTaxesCurrent", "TaxesPayableCurrent")),
    _item("deferred_revenue", "Deferred revenue", "balance", "stock", "USD", ("ContractWithCustomerLiabilityCurrent", "DeferredRevenueCurrent")),
    _item("lease_current", "Operating lease liability, current", "balance", "stock", "USD", ("OperatingLeaseLiabilityCurrent",)),
    _item("finance_lease_current", "Finance lease liability, current", "balance", "stock", "USD", ("FinanceLeaseLiabilityCurrent",)),
    _item("other_current_liabilities", "Other current liabilities", "balance", "stock", "USD", ("OtherLiabilitiesCurrent",)),
    _item("current_liabilities", "Current liabilities", "balance", "stock", "USD", ("LiabilitiesCurrent",)),
    # DebtCurrent first: where a company files it, it is the whole of what is owed within a year (ops 7343: the paid figure 17 times to 1 against LongTermDebtCurrent)
    _item("debt_current", "Debt due within a year", "balance", "stock", "USD",
          ("DebtCurrent", "LongTermDebtAndCapitalLeaseObligationsCurrent", "LongTermDebtCurrent", "NotesPayableCurrent", "ConvertibleNotesPayableCurrent", "LinesOfCreditCurrent")),
    _item("short_borrowings", "Short-term borrowings", "balance", "stock", "USD", ("ShortTermBorrowings", "CommercialPaper", "OtherShortTermBorrowings")),
    _item("debt_short", "Debt and borrowings due within a year", "balance", "stock", "USD", ()),
    _item("debt_long", "Long-term debt", "balance", "stock", "USD",
          ("LongTermDebtNoncurrent", "LongTermDebtAndCapitalLeaseObligations", "LongTermDebt", "LongTermNotesPayable", "ConvertibleDebtNoncurrent",
           "ConvertibleLongTermNotesPayable", "LongTermLoansPayable", "SecuredLongTermDebt", "LongTermNotesAndLoans", "SeniorLongTermNotes", "NotesPayable", "SecuredDebt",
           "ConvertibleNotesPayable")),
    _item("lease_all", "Operating lease liability, where only the total is filed", "balance", "stock", "USD", ("OperatingLeaseLiability",)),
    _item("lease_long", "Operating lease liability, non-current", "balance", "stock", "USD", ("OperatingLeaseLiabilityNoncurrent",)),
    _item("finance_lease_long", "Finance lease liability, non-current", "balance", "stock", "USD", ("FinanceLeaseLiabilityNoncurrent",)),
    _item("deferred_revenue_long", "Deferred revenue, non-current", "balance", "stock", "USD", ("ContractWithCustomerLiabilityNoncurrent", "DeferredRevenueNoncurrent")),
    _item("deferred_tax_liabilities", "Deferred tax liabilities", "balance", "stock", "USD", ("DeferredIncomeTaxLiabilitiesNet", "DeferredTaxLiabilitiesNoncurrent")),
    _item("other_noncurrent_liabilities", "Other non-current liabilities", "balance", "stock", "USD", ("OtherLiabilitiesNoncurrent",)),
    _item("noncurrent_liabilities", "Non-current liabilities", "balance", "stock", "USD", ("LiabilitiesNoncurrent",)),
    _item("total_debt", "Total debt", "balance", "stock", "USD", ()),
    _item("liabilities", "Total liabilities", "balance", "stock", "USD", ("Liabilities",)),
    _item("retained_earnings", "Retained earnings", "balance", "stock", "USD", ("RetainedEarningsAccumulatedDeficit",)),
    _item("preferred_stock", "Preferred stock", "balance", "stock", "USD", ("PreferredStockValue",)),
    _item("common_stock", "Common stock", "balance", "stock", "USD", ("CommonStockValue", "CommonStocksIncludingAdditionalPaidInCapital")),
    _item("paid_in_capital", "Additional paid-in capital", "balance", "stock", "USD", ("AdditionalPaidInCapital", "AdditionalPaidInCapitalCommonStock")),
    _item("treasury_stock", "Treasury stock", "balance", "stock", "USD", ("TreasuryStockValue", "TreasuryStockCommonValue")),
    _item("other_comprehensive", "Accumulated other comprehensive income", "balance", "stock", "USD", ("AccumulatedOtherComprehensiveIncomeLossNetOfTax",)),
    _item("equity", "Shareholders' equity", "balance", "stock", "USD",
          ("StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest", "PartnersCapital", "MembersEquity")),
    _item("minority_interest", "Non-controlling interest", "balance", "stock", "USD", ("MinorityInterest",)),
    _item("equity_total", "Total equity, with non-controlling interest", "balance", "stock", "USD", ("StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",)),
    _item("liabilities_and_equity", "Liabilities and equity", "balance", "stock", "USD", ("LiabilitiesAndStockholdersEquity",)),
    _item("shares_outstanding", "Shares outstanding", "balance", "stock", "shares", ("CommonStockSharesOutstanding",)),
)
BY_KEY = {i["key"]: i for i in ITEMS}
ANCHORS = (BY_KEY["revenue"]["tags"] + BY_KEY["net_income"]["tags"] + BY_KEY["operating_cash_flow"]["tags"]
           + ("OperatingIncomeLoss", "IncomeTaxExpenseBenefit", "EarningsPerShareDiluted", "EarningsPerShareBasic") + BANK_REVENUE)
PANEL = ("revenue", "gross_profit", "operating_income", "net_income", "eps_diluted", "shares_diluted", "operating_cash_flow", "capex", "assets", "equity",
         "total_debt", "cash", "dividends_paid", "buybacks")                     # the lines of the whole-market table of years


def tags_read():
    """Every (family, tag, unit) this module reads: what a cut-down copy of a filer's facts must keep."""
    out = set()
    for i in ITEMS:
        for t in i["tags"]:
            out.add(("us-gaap", t, i["unit"]))
    for t in ANCHORS + EQUITY_WHOLE:
        out.add(("us-gaap", t, "USD/shares" if t.startswith("EarningsPerShare") else "USD"))
    for t in SHARE_TAGS:
        out.add(("us-gaap", t, "shares"))
    for t in EPS_TAGS:
        out.add(("us-gaap", t, "USD/shares"))
    out.add(("dei", "EntityCommonStockSharesOutstanding", "shares"))
    return sorted(out)


# ------------------------------------------------------------------------------------------------- days
_ORD = {}


def _o(day):
    n = _ORD.get(day)
    if n is None:
        n = _ORD[day] = date.fromisoformat(day).toordinal()
    return n


_ISO = {}


def _iso(n):
    day = _ISO.get(n)
    if day is None:
        day = _ISO[n] = date.fromordinal(n).isoformat()
    return day


def _is_day(day):
    if not isinstance(day, str) or len(day) != 10:
        return False
    try:
        _o(day)
    except ValueError:
        return False
    return True


def _number(v):
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    f = float(v)
    return f if f == f and f not in (float("inf"), float("-inf")) else None


def _near(span):
    return sorted(range(-span, span + 1), key=lambda d: (abs(d), d))


_NEAR_END, _NEAR_INSTANT = _near(END_SLACK), _near(INSTANT_SLACK)


def _differs(a, b):
    return abs(a - b) > 1e-9 * max(1.0, abs(a), abs(b))


def _tidy(v):
    if v is None:
        return None
    if v == int(v) or abs(v) >= 1e6:
        return int(round(v))
    f = float("%.8g" % v)
    return int(f) if f == int(f) else f


# ------------------------------------------------------------------------------------------------- the facts, a tag at a time
class Tag(object):
    """One tag's periods: per {(start or None, end): [[first filed, value, form, last filed, fy, fp], ...]} oldest first,
    one entry for each value filed (a value repeated by later filings stays one entry); ends {end: [start, ...]};
    annual = the periods a 10-K reports."""
    __slots__ = ("per", "ends", "annual")

    def __init__(self, per, annual):
        self.per, self.annual, self.ends = per, annual, {}
        for s, e in per:
            self.ends.setdefault(e, []).append(s)


def _vintages(rows):
    raw, annual = {}, set()
    for o in rows if isinstance(rows, list) else ():
        if not isinstance(o, dict) or o.get("form") not in DOMESTIC:
            continue
        e, v, filed = o.get("end"), _number(o.get("val")), o.get("filed")
        if v is None or not _is_day(e) or not _is_day(filed):
            continue
        s = o.get("start") if _is_day(o.get("start")) else None
        if s is not None and _o(s) >= _o(e):
            continue
        raw.setdefault((s, e), []).append((filed, v, o.get("form"), o.get("fy"), o.get("fp")))
        if o.get("form") in ANNUAL_FORMS:
            annual.add((s, e))
    per = {}
    for key, got in raw.items():
        got.sort(key=lambda r: r[0])
        kept = []
        for filed, v, form, fy, fp in got:
            if kept and kept[-1][0] == filed and kept[-1][3] == filed:          # two values in one day's filings: the later line stands
                kept[-1] = [filed, v, form, filed, fy, fp]
                if len(kept) > 1 and not _differs(kept[-2][1], v):
                    kept.pop()
                    kept[-1][3] = filed
            elif kept and not _differs(kept[-1][1], v):
                kept[-1][3] = filed
            else:
                kept.append([filed, v, form, filed, fy, fp])
        per[key] = kept
    return Tag(per, annual)


class Book(object):
    def __init__(self, facts):
        f = (facts or {}).get("facts") if isinstance(facts, dict) else None
        f = f if isinstance(f, dict) else {}
        self.families = {"us-gaap": f.get("us-gaap") if isinstance(f.get("us-gaap"), dict) else {}, "dei": f.get("dei") if isinstance(f.get("dei"), dict) else {}}
        self._tags, self._anchors, self._merged = {}, None, {}

    def tag(self, name, unit, family="us-gaap"):
        key = (family, name, unit)
        if key not in self._tags:
            node = self.families[family].get(name)
            units = node.get("units") if isinstance(node, dict) else None
            self._tags[key] = _vintages(units.get(unit) if isinstance(units, dict) else None)
        return self._tags[key]

    def anchor_periods(self):
        """{(start as a day number, end as a day number, end): how many of the anchor tags report the period}."""
        if self._anchors is None:
            self._anchors = Counter()
            for name in ANCHORS:
                for s, e in self.tag(name, "USD/shares" if name.startswith("EarningsPerShare") else "USD").per:
                    if s is not None:
                        self._anchors[(_o(s), _o(e), e)] += 1
        return self._anchors

    def together(self, names, unit):
        """Several tags added up, period by period, where every one of them reports the period (a bank's revenue)."""
        key = ("sum", names, unit)
        if key not in self._tags:
            parts = [self.tag(n, unit) for n in names]
            per, annual = {}, set()
            for k in parts[0].per:
                if all(k in p.per for p in parts):
                    per[k] = combine([p.per[k] for p in parts], lambda *v: sum(v))
                    if any(k in p.annual for p in parts):
                        annual.add(k)
            self._tags[key] = Tag(per, annual)
        return self._tags[key]


def known(series, day):
    """The value that had been filed by a day: the entry filed on or before it, or None."""
    got = None
    for v in series:
        if v[0] <= day:
            got = v
        else:
            break
    return got


def combine(parts, fn, basis=None):
    """A figure worked out from several filed ones, as it could be worked out on each day one of them changed: from
    the first day every part was known.  With a share basis, each part is first put on today's shares and the result
    put back on the shares of the day it stands for."""
    start = max(p[0][0] for p in parts)
    out = []
    for d in sorted({v[0] for p in parts for v in p if v[0] >= start} | {start}):
        vs = [known(p, d) for p in parts]
        val = fn(*[(basis.today(v[1], v[0]) if basis else v[1]) for v in vs])
        if val is None:
            continue
        if basis:
            val = basis.as_filed(val, d)
        if out and not _differs(out[-1][1], val):
            out[-1][3] = d
        else:
            out.append([d, val, vs[0][2], d, None, None])
    return out


def _pick(tag, start, end, lo, hi):
    """The values filed for the period that ends on `end` (give or take END_SLACK days), lasts lo..hi days and, when
    `start` is given, starts there (give or take START_SLACK days)."""
    n = _o(end)
    for d in _NEAR_END:
        e = _iso(n + d)
        for s in tag.ends.get(e, ()):
            if s is None:
                continue
            if lo <= n + d - _o(s) <= hi and (start is None or abs(_o(s) - _o(start)) <= START_SLACK):
                return tag.per[(s, e)], (s, e)
    return None, None


def _instant(tag, end, slack=_NEAR_INSTANT):
    n = _o(end)
    for d in slack:
        got = tag.per.get((None, _iso(n + d)))
        if got:
            return got
    return None


# ------------------------------------------------------------------------------------------------- the calendar
def calendar(book):
    """{"years": [{"fy", "start", "end", "own"}] oldest first, "open": {"fy", "start"} or None, "label_offset"}.

    A fiscal year is a period of about a year that a 10-K reports.  `own` = the year that 10-K was filed for (the
    newest year in it when it was first filed); a year known only as a comparative fills in where it overlaps none."""
    seen = {}                                        # (start, end) -> [tags reporting it, first filed, fy, fp]
    for name in ANCHORS:
        tag = book.tag(name, "USD/shares" if name.startswith("EarningsPerShare") else "USD")
        for key in tag.annual:
            s, e = key
            if s is None or not YEAR[0] <= _o(e) - _o(s) <= YEAR[1]:
                continue
            first = tag.per[key][0]
            got = seen.setdefault(key, [0, first[0], first[4], first[5]])
            got[0] += 1
            if first[0] < got[1]:
                got[1], got[2], got[3] = first[0], first[4], first[5]
    if not seen:
        return {"years": [], "open": None, "label_offset": 0}
    groups = []                                      # the same year end written a day or two apart by different filings is one year
    for key in sorted(seen, key=lambda k: k[1]):
        if groups and _o(key[1]) - _o(groups[-1][-1][1]) <= 6:
            groups[-1].append(key)
        else:
            groups.append([key])
    cands = []
    for g in groups:
        best = max(g, key=lambda k: (seen[k][0], k[1]))
        cands.append({"start": best[0], "end": best[1], "filed": min(seen[k][1] for k in g), "fy": seen[best][2], "fp": seen[best][3]})
    for c in cands:                                  # its own year: no later year had been filed by the day this one was first filed
        c["own"] = not any(o["end"] > c["end"] and o["filed"] <= c["filed"] for o in cands)
    taken = []
    for c in sorted((c for c in cands if c["own"]), key=lambda c: c["end"], reverse=True):
        if not taken or _o(c["end"]) <= _o(taken[-1]["start"]) + OVERLAP:
            taken.append(c)
    for c in sorted((c for c in cands if not c["own"]), key=lambda c: c["end"], reverse=True):
        if all(_o(c["end"]) <= _o(t["start"]) + OVERLAP or _o(c["start"]) >= _o(t["end"]) - OVERLAP for t in taken):
            taken.append(c)
    taken.sort(key=lambda c: c["end"])
    shifts = Counter()
    for c in taken:
        if c["own"] and isinstance(c["fy"], int) and not isinstance(c["fy"], bool) and c["fp"] == "FY":
            shift = c["fy"] - date.fromordinal(_o(c["end"]) - LABEL_SHIFT).year
            if -1 <= shift <= 1:
                shifts[shift] += 1
    offset = max(shifts, key=lambda k: (shifts[k], -abs(k))) if shifts else 0
    years, last = [], None
    for c in taken:
        fy = date.fromordinal(_o(c["end"]) - LABEL_SHIFT).year + offset
        if last is not None and fy <= last:
            fy = last + 1
        last = fy
        years.append({"fy": fy, "start": c["start"], "end": c["end"], "own": c["own"]})
    return {"years": years, "open": {"fy": years[-1]["fy"] + 1, "start": _iso(_o(years[-1]["end"]) + 1)}, "label_offset": offset}


def quarter_ends(book, start, end):
    """{1: day, 2: day, 3: day} - the days the first three quarters of the fiscal year that starts on `start` end, as
    the company's own periods say (the periods that start with the year, and the single quarters inside it).  `end`
    is None for the year still running."""
    votes = {1: Counter(), 2: Counter(), 3: Counter()}
    s0 = _o(start)
    stop = _o(end) + 6 if end else s0 + 300
    for (ns, ne, e), weight in book.anchor_periods().items():
        if ns < s0 - START_SLACK or ne > stop:
            continue
        n, k = ne - ns, None
        if abs(ns - s0) <= START_SLACK:
            k = 1 if QUARTER[0] <= n <= QUARTER[1] else 2 if HALF[0] <= n <= HALF[1] else 3 if NINE[0] <= n <= NINE[1] else None
        elif QUARTER[0] <= n <= QUARTER[1]:
            k = int(round((ne - s0) / 91.31))
        if k in votes:
            votes[k][e] += weight
    out, floor = {}, s0
    for k in (1, 2, 3):
        if votes[k]:
            day = max(votes[k], key=lambda d: (votes[k][d], d))
            if _o(day) > floor + 40 and (end is None or _o(day) < _o(end) - 40):
                out[k] = day
                floor = _o(day)
    return out


# ------------------------------------------------------------------------------------------------- splits
def _snap(r):
    """(the clean ratio, True) when a ratio is a usual split's, else (the ratio as measured, False)."""
    if r >= 1:
        best = min(FORWARD, key=lambda f: abs(r / f - 1))
        return (best, True) if abs(r / best - 1) <= SNAP else (float("%.4g" % r), False)
    n = round(1 / r)
    if n >= 2 and abs((1 / r) / n - 1) <= SNAP:
        return 1.0 / n, True
    best = min(FORWARD, key=lambda f: abs((1 / r) / f - 1))
    return (1.0 / best, True) if abs((1 / r) / best - 1) <= SNAP else (float("%.4g" % r), False)


def split_events(book, every=False):
    """[{"after", "by", "ratio", "periods", "backed_by_eps"}] oldest first: a split (ratio new shares for one old;
    under 1 = a reverse split) that took effect after the filing of `after` and is first seen in the filing of `by`.

    Read from the filings themselves: a period's share count filed again later at a multiple of what was first filed
    dates a split between the last filing with the old count and the first with the new one.  It counts as a split
    when the count was restated so in two periods or more AND earnings per share moved the other way by the same
    ratio - or, where earnings per share cannot back it (a company with pennies of earnings, or none tagged), when
    the count was restated in four periods or more at a usual split's ratio.  A count restated once is a correction;
    earnings restated alone are restated for other reasons (ops 7332: 59 of 255 companies with a split).
    every=True also gives what was seen and not taken, each with "taken"."""
    share_cands, eps_cands = [], []
    for name in SHARE_TAGS:
        for series in book.tag(name, "shares").per.values():
            for a, b in zip(series, series[1:]):
                if a[1] > 0 and b[1] > 0:
                    r = b[1] / a[1]
                    if (r >= SPLIT_FLOOR or r <= 1 / SPLIT_FLOOR) and 1 / SPLIT_CEILING <= r <= SPLIT_CEILING:
                        share_cands.append((a[3], b[0], r))
    for name in EPS_TAGS:
        for series in book.tag(name, "USD/shares").per.values():
            for a, b in zip(series, series[1:]):
                if abs(a[1]) >= 0.05 and b[1] != 0 and (a[1] > 0) == (b[1] > 0):
                    r = a[1] / b[1]
                    if (r >= SPLIT_FLOOR or r <= 1 / SPLIT_FLOOR) and 1 / SPLIT_CEILING <= r <= SPLIT_CEILING:
                        eps_cands.append((a[3], b[0], r))
    events = []
    for lo, hi, r in sorted(share_cands, key=lambda c: c[1]):
        for ev in events:
            if abs(r / ev["ratio"] - 1) <= 0.02 and lo <= ev["by"] and ev["after"] <= hi:
                ev["after"], ev["by"] = max(ev["after"], lo), min(ev["by"], hi)
                ev["ratios"].append(r)
                break
        else:
            events.append({"after": lo, "by": hi, "ratio": r, "ratios": [r], "backed": 0})
    for lo, hi, r in eps_cands:
        for ev in events:
            if abs(r / ev["ratio"] - 1) <= 0.04 and lo <= ev["by"] and ev["after"] <= hi:
                ev["backed"] += 1
                break
    out = []
    for ev in events:
        middle = sorted(ev["ratios"])[len(ev["ratios"]) // 2]
        ratio, clean = _snap(middle)
        taken = (len(ev["ratios"]) >= 2 and ev["backed"] >= 1) or (clean and len(ev["ratios"]) >= 4)
        if taken or every:
            out.append(dict({"after": ev["after"], "by": ev["by"], "ratio": ratio, "periods": len(ev["ratios"]), "backed_by_eps": ev["backed"]}, **({"taken": taken} if every else {})))
    out.sort(key=lambda e: e["by"])
    return out


class Basis(object):
    """Puts a share count or a per-share figure filed on a day onto today's shares, and back."""

    def __init__(self, events, per_share):
        self.events, self.per_share = events, per_share

    def factor(self, filed):
        f = 1.0
        for ev in self.events:
            if ev["by"] > filed:
                f *= ev["ratio"]
        return f

    def today(self, value, filed):
        f = self.factor(filed)
        return value / f if self.per_share else value * f

    def as_filed(self, value, filed):
        f = self.factor(filed)
        return value * f if self.per_share else value / f


# ------------------------------------------------------------------------------------------------- one company
def _tags_of(book, item):
    """[(the name a tag goes by, its periods)] in the item's order, each first filing dated by the earliest tag that
    reported the same figure for the same period (see _renamed)."""
    if item["key"] in book._merged:
        return book._merged[item["key"]]
    out = [(t, book.tag(t, item["unit"])) for t in item["tags"]]
    if item["key"] == "revenue":
        out.append((" + ".join(BANK_REVENUE), book.together(BANK_REVENUE, "USD")))
    out = _renamed(out)
    book._merged[item["key"]] = out
    return out


RENAMED_CLOSE = 0.005           # two tags' figures for one period within half a percent are the same figure under two names


def _close(a, b):
    return a == b or (a * b > 0 and abs(a - b) <= RENAMED_CLOSE * max(abs(a), abs(b)))


def _renamed(pairs):
    """1.4.0 (2026-12-23): a company that renames a tag (Apple: SalesRevenueNet, then Revenues, then
    RevenueFromContractWithCustomerExcludingAssessedTax) files the same quarter's figure under the old name on time and
    under the new name only later, as a comparative. The new name's first filing day was then a year or more late, so a
    reader of figures as first filed saw nothing for those quarters (2-10% of cells in a 60-company check, 60 of 61
    companies). Where another of the line's tags filed the same figure for the same period earlier, that earlier day
    is the figure's first filing day; the figures themselves stay as the chosen tag filed them."""
    out = []
    for name, tag in pairs:
        per2 = None
        for key, ser in tag.per.items():
            first, best = ser[0], None
            for _, other in pairs:
                if other is tag:
                    continue
                for ent in other.per.get(key) or ():
                    if ent[0] >= first[0]:
                        break
                    if _close(ent[1], first[1]):
                        best = ent[0] if best is None or ent[0] < best else best
                        break
            if best:
                if per2 is None:
                    per2 = dict(tag.per)
                new = [list(e) for e in ser]
                new[0][0] = best
                per2[key] = new
        out.append((name, Tag(per2, tag.annual) if per2 else tag))
    return out


def _year_value(book, item, year):
    """(the values filed, the tag) of a line for a fiscal year, or (None, None)."""
    found = []
    for name, tag in _tags_of(book, item):
        if item["kind"] == "stock":
            got = _instant(tag, year["end"])
        else:
            got, _ = _pick(tag, year["start"], year["end"], *YEAR)
        if got:
            if not item.get("largest"):
                return got, name
            found.append((got, name))
    if not found:
        return None, None
    return max(found, key=lambda f: abs(f[0][-1][1]))               # the total is the largest of the tags reporting the year (max keeps the first of equals)


SPANS = (QUARTER, HALF, NINE, YEAR)


def _quarter_value(tag, item, year, ends, k, basis):
    """(the values filed, was it worked out) of a line for quarter k of a fiscal year under one tag, or (None, False).
    year["end"] is None for the year still running (no 10-K yet).

    A quarter filed on its own is taken as filed.  Otherwise it is the year so far less the year so far a quarter
    earlier (a weighted share count: by the days each covers)."""
    end = year["end"] if k == 4 else ends.get(k)
    if end is None:
        return None, False
    if item["kind"] == "stock":
        return _instant(tag, end), False
    start = year["start"] if k == 1 else (_iso(_o(ends[k - 1]) + 1) if ends.get(k - 1) else None)
    got, _ = _pick(tag, start, end, *QUARTER)
    if got or k == 1:
        return got, False

    def so_far(j):
        day = year["end"] if j == 4 else ends.get(j)
        return (_pick(tag, year["start"], day, *SPANS[j - 1])[0], day) if day else (None, None)
    (now, day1), (before, day0) = so_far(k), so_far(k - 1)
    if not now or not before:
        return None, False
    if item["kind"] == "average":
        d1, d0 = _o(day1) - _o(year["start"]) + 1, _o(day0) - _o(year["start"]) + 1
        if d1 <= d0:
            return None, False
        fn = lambda a, b: (a * d1 - b * d0) / float(d1 - d0)                                 # noqa: E731
    else:
        fn = lambda a, b: a - b                                                              # noqa: E731
    return combine([now, before], fn, basis), True


def _cell(series):
    a, b = series[0], series[-1]
    va, vb = _tidy(a[1]), _tidy(b[1])
    return [va, a[0]] if va == vb else [va, a[0], vb, b[0]]


def _on_today(series, basis):
    return _tidy(basis.today(series[-1][1], series[-1][0]))


def build(facts, ticker, stamp):
    """(the company's history, None) or (None, why there is none).

    {"schema", "ticker", "name", "years": [{fy, start, end, filed, form, comparative?}], "quarters": [{fy, q, start, end, filed}],
     "items": {line: {"label", "statement", "kind", "unit", "y": [cell or None for each year], "q": [... each quarter],
                      "yd" / "qd": the places worked out rather than filed, "ya" / "qa": on today's shares,
                      "tags": [[the first fiscal year it is used, tag], ...]}},
     "metrics", "splits", "depth"}.   A cell is [the value first filed, the day] or, when a later filing changed it,
    [the value first filed, the day, the newest value, the day it was filed]."""
    book = Book(facts)
    cal = calendar(book)
    years = cal["years"]
    if not years:
        return None, "no fiscal year reported in a 10-K in US dollars under US accounting tags"
    events = split_events(book)
    bases = {"per_share": Basis(events, True), "average": Basis(events, False), "shares": Basis(events, False)}
    periods = [(y, quarter_ends(book, y["start"], y["end"])) for y in years]
    running = dict(cal["open"], end=None)
    running_ends = quarter_ends(book, running["start"], None)
    quarters = []
    for y, ends in periods:
        for k in (1, 2, 3, 4):
            end = y["end"] if k == 4 else ends.get(k)
            if end:
                quarters.append({"fy": y["fy"], "q": k, "start": y["start"] if k == 1 else (_iso(_o(ends[k - 1]) + 1) if ends.get(k - 1) else None), "end": end,
                                 "_year": y, "_ends": ends})
    for k in (1, 2, 3):
        if running_ends.get(k):
            quarters.append({"fy": running["fy"], "q": k, "start": running["start"] if k == 1 else (_iso(_o(running_ends[k - 1]) + 1) if running_ends.get(k - 1) else None),
                             "end": running_ends[k], "_year": running, "_ends": running_ends})

    items, series_of = {}, {}                        # series_of[(line, "y" or "q", place)] = the values filed (kept to work other lines out)
    for item in ITEMS:
        key = item["key"]
        if not item["tags"]:
            continue
        basis = bases["per_share"] if item["kind"] == "per_share" else bases["average"] if item["kind"] == "average" else None
        tags = dict(_tags_of(book, item))
        used, year_tag, any_value = [], {}, False
        for i, y in enumerate(years):
            got, name = _year_value(book, item, y)
            if got is None and key == "shares_outstanding":
                got, name = _cover_shares(book, y["end"]), "dei:EntityCommonStockSharesOutstanding"
            if got:
                series_of[(key, "y", i)] = got
                any_value = True
                year_tag[y["fy"]] = name
                if not used or used[-1][1] != name:
                    used.append([y["fy"], name])
        derived_q = []
        for j, q in enumerate(quarters):
            y, ends, k = q["_year"], q["_ends"], q["q"]
            mine = year_tag.get(y["fy"]) or year_tag.get(y["fy"] - 1)             # a year's quarters under the year's own tag; the running year under last year's
            got = None
            for name in ([mine] if mine in tags else []) + [n for n in tags if n != mine]:
                got, worked = _quarter_value(tags[name], item, y, ends, k, basis)
                if got:
                    if worked:
                        derived_q.append(j)
                    break
            if got is None and key == "shares_outstanding":
                got = _cover_shares(book, q["end"])
            if got:
                series_of[(key, "q", j)] = got
                any_value = True
        if any_value:
            items[key] = {"label": item["label"], "statement": item["statement"], "kind": item["kind"], "unit": item["unit"], "tags": used, "qd": derived_q, "yd": []}

    _work_out(series_of, items, years, quarters, book)

    out_items = {}
    for item in ITEMS:
        key = item["key"]
        if key not in items:
            continue
        meta = items[key]
        row = {"label": meta["label"], "statement": meta["statement"], "kind": meta["kind"], "unit": meta["unit"]}
        row["y"] = [(_cell(series_of[(key, "y", i)]) if (key, "y", i) in series_of else None) for i in range(len(years))]
        row["q"] = [(_cell(series_of[(key, "q", j)]) if (key, "q", j) in series_of else None) for j in range(len(quarters))]
        if meta["yd"]:
            row["yd"] = sorted(meta["yd"])
        if meta["qd"]:
            row["qd"] = sorted(meta["qd"])
        if meta["tags"]:
            row["tags"] = meta["tags"]
        if events and (item["kind"] in ("per_share", "average") or item["unit"] == "shares"):
            basis = bases["per_share"] if item["kind"] == "per_share" else bases["shares"]
            row["ya"] = [(_on_today(series_of[(key, "y", i)], basis) if (key, "y", i) in series_of else None) for i in range(len(years))]
            row["qa"] = [(_on_today(series_of[(key, "q", j)], basis) if (key, "q", j) in series_of else None) for j in range(len(quarters))]
        out_items[key] = row

    lead, flows_first = ("net_income", "revenue", "assets", "operating_cash_flow", "equity"), ("net_income", "revenue", "operating_cash_flow")
    year_rows, quarter_rows = [], []
    for i, y in enumerate(years):
        first = [series_of[(k, "y", i)][0] for k in flows_first if (k, "y", i) in series_of] or [series_of[(k, "y", i)][0] for k in lead if (k, "y", i) in series_of]
        filed = min(first, key=lambda v: v[0]) if first else None       # the day the year's results were first filed (a balance-sheet day can show up earlier, as a comparative)
        row = {"fy": y["fy"], "start": y["start"], "end": y["end"], "filed": filed[0] if filed else None, "form": filed[2] if filed else None}
        if not y["own"]:
            row["comparative"] = True                # known only from a later 10-K that repeats it: `filed` is that filing's day, not the year's own
        year_rows.append(row)
    keep = []
    for j, q in enumerate(quarters):
        flows = any(row["q"][j] is not None for row in out_items.values() if row["kind"] != "stock")
        if not flows and (q["q"] == 4 or not any(row["q"][j] is not None for row in out_items.values())):
            continue                                 # a fourth quarter with nothing but the balance sheet is the year's own balance sheet: no quarter
        first = [series_of[(k, "q", j)][0][0] for k in flows_first if (k, "q", j) in series_of] or [series_of[(k, "q", j)][0][0] for k in lead if (k, "q", j) in series_of]
        keep.append(j)
        quarter_rows.append({"fy": q["fy"], "q": q["q"], "start": q["start"], "end": q["end"], "filed": min(first) if first else None})
    if len(keep) != len(quarters):
        place = {j: n for n, j in enumerate(keep)}
        for row in out_items.values():
            row["q"] = [row["q"][j] for j in keep]
            if "qa" in row:
                row["qa"] = [row["qa"][j] for j in keep]
            if "qd" in row:
                row["qd"] = [place[j] for j in row["qd"] if j in place]
                if not row["qd"]:
                    del row["qd"]
    if not any(c is not None for row in out_items.values() for c in row["y"]):
        return None, "fiscal years found, but none of the lines read is reported for them"
    cells = [c for row in out_items.values() for c in row["y"] + row["q"] if c is not None]
    doc = {"schema": SCHEMA, "version": VERSION, "ticker": ticker, "name": str((facts or {}).get("entityName") or "")[:120] or None, "generated_at": stamp,
           "currency": "USD", "source": SOURCE,
           "how_to_read": "A cell is [the value first filed, the day it was filed] or, when a later filing changed it, [first filed, the day, the newest value, the day]. "
                          "yd / qd list the places worked out rather than filed; ya / qa give share counts and per-share figures on today's shares.",
           "fiscal_year_ends": years[-1]["end"][5:], "years": year_rows, "quarters": quarter_rows, "items": out_items,
           "splits": events,
           "depth": {"years": len(year_rows), "first_fy": year_rows[0]["fy"], "last_fy": year_rows[-1]["fy"], "quarters": len(quarter_rows),
                     "cells": len(cells), "restated": sum(1 for c in cells if len(c) == 4),
                     "last_end": max([y["end"] for y in year_rows] + [q["end"] for q in quarter_rows]),
                     "last_filed": max([c[-1] for c in cells])}}
    doc["metrics"] = metrics(doc)
    return doc, None


def _cover_shares(book, end):
    """The share count on the cover page of the filing for a period: the first one dated within COVER_WITHIN days after the period ends."""
    tag = book.tag("EntityCommonStockSharesOutstanding", "shares", "dei")
    n, best = _o(end), None
    for s, e in tag.per:
        if s is None and 0 <= _o(e) - n <= COVER_WITHIN and (best is None or e < best):
            best = e
    return tag.per[(None, best)] if best else None


def _work_out(series_of, items, years, quarters, book):
    """The lines a company does not file but its other lines give: gross profit (revenue less its cost), total
    liabilities (assets less all equity), total debt (long-term, due within a year, short-term borrowings)."""
    whole_equity = [book.tag(t, "USD") for t in EQUITY_WHOLE]

    def tag_in_use(key):
        used = list((items.get(key) or {}).get("tags") or [])

        def at(fy):
            now = None
            for first, tag in used:
                if first <= fy:
                    now = tag
            return now
        return at
    debt_tag, current_tag = tag_in_use("debt_long"), tag_in_use("debt_current")
    for axis, places in (("y", years), ("q", quarters)):
        for n, p in enumerate(places):
            def have(k):
                return series_of.get((k, axis, n))

            def put(k, series, label, statement="balance"):
                series_of[(k, axis, n)] = series
                meta = items.setdefault(k, {"label": label, "statement": statement, "kind": BY_KEY[k]["kind"], "unit": "USD", "tags": [], "qd": [], "yd": []})
                meta["yd" if axis == "y" else "qd"].append(n)
            if not have("gross_profit") and have("revenue") and have("cost_of_revenue"):
                put("gross_profit", combine([have("revenue"), have("cost_of_revenue")], lambda a, b: a - b), "Gross profit", "income")
            if not have("liabilities") and have("assets"):
                equity = next((got for got in (_instant(t, p["end"]) for t in whole_equity) if got), None)
                if equity:
                    put("liabilities", combine([have("assets"), equity], lambda a, b: a - b), "Total liabilities")
            if not have("depreciation") and have("depreciation_plain"):
                parts = [x for x in (have("depreciation_plain"), have("amortization_intangibles")) if x]
                put("depreciation", combine(parts, lambda *v: sum(v)) if len(parts) > 1 else parts[0], "Depreciation and amortization", "cash_flow")
            # what is owed within a year: the tag in use may already hold the short-term borrowings
            soon = [have("debt_current")] + ([] if current_tag(p["fy"]) in WHOLE_CURRENT else [have("short_borrowings")])
            soon = [x for x in soon if x]
            if soon:
                put("debt_short", combine(soon, lambda *v: sum(v)) if len(soon) > 1 else soon[0], "Debt and borrowings due within a year")
            parts = [have("debt_long")] + ([] if debt_tag(p["fy"]) in WHOLE_DEBT else [have("debt_short")])
            if debt_tag(p["fy"]) in WHOLE_DEBT:
                parts.append(have("short_borrowings"))         # a whole long-term tag holds its own part due, not the short-term borrowings
            parts = [x for x in parts if x]
            if parts:
                put("total_debt", combine(parts, lambda *v: sum(v)) if len(parts) > 1 else parts[0], "Total debt")


# ------------------------------------------------------------------------------------------------- reading a history
def newest(cell):
    """A cell's value as it stands now."""
    return None if cell is None else (cell[2] if len(cell) == 4 else cell[0])


def first_filed(cell):
    return None if cell is None else cell[0]


def column(doc, key, axis="y", basis="newest"):
    """One line across the years ("y") or quarters ("q"): as it stands now, on today's shares where shares come into
    it ("newest"); or as first filed ("first")."""
    row = (doc.get("items") or {}).get(key)
    n = len(doc["years"] if axis == "y" else doc["quarters"])
    if not row:
        return [None] * n
    if basis == "first":
        return [first_filed(c) for c in row[axis]]
    if axis + "a" in row:
        return list(row[axis + "a"])
    return [newest(c) for c in row[axis]]


def _pct(a, b):
    return None if a is None or b in (None, 0) else round(100.0 * a / b, 2)


def _average_equity(now, before):
    """Equity over a year: the average of its start and its end; none when it is not positive."""
    if now is None or now <= 0:
        return None
    return (now + before) / 2.0 if before is not None and before > 0 else now


def _growth(now, before):
    return None if now is None or before is None or before <= 0 else round(100.0 * (now / before - 1), 2)


def metrics(doc):
    """What the lines give together, year by year and quarter by quarter, on the figures as they stand now."""
    out = {}
    for axis in ("y", "q"):
        c = lambda k: column(doc, k, axis)                                                   # noqa: E731
        places = doc["years"] if axis == "y" else doc["quarters"]
        n = len(places)
        rev, gp, op, ni, ocf, capex, eq, assets = c("revenue"), c("gross_profit"), c("operating_income"), c("net_income"), c("operating_cash_flow"), c("capex"), c("equity"), c("assets")
        debt, cash, sti, eps, shares, out_shares = c("total_debt"), c("cash"), c("short_term_investments"), c("eps_diluted"), c("shares_diluted"), c("shares_outstanding")
        tax, pretax, interest, sbc, rd, div = c("income_tax"), c("pretax_income"), c("interest_expense"), c("stock_compensation"), c("research"), c("dividends_paid")
        if axis == "y":
            back = [i - 1 if i > 0 and places[i]["fy"] - places[i - 1]["fy"] == 1 else None for i in range(n)]
        else:
            where = {(q["fy"], q["q"]): j for j, q in enumerate(places)}
            back = [where.get((q["fy"] - 1, q["q"])) for q in places]
        prior = lambda col, i: col[back[i]] if back[i] is not None else None                 # noqa: E731
        fcf = [_tidy(ocf[i] - capex[i]) if ocf[i] is not None and capex[i] is not None else None for i in range(n)]
        m = {
            "revenue_growth_pct": [_growth(rev[i], prior(rev, i)) for i in range(n)],
            "gross_margin_pct": [_pct(gp[i], rev[i]) for i in range(n)],
            "operating_margin_pct": [_pct(op[i], rev[i]) for i in range(n)],
            "net_margin_pct": [_pct(ni[i], rev[i]) for i in range(n)],
            "free_cash_flow": fcf,
            "free_cash_flow_margin_pct": [_pct(fcf[i], rev[i]) for i in range(n)],
            "eps_growth_pct": [_growth(eps[i], prior(eps, i)) for i in range(n)],
            "net_debt": [_tidy(debt[i] - (cash[i] or 0) - (sti[i] or 0)) if debt[i] is not None else None for i in range(n)],
        }
        if axis == "y":
            m.update({
                "return_on_equity_pct": [_pct(ni[i], _average_equity(eq[i], prior(eq, i))) for i in range(n)],
                "return_on_assets_pct": [_pct(ni[i], assets[i]) for i in range(n)],
                "debt_to_equity": [round(debt[i] / eq[i], 3) if debt[i] is not None and eq[i] not in (None, 0) and eq[i] > 0 else None for i in range(n)],
                "tax_rate_pct": [_pct(tax[i], pretax[i]) if pretax[i] is not None and pretax[i] > 0 else None for i in range(n)],
                "interest_cover": [round(op[i] / interest[i], 2) if op[i] is not None and interest[i] not in (None, 0) and interest[i] > 0 else None for i in range(n)],
                "stock_compensation_to_revenue_pct": [_pct(sbc[i], rev[i]) for i in range(n)],
                "research_to_revenue_pct": [_pct(rd[i], rev[i]) for i in range(n)],
                "capex_to_revenue_pct": [_pct(capex[i], rev[i]) for i in range(n)],
                "payout_pct": [_pct(div[i], ni[i]) if ni[i] is not None and ni[i] > 0 else None for i in range(n)],
                "share_count_change_pct": [_growth(shares[i], prior(shares, i)) for i in range(n)],
                "book_value_per_share": [float("%.6g" % (eq[i] / out_shares[i])) if eq[i] is not None and out_shares[i] not in (None, 0) else None for i in range(n)],
            })
        out[axis] = {k: v for k, v in m.items() if any(x is not None for x in v)}
    return out


def index_row(doc):
    """One company's line in the index: [ticker, name, first fiscal year, last, years, quarters, newest period end, newest filing, cells restated, splits, lines held]."""
    d = doc["depth"]
    return [doc["ticker"], (doc.get("name") or "")[:48], d["first_fy"], d["last_fy"], d["years"], d["quarters"], d["last_end"], d["last_filed"], d["restated"], len(doc.get("splits") or []),
            len(doc.get("items") or {})]


INDEX_COLUMNS = ("ticker", "name", "first_fy", "last_fy", "years", "quarters", "last_end", "last_filed", "restated_cells", "splits", "lines")


def panel_row(doc):
    """One company's fiscal years for the whole-market table: {"fy", "end", "filed", line: [...], "first"} on the
    figures as they stand now (shares and per-share figures on today's shares); `filed` = the day each year was
    first filed; "first" holds the value first filed wherever it differs."""
    out = {"fy": [y["fy"] for y in doc["years"]], "end": [y["end"] for y in doc["years"]], "filed": [y["filed"] for y in doc["years"]]}
    first = {}
    for key in PANEL:
        col = column(doc, key, "y")
        if any(v is not None for v in col):
            out[key] = col
            was = {str(i): v for i, v in enumerate(column(doc, key, "y", "first")) if v is not None and v != col[i]}
            if was:
                first[key] = was
    if first:
        out["first"] = first                         # {line: {place: the value first filed}} only where it differs from the value as it stands
    return out


def panel_first(row, key):
    """A line of a panel row as first filed (as filed: on the shares of the day)."""
    was = (row.get("first") or {}).get(key) or {}
    return [was.get(str(i), v) for i, v in enumerate(row.get(key) or [])]


# ------------------------------------------------------------------------------------------------- beside the paid source
BESIDE = (("revenue", "revenue"), ("gross_profit", "grossProfit"), ("operating_income", "operatingIncome"), ("net_income", "netIncome"), ("eps_diluted", "epsDiluted"),
          ("assets", "totalAssets"), ("equity", "totalStockholdersEquity"), ("cash", "cashAndCashEquivalents"),
          ("operating_cash_flow", "operatingCashFlow"), ("capex", "capitalExpenditure"))
# total debt is not held against the paid source: it counts lease obligations as debt, this bank counts the debt lines as filed (ops 7332: 17% within 1%)


def beside(row, theirs, slack=7):
    """One company's years beside the paid source's: [{line: [ours as it stands, ours as first filed, theirs]}] for
    each year both hold.  row = panel_row(); theirs = {period end: {their field: value}}."""
    out = []
    ends = {e: i for i, e in enumerate(row.get("end") or [])}
    for day, fields in theirs.items():
        if not _is_day(day):
            continue
        i = next((ends[_iso(_o(day) + d)] for d in _near(slack) if _iso(_o(day) + d) in ends), None)
        if i is None:
            continue
        one = {}
        for ours, their in BESIDE:
            a, b = (row.get(ours) or [None] * (i + 1))[i], _number(fields.get(their))
            if a is None or b is None or b == 0:
                continue
            one[ours] = [a, ((row.get("first") or {}).get(ours) or {}).get(str(i), a), abs(b) if ours == "capex" else b]
        if one:
            out.append(one)
    return out


def score(pairs):
    """{line: {"n", "within_1", "within_5", "within_10", "median", "as_first_filed"}} from beside()'s rows (percent
    apart).  The paid source holds some years as first filed and some as later restated, so a year counts by the
    nearer of ours; as_first_filed = the years within 1% only on the figure first filed."""
    by, first_only = {}, {}
    for one in pairs:
        for k, (now, first, b) in one.items():
            d_now, d_first = abs(now / b - 1) * 100, abs(first / b - 1) * 100
            by.setdefault(k, []).append(min(d_now, d_first))
            if d_first <= 1 < d_now:
                first_only[k] = first_only.get(k, 0) + 1
    out = {}
    for k, d in sorted(by.items()):
        d.sort()
        out[k] = {"n": len(d), "within_1": sum(1 for x in d if x <= 1), "within_5": sum(1 for x in d if x <= 5), "within_10": sum(1 for x in d if x <= 10),
                  "median": round(d[len(d) // 2], 2), "as_first_filed": first_only.get(k, 0)}
    return out
