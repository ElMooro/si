#!/usr/bin/env python3
"""ops 7343 - which filed tag equals the paid figure, column by column (READ ONLY, safe to run again).

Khalid, 2026-12-07 12:56 CT: "Everything should read the new bank. We are moving away from all paid sources so we
shouldbrely on our bank and data.html to feed all engines."

ops 7337 scored the own bank's statements beside the paid bank's: most columns agree in nine rows of ten, a few do
not (depreciation and amortization, capital spending, property with leased assets, working-capital lines, operating
expenses, total debt).  This op finds out WHY, so the mapping can be mended from evidence and not by guessing:

  1. a sample of companies is rebuilt IN THIS PROCESS from the SEC's company-facts documents the warehouse keeps
     (data/xbrl-raw/), with the builder and the mapping as they stand in the repository at this commit - so a change
     to either can be scored here before the bank is rebuilt;
  2. every paid column is scored beside ours for the fiscal years the paid yearly files hold;
  3. for every company-year where ours is not the paid figure, every tag the company filed for that year is looked
     through: a tag whose value IS the paid figure is counted (and whether our line already lists it); for a few
     columns sums of two or three tags of the same family are tried as well;
  4. a few rules the paid source could be following are tried on its own columns (how it makes operating expenses,
     costs and expenses, the working-capital change).

Nothing is asked of any provider; only the bucket is read; nothing is written; no function is run; no key is read.
Company registration numbers and filing numbers are never printed (a company is its ticker); money is printed in
millions.  Egress: about one company in fifteen is read whole from the warehouse (a few hundred megabytes).
"""
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path
import csv
import gzip
import io
import json
import math
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-fundamentals-history" / "source"))
NAME = "ops_7343_statement_lines_tag_finder"
BUCKET = "justhodl-dashboard-live"
PAID = "data/warm/fmp-bank/"
BULK = {"income-statement": "income-statement-bulk", "balance-sheet-statement": "balance-sheet-statement-bulk", "cash-flow-statement": "cash-flow-statement-bulk"}
INDEX = "data/xbrl-fundamentals-index.json"
RAW_PREFIX = "data/xbrl-raw/"
HEARTBEAT = "data/warm/fundamentals-history/_heartbeat.json"
EVERY = 15
NAMED = ("AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "JPM", "BAC", "GS", "COST", "WMT", "HD", "PG", "KO", "LLY", "MRK", "CAT", "NEE", "PLD", "AMT", "ORCL", "CRM",
         "AVGO", "V", "UNH", "T", "DIS", "DE", "UPS", "F", "GM", "BA", "INTC", "CSCO", "PFE", "CVX", "MCD", "NKE", "SBUX")
STOCK_PATH = "balance-sheet-statement"
CODE = {"income-statement": "is.", "balance-sheet-statement": "bs.", "cash-flow-statement": "cf."}
# column -> the family of tags whose sums are tried when no single tag is the paid figure
FAMILIES = {
    "depreciationAndAmortization": r"Depreciation|Amortization|Depletion|Accretion",
    "capitalExpenditure": r"PaymentsToAcquire|PaymentsFor|PaymentsToDevelop|Capitalized",
    "investmentsInPropertyPlantAndEquipment": r"PaymentsToAcquire|PaymentsFor|PaymentsToDevelop|Capitalized",
    "propertyPlantEquipmentNet": r"PropertyPlantAndEquipment|RightOfUse|LeaseAsset|Leased",
    "interestExpense": r"Interest",
    "totalDebt": r"Debt|Borrow|NotesPayable|LeaseLiabilit|LeaseObligation|CommercialPaper|LineOfCredit|Notes|LoansPayable",
    "longTermDebt": r"Debt|Borrow|NotesPayable|LeaseLiabilit|LeaseObligation|LineOfCredit|Notes|LoansPayable",
    "shortTermDebt": r"Debt|Borrow|NotesPayable|LeaseLiabilit|LeaseObligation|CommercialPaper|LineOfCredit|Notes|LoansPayable",
    "operatingExpenses": r"Expense|Costs|Depreciation|Amortization|Impairment|Restructuring",
    "sellingGeneralAndAdministrativeExpenses": r"Selling|General|Administrative|Marketing|Advertising",
    "costOfRevenue": r"Cost",
    "commonStockRepurchased": r"Repurchase|TreasuryStock|PaymentsRelatedToTaxWithholding",
    "netReceivables": r"Receivable",
    "otherNonCashItems": r".",
}
SHOW_FIRST = ("depreciationAndAmortization", "capitalExpenditure", "propertyPlantEquipmentNet", "interestExpense", "operatingIncome", "operatingExpenses", "costAndExpenses",
              "costOfRevenue", "grossProfit", "sellingGeneralAndAdministrativeExpenses", "ebit", "ebitda", "totalDebt", "longTermDebt", "shortTermDebt", "capitalLeaseObligations",
              "changeInWorkingCapital", "accountsReceivables", "inventory", "accountsPayables", "otherWorkingCapital", "otherNonCashItems", "commonStockRepurchased",
              "epsDiluted", "weightedAverageShsOutDil", "freeCashFlow", "netReceivables")
# column -> the bank line whose listed tags are set against each other: which one is the paid figure when two are filed and differ
HEAD = {"cf.depreciationAndAmortization": "depreciation", "cf.capitalExpenditure": "capex", "is.interestExpense": "interest_expense", "is.revenue": "revenue",
        "is.netIncome": "net_income", "bs.accountsReceivables": "receivables", "is.costOfRevenue": "cost_of_revenue", "bs.longTermDebt": "debt_long",
        "bs.shortTermDebt": "debt_current", "cf.accountsPayables": "change_payables", "cf.commonStockRepurchased": "buybacks", "is.epsDiluted": "eps_diluted",
        "bs.cashAndCashEquivalents": "cash", "cf.netDividendsPaid": "dividends_paid", "is.incomeBeforeTax": "pretax_income", "bs.totalStockholdersEquity": "equity"}
# column -> (the tags the base is read from, first one filed; what could be added to it): how often the paid figure is the base alone, and the base with the addition
ADD = {
    "cf.depreciationAndAmortization": (("DepreciationAmortizationAndAccretionNet", "DepreciationDepletionAndAmortization", "DepreciationAndAmortization", "DepreciationAmortizationAndOther"),
                                       (("OperatingLeaseRightOfUseAssetAmortizationExpense",), ("AmortizationOfIntangibleAssets",), ("AmortizationOfDeferredCharges",),
                                        ("AmortizationOfFinancingCosts",), ("AmortizationOfFinancingCostsAndDiscounts",), ("AmortizationOfDebtDiscountPremium",))),
    "cf.capitalExpenditure": (("PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets"),
                              (("PaymentsToAcquireIntangibleAssets",), ("PaymentsForSoftware",), ("PaymentsToDevelopSoftware",), ("CapitalizedComputerSoftwareAdditions",),
                               ("PaymentsToAcquireEquipmentOnLease",), ("PaymentsToAcquireOtherProductiveAssets",))),
    # a name that starts with "?" must be filed for the row to count but is not added
    "bs.propertyPlantEquipmentNet": (("PropertyPlantAndEquipmentNet",), (("OperatingLeaseRightOfUseAsset",), ("FinanceLeaseRightOfUseAsset",), ("OperatingLeaseRightOfUseAsset", "FinanceLeaseRightOfUseAsset"),
                                                                         ("OperatingLeaseRightOfUseAsset", "?FinanceLeaseRightOfUseAsset"))),
    "cf.commonStockRepurchased": (("PaymentsForRepurchaseOfCommonStock",), (("PaymentsRelatedToTaxWithholdingForShareBasedCompensation",), ("PaymentsForRepurchaseOfPreferredStockAndPreferenceStock",))),
    "bs.netReceivables": (("AccountsReceivableNetCurrent",), (("IncomeTaxesReceivable",), ("NotesAndLoansReceivableNetCurrent",), ("OtherReceivablesNetCurrent",), ("OtherReceivables",))),
    "bs.shortTermDebt": (("LongTermDebtCurrent", "LongTermDebtAndCapitalLeaseObligationsCurrent", "DebtCurrent"),
                         (("OperatingLeaseLiabilityCurrent",), ("ShortTermBorrowings",), ("CommercialPaper",), ("FinanceLeaseLiabilityCurrent",))),
    "bs.longTermDebt": (("LongTermDebtNoncurrent", "LongTermDebtAndCapitalLeaseObligations"), (("OperatingLeaseLiabilityNoncurrent",), ("FinanceLeaseLiabilityNoncurrent",))),
    "bs.capitalLeaseObligations": (("OperatingLeaseLiabilityNoncurrent",), (("OperatingLeaseLiabilityCurrent",), ("FinanceLeaseLiabilityNoncurrent",), ("OperatingLeaseLiabilityCurrent", "FinanceLeaseLiabilityNoncurrent", "FinanceLeaseLiabilityCurrent"),
                                                                           ("OperatingLeaseLiabilityCurrent", "?FinanceLeaseLiabilityNoncurrent", "?FinanceLeaseLiabilityCurrent"))),
    "is.sellingGeneralAndAdministrativeExpenses": (("SellingGeneralAndAdministrativeExpense", "GeneralAndAdministrativeExpense"),
                                                   (("SellingAndMarketingExpense",), ("MarketingAndAdvertisingExpense",), ("AdvertisingExpense",), ("MarketingExpense",))),
}
WC_ASSET = re.compile(r"Receivable|Inventor|Prepaid|Assets?$|Assets[A-Z]|DeferredCharges|ContractWithCustomerAsset|OperatingCapital|UnbilledRevenue|FinanceReceivables")
WC_SKIP = re.compile(r"RestrictedCash|CashAndCashEquivalents|NotesPayable|Debt|Borrow|Deposits$|LoansHeldForSale|TradingSecurities|FederalFundsPurchased")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"\b\d{10}-\d{2}-\d{6}\b", "<accession>", text)
    text = re.sub(r"\bCIK\d{6,10}\b", "CIK<n>", text)
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return re.sub(r"\b0{2,}\d{4,8}\b", "<n>", text).replace("\n", " ")


def number(v):
    try:
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def near(a, b, tol):
    return abs(a - b) <= tol * max(abs(a), abs(b))


def bucket(v):
    return int(round(math.log(abs(v)) / 0.004))


def main():
    import boto3
    from botocore.config import Config
    from concurrent.futures import ThreadPoolExecutor
    from ops_report import report
    import fh_build as B
    import sec_statement_rows as R
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=16, retries={"max_attempts": 4, "mode": "standard"}))
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        def raw(key):
            try:
                body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body
            except Exception:  # noqa: BLE001
                return None

        def listed(prefix):
            keys, token = [], None
            while True:
                kw = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                keys += [(o["Key"], o["Size"]) for o in page.get("Contents", [])]
                token = page.get("NextContinuationToken")
                if not token:
                    return keys

        r.heading("ops 7343 - which filed tag equals the paid figure, column by column (read only)")
        r.section("1. the sample, rebuilt here from the filings with the repository's builder and mapping")
        beat = json.loads(raw(HEARTBEAT) or b"{}")
        held = beat.get("tickers") or []
        index = (json.loads(raw(INDEX) or b"{}").get("tickers")) or {}
        r.log("builder fh_build %s (%d lines, %d tags); mapping sec_statement_rows %s; the bank's heartbeat: version %s, %s companies held" % (
            B.VERSION, len(B.ITEMS), len(B.tags_read()) if hasattr(B, "tags_read") else -1, R.VERSION, beat.get("version"), format(len(held), ",")))
        if not check(len(held) >= 3000 and len(index) >= 3000, "the bank's list of companies and the filings index are readable (%s and %s names)" % (format(len(held), ","), format(len(index), ","))):
            r.kv(status="RED", failures=len(fails))
            raise SystemExit(1)
        sample = sorted(set(held[::EVERY]) | (set(NAMED) & set(held)))
        where = {}
        for t in sample:
            try:
                where[t] = RAW_PREFIX + "CIK%010d.json" % int((index.get(t) or {}).get("cik"))
            except (TypeError, ValueError):
                continue

        paid_keys = {path: [k for k, _ in listed(PAID + bulk + "/") if k.endswith("/annual.csv.gz")] for path, bulk in BULK.items()}
        paid = {path: {} for path in R.PATHS}               # path -> {(symbol, day): {column: number}}
        for path, keys in paid_keys.items():
            for key in sorted(keys):
                body = raw(key)
                if body is None:
                    continue
                for row in csv.DictReader(io.StringIO(body.decode("utf-8", "replace"), newline="")):
                    sym = row.get("symbol")
                    if sym not in where or (row.get("reportedCurrency") or "USD") != "USD":
                        continue
                    paid[path][(sym, (row.get("date") or "")[:10])] = {k: number(v) for k, v in row.items() if k in R.COLUMNS[path] and k not in R.LABELS}
        r.log("paid yearly files read: %s; rows of the sampled companies: %s" % ({p: len(k) for p, k in paid_keys.items()}, {p: len(v) for p, v in paid.items()}))

        score = defaultdict(Counter)                         # column -> counts
        single = defaultdict(lambda: defaultdict(Counter))   # column -> why ours is not the paid figure -> tag (with its sign) that IS the paid figure
        why_missed = defaultdict(Counter)                    # column -> why
        not_standing = defaultdict(Counter)                  # statement -> what its lead lines lack / what the paid rows hold
        single_all = defaultdict(Counter)                    # ... over every company-year, ours right or not
        combo = defaultdict(Counter)                         # column -> "A + B" that is the paid figure where no single tag is
        unexplained = Counter()
        head = defaultdict(Counter)                          # column -> (the tag that is the paid figure, a listed tag filed with another value)
        added = defaultdict(Counter)                         # column -> what the paid figure is: the base, the base with an addition
        not_in_yet = Counter()
        thin = []
        rules = defaultdict(Counter)
        examples = defaultdict(list)
        listed_tags = {}
        for item in B.ITEMS:
            for t in item["tags"]:
                listed_tags.setdefault(t, item["key"])
        stands, built, t0 = Counter(), 0, time.time()

        def one(t):
            body = raw(where[t])
            if body is None:
                return t, None
            try:
                return t, json.loads(body)
            except ValueError:
                return t, None

        names = sorted(where)
        with ThreadPoolExecutor(8) as pool:
            for start in range(0, len(names), 16):
                for t, facts in pool.map(one, names[start:start + 16]):
                    if facts is None:
                        continue
                    try:
                        doc, _why = B.build(facts, t, "2026-12-08T00:00:00+00:00")
                    except Exception as exc:  # noqa: BLE001
                        examples["build errors"].append("%s %s" % (t, type(exc).__name__))
                        continue
                    if not doc:
                        continue
                    built += 1
                    book = B.Book(facts)
                    usgaap = book.families["us-gaap"]
                    ours = {}
                    for path in R.PATHS:
                        rows = R.rows_from(doc, path, "annual", None, t)
                        if rows is None:
                            lacking = [k for k in R.LEAD[path] if not (doc.get("items") or {}).get(k)]
                            not_standing[path]["companies"] += 1
                            if not lacking and len(thin) < 10:
                                years = doc.get("years") or []
                                has = {k: sum(1 for cell in ((doc["items"].get(k) or {}).get("y") or []) if cell and cell[0] is not None) for k in R.LEAD[path]}
                                thin.append("%s %s: %d fiscal years %s..%s; years with a figure %s; revenue tags %s" % (
                                    t, CODE[path], len(years), years[0].get("fy") if years else None, years[-1].get("fy") if years else None, has,
                                    [x[1][:44] for x in ((doc["items"].get("revenue") or {}).get("tags") or [])][:3]))
                            not_standing[path]["no %s line at all" % " / ".join(lacking) if lacking else "the lead lines are there but not in enough years"] += 1
                            continue
                        stands[path] += 1
                        ours[path] = {row["date"]: row for row in rows}
                    days = sorted({day for path in R.PATHS for (sym, day) in paid[path] if sym == t})
                    for day in days:
                        flows, stocks = {}, {}
                        for name, node in usgaap.items():
                            units = node.get("units") if isinstance(node, dict) else None
                            if not isinstance(units, dict):
                                continue
                            for unit in ("USD", "shares", "USD/shares"):
                                if unit not in units:
                                    continue
                                tag = book.tag(name, unit)
                                got, _ = B._pick(tag, None, day, *B.YEAR)
                                if got and got[-1][1]:
                                    flows[name] = (got[-1][1], got[0][1], unit)
                                got = B._instant(tag, day)
                                if got and got[-1][1]:
                                    stocks[name] = (got[-1][1], got[0][1], unit)
                        index_of = {}
                        for kind, values in (("flow", flows), ("stock", stocks)):
                            idx = defaultdict(list)
                            for name, (last, first, unit) in values.items():
                                for v in {last, first}:
                                    if v:
                                        idx[bucket(v)].append((name, v, unit))
                            index_of[kind] = idx
                        for path in R.PATHS:
                            theirs = paid[path].get((t, day))
                            if theirs is None:
                                continue
                            mine = (ours.get(path) or {}).get(day)
                            if mine is None and path in ours:
                                near_days = [d for d in ours[path] if abs(B._o(d) - B._o(day)) <= 7]
                                mine = ours[path][near_days[0]] if near_days else None
                            if mine is None and path in ours and ours[path] and B._o(day) > B._o(max(ours[path])) + 7:
                                not_in_yet[path] += 1                  # the paid source has a year the company has not filed yet (it reads the press release)
                                continue
                            kind = "stock" if path == STOCK_PATH else "flow"
                            values = stocks if kind == "stock" else flows
                            for bare, p in theirs.items():
                                o = number((mine or {}).get(bare)) if mine else None
                                col = CODE[path] + bare                      # a name two statements share (accountsReceivables, netIncome) is two columns
                                want_unit = "USD/shares" if "eps" in bare.lower() else "shares" if bare.startswith("weightedAverage") else "USD"
                                c = score[col]
                                if mine is not None and p and o:
                                    c["both"] += 1
                                    c["both_within_1"] += 1 if near(o, p, 0.01) else 0
                                if not p and not o:
                                    c["both_zero"] += 1
                                    continue
                                if not p:
                                    c["theirs_zero"] += 1
                                    continue
                                c["theirs"] += 1
                                right = bool(o) and near(o, p, 0.01)
                                if right:
                                    c["within_1"] += 1
                                elif not o:
                                    c["ours_zero"] += 1
                                if bool(o) and near(o, p, 0.05):
                                    c["within_5"] += 1
                                if abs(p) < (0.005 if want_unit == "USD/shares" else 100000.0):
                                    continue
                                hits = set()
                                b = bucket(p)
                                for k in (b - 2, b - 1, b, b + 1, b + 2):
                                    for name, v, unit in index_of[kind].get(k, ()):
                                        if unit == want_unit and near(abs(v), abs(p), 0.004):
                                            newest_value = values[name][0]
                                            old = "" if near(abs(newest_value), abs(p), 0.004) else " (as first filed; restated since)"
                                            hits.add(("" if (v > 0) == (p > 0) else "-") + name + old)
                                for h in hits:
                                    single_all[col][h] += 1
                                if col in HEAD:
                                    line_tags = B.BY_KEY[HEAD[col]]["tags"]
                                    winners = [h.lstrip("-").split(" (")[0] for h in hits]
                                    for w in winners:
                                        if w in line_tags:
                                            for other in line_tags:
                                                if other != w and other not in winners and other in values and values[other][2] == want_unit:
                                                    head[col][(w, other)] += 1
                                if col in ADD:
                                    base_tags, addends = ADD[col]
                                    base = next((values[b_][0] for b_ in base_tags if b_ in values), None)
                                    if base:
                                        for group in addends:
                                            if all(g_.lstrip("?") in values for g_ in group):
                                                label = " + ".join(g_ if not g_.startswith("?") else "(with %s filed)" % g_[1:] for g_ in group)
                                                added[col][(label, "rows")] += 1
                                                if near(abs(base), abs(p), 0.004):
                                                    added[col][(label, "base alone")] += 1
                                                if near(abs(base) + sum(abs(values[g_][0]) for g_ in group if not g_.startswith("?")), abs(p), 0.004):
                                                    added[col][(label, "base + it")] += 1
                                if right:
                                    continue
                                c["missed"] += 1
                                cls = "no statement of ours" if mine is None else "ours empty" if not o else "ours differs"
                                why_missed[col][cls] += 1
                                if mine is None and bare in ("revenue", "netIncome", "totalAssets", "netCashProvidedByOperatingActivities"):
                                    not_standing[path]["paid rows with a %s figure" % bare] += 1
                                if hits:
                                    c["missed_and_a_tag_is_it"] += 1
                                    for h in hits:
                                        single[col][cls][h] += 1
                                    continue
                                family = FAMILIES.get(bare)
                                found = False
                                if family and bare != "otherNonCashItems":
                                    pool_ = [(n, v[0]) for n, v in values.items() if v[2] == "USD" and re.search(family, n) and abs(v[0]) < abs(p) * 1.5 and abs(v[0]) > abs(p) * 0.002][:26]
                                    for size in (2, 3):
                                        for group in combinations(pool_, size):
                                            total = sum(abs(v) for _, v in group)
                                            if near(total, abs(p), 0.004):
                                                combo[col][" + ".join(sorted(n for n, _ in group))] += 1
                                                found = True
                                        if found:
                                            break
                                if found:
                                    c["missed_and_a_sum_is_it"] += 1
                                else:
                                    unexplained[col] += 1
                                    if len(examples[col]) < 4 and not any(e.startswith(t + " ") for e in examples[col]):
                                        examples[col].append("%s %s: paid %s, ours %s" % (t, day[:4], format(round(p / 1e6, 1), ","), "-" if not o else format(round(o / 1e6, 1), ",")))
                        # per-share figures and share counts: which footing the paid source keeps (as first filed, as last filed, or on today's shares)
                        inc_row = paid["income-statement"].get((t, day))
                        place = next((n for n, y in enumerate(doc.get("years") or []) if abs(B._o(y["end"]) - B._o(day)) <= 7), None)
                        if inc_row and place is not None:
                            for key, col_ in (("eps_diluted", "epsDiluted"), ("shares_diluted", "weightedAverageShsOutDil")):
                                row_ = (doc.get("items") or {}).get(key) or {}
                                cell = (row_.get("y") or [None] * (place + 1))[place]
                                p_ = inc_row.get(col_)
                                if not cell or not p_:
                                    continue
                                first_, newest_ = cell[0], cell[2] if len(cell) == 4 else cell[0]
                                today_ = (row_.get("ya") or [None] * (place + 1))[place]
                                today_ = newest_ if today_ is None else today_
                                c = rules["%s: years where the first-filed figure and today's-shares figure differ" % col_]
                                if first_ and today_ and not near(first_, today_, 0.01):
                                    c["n"] += 1
                                    for label, value in (("= as first filed", first_), ("= as last filed", newest_), ("= on today's shares", today_)):
                                        if value and near(value, p_, 0.011):
                                            c[label] += 1
                        # rules the paid source could follow, tried on its own columns
                        inc, cf = paid["income-statement"].get((t, day)), paid["cash-flow-statement"].get((t, day))
                        if inc:
                            g = lambda k: inc.get(k) or 0                                                                 # noqa: E731
                            if g("operatingExpenses"):
                                rules["operatingExpenses: rows with a figure"]["n"] += 1
                                for label, value in (("= grossProfit - operatingIncome", g("grossProfit") - g("operatingIncome")),
                                                     ("= SG&A + R&D + otherExpenses", g("sellingGeneralAndAdministrativeExpenses") + g("researchAndDevelopmentExpenses") + g("otherExpenses")),
                                                     ("= SG&A + R&D + otherExpenses + D&A", g("sellingGeneralAndAdministrativeExpenses") + g("researchAndDevelopmentExpenses") + g("otherExpenses") + g("depreciationAndAmortization")),
                                                     ("= SG&A + R&D", g("sellingGeneralAndAdministrativeExpenses") + g("researchAndDevelopmentExpenses")),
                                                     ("= costAndExpenses - costOfRevenue", g("costAndExpenses") - g("costOfRevenue"))):
                                    if value and near(value, g("operatingExpenses"), 0.01):
                                        rules["operatingExpenses: rows with a figure"][label] += 1
                            if g("costAndExpenses"):
                                rules["costAndExpenses: rows with a figure"]["n"] += 1
                                for label, value in (("= costOfRevenue + operatingExpenses", g("costOfRevenue") + g("operatingExpenses")),
                                                     ("= revenue - operatingIncome", g("revenue") - g("operatingIncome")),
                                                     ("= revenue - incomeBeforeTax", g("revenue") - g("incomeBeforeTax"))):
                                    if value and near(value, g("costAndExpenses"), 0.01):
                                        rules["costAndExpenses: rows with a figure"][label] += 1
                            if g("ebitda") and cf:
                                rules["ebitda: rows with a figure"]["n"] += 1
                                for label, value in (("= ebit + the cash-flow statement's D&A", g("ebit") + (cf.get("depreciationAndAmortization") or 0)),
                                                     ("= ebit + the income statement's D&A", g("ebit") + g("depreciationAndAmortization")),
                                                     ("= operatingIncome + the income statement's D&A", g("operatingIncome") + g("depreciationAndAmortization"))):
                                    if value and near(value, g("ebitda"), 0.01):
                                        rules["ebitda: rows with a figure"][label] += 1
                            if g("ebit"):
                                rules["ebit: rows with a figure"]["n"] += 1
                                for label, value in (("= incomeBeforeTax + interestExpense", g("incomeBeforeTax") + g("interestExpense")),
                                                     ("= incomeBeforeTax + interestExpense - interestIncome", g("incomeBeforeTax") + g("interestExpense") - g("interestIncome")),
                                                     ("= operatingIncome", g("operatingIncome")),
                                                     ("= incomeBeforeTax - netInterestIncome", g("incomeBeforeTax") - g("netInterestIncome"))):
                                    if value and near(value, g("ebit"), 0.01):
                                        rules["ebit: rows with a figure"][label] += 1
                        bal = paid["balance-sheet-statement"].get((t, day))
                        if bal and (bal.get("totalDebt") or 0):
                            c = rules["totalDebt: rows with a figure"]
                            c["n"] += 1
                            b_ = lambda k: bal.get(k) or 0                                                                # noqa: E731
                            lease = sum(v[0] for n, v in stocks.items() if n in ("OperatingLeaseLiabilityCurrent", "OperatingLeaseLiabilityNoncurrent"))
                            whole = stocks.get("OperatingLeaseLiability")
                            lease = whole[0] if whole else lease
                            for label, value in (("= its shortTermDebt + longTermDebt", b_("shortTermDebt") + b_("longTermDebt")),
                                                 ("= its shortTermDebt + longTermDebt + capitalLeaseObligations", b_("shortTermDebt") + b_("longTermDebt") + b_("capitalLeaseObligations")),
                                                 ("has capitalLeaseObligations of its own", 1 if b_("capitalLeaseObligations") else 0)):
                                if value and (label.startswith("has") or near(value, b_("totalDebt"), 0.01)):
                                    c[label] += 1
                            if lease:
                                c["the company files operating-lease liabilities"] += 1
                                if b_("capitalLeaseObligations") and near(lease, b_("capitalLeaseObligations"), 0.02):
                                    c["its capitalLeaseObligations = the filed operating-lease liabilities"] += 1
                            ppe, rou = stocks.get("PropertyPlantAndEquipmentNet"), stocks.get("OperatingLeaseRightOfUseAsset")
                            if ppe and (bal.get("propertyPlantEquipmentNet") or 0):
                                c2 = rules["propertyPlantEquipmentNet: rows where the company files PropertyPlantAndEquipmentNet"]
                                c2["n"] += 1
                                if near(ppe[0], b_("propertyPlantEquipmentNet"), 0.01):
                                    c2["= the filed tag alone"] += 1
                                if rou:
                                    c2["the company files a right-of-use asset"] += 1
                                    if near(ppe[0] + rou[0], b_("propertyPlantEquipmentNet"), 0.01):
                                        c2["= the filed tag + the operating-lease right-of-use asset"] += 1
                        if cf and (cf.get("changeInWorkingCapital") or 0):
                            p = cf["changeInWorkingCapital"]
                            c = rules["changeInWorkingCapital: rows with a figure"]
                            c["n"] += 1
                            total_tag = flows.get("IncreaseDecreaseInOperatingCapital")
                            if total_tag and near(-total_tag[0], p, 0.01):
                                c["= minus the filed total (IncreaseDecreaseInOperatingCapital)"] += 1
                            parts = [(n, v[0]) for n, v in flows.items() if v[2] == "USD" and n.startswith("IncreaseDecreaseIn") and n != "IncreaseDecreaseInOperatingCapital" and not WC_SKIP.search(n)]
                            signed = sum((-v if WC_ASSET.search(n) else v) for n, v in parts)
                            if parts and near(signed, p, 0.01):
                                c["= every filed IncreaseDecreaseIn line, assets taken away and liabilities added"] += 1
                            four = (cf.get("accountsReceivables") or 0) + (cf.get("inventory") or 0) + (cf.get("accountsPayables") or 0) + (cf.get("otherWorkingCapital") or 0)
                            if four and near(four, p, 0.01):
                                c["= its own receivables + inventory + payables + otherWorkingCapital"] += 1
                            rest = (cf.get("netCashProvidedByOperatingActivities") or 0) - (cf.get("netIncome") or 0) - (cf.get("depreciationAndAmortization") or 0) - (
                                cf.get("deferredIncomeTax") or 0) - (cf.get("stockBasedCompensation") or 0) - (cf.get("otherNonCashItems") or 0)
                            if rest and near(rest, p, 0.01):
                                c["= its own cash from operations less income, D&A, deferred tax, stock pay and otherNonCashItems"] += 1
                            if len(parts) and len(examples["working-capital lines filed"]) < 1:
                                examples["working-capital lines filed"].append("%s %s: %s" % (t, day[:4], ", ".join("%s %s" % (n[18:], format(round(v / 1e6), ",")) for n, v in sorted(parts, key=lambda kv: -abs(kv[1]))[:9])))
                            for n, _ in parts:
                                rules["IncreaseDecreaseIn lines filed, by how many company-years"][n] += 1
        r.log("rebuilt %d of %d sampled companies in %.0f s; statements stand for: %s" % (built, len(names), time.time() - t0, dict(stands)))
        check(built >= 0.8 * len(names), "at least four in five of the sampled companies were rebuilt from their filings")
        if examples.get("build errors"):
            r.log("builder errors: %s" % examples["build errors"][:8])

        r.section("2. every paid column beside ours (fiscal years the paid yearly files hold)")
        first = [code + c for c in SHOW_FIRST for code in ("is.", "bs.", "cf.") if code + c in score]
        order = first + sorted((c for c in score if c not in first), key=lambda c: (score[c]["within_1"] / max(1, score[c]["theirs"])))
        for col in order:
            c = score[col]
            n = c["theirs"]
            if not n:
                continue
            r.log("%-40s paid has a figure %5d | of all those ours within 1%% %5.1f%% | where both have one %5.1f%% of %4d | missed %4d = %s | a filed tag is it %4d, a sum %4d, unexplained %4d" % (
                col, n, 100.0 * c["within_1"] / n, 100.0 * c["both_within_1"] / max(1, c["both"]), c["both"], c["missed"],
                ", ".join("%s %d" % kv for kv in why_missed[col].most_common()), c["missed_and_a_tag_is_it"], c["missed_and_a_sum_is_it"], unexplained[col]))

        r.section("3. where ours is not the paid figure: the filed tags that are (and the line that already lists each)")
        def bare_tag(name):
            return name.lstrip("-").split(" (")[0]

        for col in order:
            if score[col]["missed"] < 8 or not single[col]:
                continue
            r.log("%s: %d missed = %s" % (col, score[col]["missed"], dict(why_missed[col])))
            for cls in ("ours differs", "ours empty", "no statement of ours"):
                top = single[col][cls].most_common(8 if cls != "no statement of ours" else 4)
                if top:
                    r.log("    %s -> %s" % (cls, "; ".join("%s x%d%s" % (
                        name, n, (" [in %s]" % listed_tags[bare_tag(name)]) if bare_tag(name) in listed_tags else "") for name, n in top)))
        r.section("3a. the statements that do not stand")
        for path, c in not_standing.items():
            r.log("%s: %s" % (path, dict(c.most_common())))
        for line in thin:
            r.log("lead lines not in enough years: %s" % line)
        r.log("paid rows for a year the company has not filed yet (set aside, not counted as missed): %s" % dict(not_in_yet))
        r.section("3e. a line's tags against each other: which is the paid figure when two are filed with different values")
        for col, c in head.items():
            pairs = []
            for (w, o), n in c.most_common():
                back = c.get((o, w), 0)
                if n >= 3 and n >= back:
                    pairs.append("%s over %s x%d (the other way x%d)" % (w, o, n, back))
            if pairs:
                r.log("%s [%s]: %s" % (col, HEAD[col], "; ".join(pairs[:9])))
        r.section("3f. additions: where the base tag and another are both filed, what the paid figure is")
        for col, c in added.items():
            labels = sorted({k[0] for k in c}, key=lambda k: -c[(k, "rows")])
            r.log("%s (base = first of %s): %s" % (col, "/".join(x[:38] for x in ADD[col][0]), "; ".join("%s: %d rows, base alone %d, base + it %d" % (
                k, c[(k, "rows")], c[(k, "base alone")], c[(k, "base + it")]) for k in labels)))
        r.section("3b. sums of tags that are the paid figure where no single tag is")
        for col in order:
            if combo[col]:
                r.log("%s: %s" % (col, "; ".join("%s x%d" % kv for kv in combo[col].most_common(7))))
        r.section("3c. over every company-year (ours right or not): the tags that are the paid figure")
        for col in first:
            if single_all[col]:
                r.log("%s: %s" % (col, "; ".join("%s x%d" % kv for kv in single_all[col].most_common(7))))
        r.section("3d. company-years no tag and no sum explains (a few of each)")
        for col in order:
            if examples.get(col):
                r.log("%s: %s" % (col, " | ".join(examples[col])))

        r.section("4. the rules the paid source could be following, tried on its own columns")
        for title, c in rules.items():
            if title.startswith("IncreaseDecreaseIn"):
                r.log("%s: %s" % (title, "; ".join("%s x%d" % (n[18:], k) for n, k in c.most_common(28))))
                continue
            n = c["n"]
            r.log("%s %d -> %s" % (title, n, "; ".join("%s %.1f%%" % (label, 100.0 * k / max(1, n)) for label, k in c.most_common() if label != "n")))
        for line in examples.get("working-capital lines filed", []):
            r.log("an example of the working-capital lines one company files: %s" % line)

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails), companies=built)
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
