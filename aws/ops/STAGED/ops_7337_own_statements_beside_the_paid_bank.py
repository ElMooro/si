#!/usr/bin/env python3
"""ops 7337 - read only, re-runnable: every column of the paid source's three statements beside the same column
worked out from the system's own bank of SEC filings, and the door tried in this process only.

Khalid, 2026-12-07 12:56 CT: "Everything should read the new bank. We are moving away from all paid sources so we
should rely on our bank and data.html to feed all engines."

Before any engine reads a statement from the own bank (aws/shared/sec_statements through fmp_bank.statements), this
holds the two side by side on a spread of the market.  The statements are made HERE, by the repository's mapping
(aws/shared/sec_statement_rows) from the documents the bank holds, so a mapping can be judged before the bank is
rebuilt with it:

  1. the bank as it stands: the heartbeat, the companies held in full, the switch file (absent = off)
  2. every column, annual: for the company-years both hold - how often the two agree within 1 and 5 percent, how often
     ours is the same figure with the other sign, how often one side has a figure and the other writes 0
  3. the same for the newest year's quarters the paid bank holds
  4. for each paid column, the bank line (or its negative) that agrees with it most often: a mapping that is wrong or
     a line that could fill a column written as 0 shows here
  4b. for the columns engines read most, each way of working the column out that could be meant: how often it agrees
     with the paid column, overall and where our row writes 0
  5. the door, in this process only (the switch is pretended; nothing is written): the shapes engines ask - a few
     rows, many rows, quarters, a foreign filer - who answers, how fast, and a US company's figures side by side

Nothing is asked of any provider; only the bucket is read; nothing is written; no function is run; no key is read.
About one company in six is read from the own bank; the paid bank's yearly files are read whole (they are one file
a year for the whole market).  Company registration numbers and filing numbers are not printed; money is printed in
millions.
"""
from collections import Counter, defaultdict
from pathlib import Path
import csv
import gzip
import io
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-fundamentals-history" / "source"))
NAME = "ops_7337_own_statements_beside_the_paid_bank"
BUCKET = "justhodl-dashboard-live"
PAID = "data/warm/fmp-bank/"
BULK = {"income-statement": "income-statement-bulk", "balance-sheet-statement": "balance-sheet-statement-bulk", "cash-flow-statement": "cash-flow-statement-bulk"}
EVERY = 6
NAMED = ("AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "JPM", "BAC", "GS", "XOM", "COST", "WMT", "HD", "PG", "KO", "LLY", "MRK", "CAT", "NEE", "PLD", "AMT", "ORCL", "CRM",
         "AVGO", "V", "UNH", "BRK-B", "T", "DIS")
FOREIGN = ("TSM", "ASML", "NVO", "SHEL", "TM")
SHOW = ("revenue", "grossProfit", "operatingIncome", "netIncome", "epsDiluted", "ebitda", "totalAssets", "totalDebt", "cashAndCashEquivalents", "totalStockholdersEquity",
        "operatingCashFlow", "capitalExpenditure", "freeCashFlow", "commonStockRepurchased", "netDividendsPaid")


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


def money(v):
    if v is None:
        return "-"
    return ("%.2f" % v) if abs(v) < 1000 else ("%sm" % format(round(v / 1e6), ","))


class Score:
    def __init__(self):
        self.c = defaultdict(Counter)

    def add(self, field, ours, theirs):
        c = self.c[field]
        ours, theirs = ours or 0, theirs or 0
        if not ours and not theirs:
            c["both_zero"] += 1
        elif not ours:
            c["we_write_zero"] += 1
        elif not theirs:
            c["they_write_zero"] += 1
        else:
            c["both"] += 1
            if near(ours, theirs, 0.01):
                c["within_1"] += 1
            if near(ours, theirs, 0.05):
                c["within_5"] += 1
            elif near(ours, -theirs, 0.01):
                c["other_sign"] += 1

    def lines(self, columns):
        for f in columns:
            c = self.c.get(f) or Counter()
            n = c["both"]
            yield "%-42s both %5d  within 1%% %5.1f%%  within 5%% %5.1f%%  other sign %4.1f%% | ours 0, theirs a figure %5d | theirs 0, ours a figure %5d | both 0 %5d" % (
                f, n, 100.0 * c["within_1"] / n if n else 0, 100.0 * c["within_5"] / n if n else 0, 100.0 * c["other_sign"] / n if n else 0,
                c["we_write_zero"], c["they_write_zero"], c["both_zero"])


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import fh_build as B
    import sec_statements as S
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

        r.heading("ops 7337 - the own bank's statements beside the paid bank's, column by column (read only)")
        r.section("1. the bank as it stands")
        beat = json.loads(raw(S.HEARTBEAT) or b"{}")
        held = beat.get("tickers") or []
        switch = raw(S.SWITCH)
        r.log("heartbeat: made %s, version %s, %s companies in the index, %s held in full; waiting for the next run %s" % (
            beat.get("generated_at"), beat.get("version"), beat.get("companies"), format(len(held), ","), beat.get("waiting_for_the_next_run")))
        r.log("the switch file %s: %s" % (S.SWITCH, clean(switch.decode("utf-8", "replace"))[:300] if switch else "absent (off: no engine reads a statement from the own bank)"))
        r.log("the mapping judged here: sec_statement_rows %s; the bank's own: %s" % (R.VERSION, beat.get("statements")))
        if not check(len(held) >= 3000 and tuple(int(x) for x in str(beat.get("version") or "0").split(".")) >= (1, 1, 0),
                     "the bank holds %s companies in full at a version the statements can be made from" % format(len(held), ",")):
            r.kv(status="RED", failures=len(fails))
            raise SystemExit(1)
        sample = sorted(set(held[::EVERY]) | (set(NAMED) & set(held)))
        t0 = time.time()
        docs = {}
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(12) as pool:
            for t, body in zip(sample, pool.map(lambda t: raw(S.COMPANY % t), sample)):
                if body:
                    docs[t] = json.loads(body)
        r.log("read %d of the %d companies sampled (every %dth and %d named) in %.0f s" % (len(docs), len(sample), EVERY, len(NAMED), time.time() - t0))
        versions = Counter(d.get("version") for d in docs.values())
        r.log("their documents' versions: %s" % dict(versions))

        ours = {path: {} for path in S.PATHS}             # path -> axis -> {(symbol, date): row}
        stands, reasons = Counter(), Counter()
        for path in S.PATHS:
            for axis, period in (("y", "annual"), ("q", "quarter")):
                kept = ours[path].setdefault(axis, {})
                for t, doc in docs.items():
                    rows = R.rows_from(doc, path, period, None, t)
                    if rows is None:
                        if axis == "y":
                            reasons[path] += 1
                        continue
                    if axis == "y":
                        stands[path] += 1
                    for row in rows:
                        kept[(t, row["date"])] = row
        for path in S.PATHS:
            r.log("%-26s the own bank stands in for %d of %d sampled companies (%.1f%%); %d fall to the paid bank" % (
                path, stands[path], len(docs), 100.0 * stands[path] / max(1, len(docs)), reasons[path]))

        paid_keys = {path: listed(PAID + bulk + "/") for path, bulk in BULK.items()}
        for path, keys in paid_keys.items():
            years = sorted({k.split("/")[-2] for k, _ in keys if k.endswith(".csv.gz")})
            kinds = Counter(k.split("/")[-1] for k, _ in keys)
            r.log("paid bank, %s: %d files, %.0f MB; years %s..%s; kinds %s" % (path, len(keys), sum(s for _, s in keys) / 1e6, years[0] if years else None, years[-1] if years else None, dict(kinds)))

        def paid_rows(path, wanted):
            """{(symbol, date): {column: number}} from the paid bank's files whose name is among `wanted`, sampled companies, US dollars."""
            out, files, labels = {}, 0, {}
            for key, _ in sorted(paid_keys[path]):
                if key.split("/")[-1] not in wanted:
                    continue
                body = raw(key)
                if body is None:
                    continue
                files += 1
                for row in csv.DictReader(io.StringIO(body.decode("utf-8", "replace"), newline="")):
                    sym = row.get("symbol")
                    if sym not in docs or (row.get("reportedCurrency") or "USD") != "USD":
                        continue
                    day = (row.get("date") or "")[:10]
                    out[(sym, day)] = {k: number(v) for k, v in row.items() if k in R.COLUMNS[path] and k not in R.LABELS}
                    labels[(sym, day)] = (str(row.get("fiscalYear") or ""), str(row.get("period") or ""))
            return out, files, labels

        def beside(axis, wanted, title):
            r.section(title)
            mapping = {}
            for path in S.PATHS:
                theirs, files, labels = paid_rows(path, wanted)
                score, pairs, label_same = Score(), 0, 0
                mine = ours[path][axis]
                by_symbol = defaultdict(list)
                for (sym, day) in mine:
                    by_symbol[sym].append(day)
                for (sym, day), row in theirs.items():
                    got = mine.get((sym, day))
                    if got is None:                                    # the period end a few days apart (a 52-53 week year told two ways)
                        close = [d for d in by_symbol.get(sym, ()) if abs((_o(d) - _o(day))) <= 7]
                        got = mine.get((sym, close[0])) if len(close) == 1 else None
                    if got is None:
                        continue
                    pairs += 1
                    if (got["fiscalYear"], got["period"]) == labels[(sym, day)]:
                        label_same += 1
                    for f, v in row.items():
                        score.add(f, got.get(f), v)
                    mapping[(path, sym, day)] = (got, row)
                r.log("**%s** - %d paid files read, %d paid rows for the sampled companies, %d matched to a row of ours; fiscal year and period named alike in %d (%.1f%%)" % (
                    path, files, len(theirs), pairs, label_same, 100.0 * label_same / max(1, pairs)))
                newest_theirs = {}
                for (sym, day) in theirs:
                    newest_theirs[sym] = max(day, newest_theirs.get(sym, ""))
                ahead = Counter()
                behind = []
                for sym, day in newest_theirs.items():
                    if sym not in by_symbol:
                        ahead["the own bank does not stand in"] += 1
                        continue
                    last = max(by_symbol[sym])
                    gap = _o(last) - _o(day)
                    ahead["the same newest period" if abs(gap) <= 7 else "ours is newer" if gap > 0 else "ours is OLDER"] += 1
                    if gap < -7:
                        behind.append("%s %s<%s" % (sym, last, day))
                r.log("   newest period held, company by company: %s%s" % (dict(ahead), ("; older, e.g. " + ", ".join(sorted(behind)[:14])) if behind else ""))
                for line in score.lines(R.COLUMNS[path][len(R.LABELS):]):
                    r.log(line)
            return mapping

        def _o(day):
            from datetime import date
            y, m, d = (int(x) for x in day.split("-"))
            return date(y, m, d).toordinal()

        annual = beside("y", {"annual.csv.gz"}, "2. every column, by fiscal year")
        newest = max((k.split("/")[-2] for keys in paid_keys.values() for k, _ in keys if re.fullmatch(r"Q[1-4]\.csv\.gz", k.split("/")[-1])), default=None)
        quarter_names = {"Q%d.csv.gz" % q for q in (1, 2, 3, 4)}
        if newest:
            for path in S.PATHS:
                paid_keys[path] = [(k, s) for k, s in paid_keys[path] if k.split("/")[-1] == "annual.csv.gz" or k.split("/")[-2] in (newest, str(int(newest) - 1))]
            beside("q", quarter_names, "3. every column, by quarter (the paid bank's files for %s and %s)" % (int(newest) - 1, newest))
        else:
            r.section("3. every column, by quarter")
            r.log("the paid bank keeps no quarter files under these folders")

        r.section("4. which bank line agrees with each paid column most often")
        keys = [i["key"] for i in B.ITEMS] + ["gross_profit", "liabilities", "total_debt"]
        keys = list(dict.fromkeys(keys))
        columns = {t: {k: R._column(d, k, "y") for k in keys} for t, d in docs.items()}
        place = {t: {y["end"]: n for n, y in enumerate(d.get("years") or [])} for t, d in docs.items()}
        best = defaultdict(Counter)
        seen = Counter()
        for (path, sym, day), (got, row) in annual.items():
            i = place[sym].get(got["date"])
            if i is None:
                continue
            values = [(k, col[i]) for k, col in columns[sym].items() if col and i < len(col) and col[i]]
            for f, v in row.items():
                if not v:
                    continue
                seen[(path, f)] += 1
                for k, mine in values:
                    if near(mine, v, 0.01):
                        best[(path, f)][k] += 1
                    elif near(-mine, v, 0.01):
                        best[(path, f)]["-" + k] += 1
        for path in S.PATHS:
            r.log("**%s**" % path)
            for f in R.COLUMNS[path][len(R.LABELS):]:
                n = seen[(path, f)]
                top = best[(path, f)].most_common(3)
                r.log("%-42s paid has a figure in %5d | %s" % (f, n, "; ".join("%s %.1f%%" % (k, 100.0 * c / n) for k, c in top) if n and top else "no bank line agrees"))

        r.section("4b. the ways a column could be worked out")

        def z(v):
            return 0 if v is None else v

        def plus(first, *more):                       # the first line must be filed; the others count as 0 when not
            return lambda L: None if L(first.lstrip("-")) is None else sum((-1 if k.startswith("-") else 1) * z(L(k.lstrip("-"))) for k in (first,) + more)

        def any_of(*keys):                            # at least one filed
            return lambda L: None if all(L(k.lstrip("-")) is None for k in keys) else sum((-1 if k.startswith("-") else 1) * z(L(k.lstrip("-"))) for k in keys)

        FORMULAS = {
            ("income-statement", "operatingIncome"): [("operating_income", plus("operating_income")), ("pretax_income", plus("pretax_income")),
                                                       ("pretax + interest_expense", plus("pretax_income", "interest_expense")),
                                                       ("pretax + interest_expense - interest_income", plus("pretax_income", "interest_expense", "-interest_income")),
                                                       ("revenue - costs_and_expenses", lambda L: None if L("revenue") is None or L("costs_and_expenses") is None else L("revenue") - L("costs_and_expenses")),
                                                       ("gross_profit - operating_expenses", lambda L: None if L("gross_profit") is None or L("operating_expenses") is None else L("gross_profit") - L("operating_expenses"))],
            ("income-statement", "ebit"): [("operating_income", plus("operating_income")), ("pretax_income", plus("pretax_income")), ("pretax + interest_expense", plus("pretax_income", "interest_expense")),
                                           ("pretax + interest_expense - interest_income", plus("pretax_income", "interest_expense", "-interest_income")),
                                           ("net_income + income_tax + interest_expense", plus("net_income", "income_tax", "interest_expense"))],
            ("income-statement", "ebitda"): [("operating_income + depreciation", plus("operating_income", "depreciation")), ("pretax + depreciation", plus("pretax_income", "depreciation")),
                                             ("pretax + interest_expense + depreciation", plus("pretax_income", "interest_expense", "depreciation")),
                                             ("pretax + interest_expense - interest_income + depreciation", plus("pretax_income", "interest_expense", "-interest_income", "depreciation")),
                                             ("net_income + income_tax + interest_expense + depreciation", plus("net_income", "income_tax", "interest_expense", "depreciation"))],
            ("income-statement", "grossProfit"): [("gross_profit", plus("gross_profit")), ("revenue", plus("revenue")),
                                                  ("revenue - costs_and_expenses", lambda L: None if L("revenue") is None or L("costs_and_expenses") is None else L("revenue") - L("costs_and_expenses")),
                                                  ("revenue - interest_expense", lambda L: None if L("revenue") is None or L("interest_expense") is None else L("revenue") - L("interest_expense")),
                                                  ("operating_income + operating_expenses", lambda L: None if L("operating_income") is None or L("operating_expenses") is None else L("operating_income") + L("operating_expenses")),
                                                  ("operating_income + sga + research", lambda L: None if L("operating_income") is None or (L("selling_general_admin") is None and L("research") is None) else L("operating_income") + z(L("selling_general_admin")) + z(L("research")))],
            ("income-statement", "costOfRevenue"): [("cost_of_revenue", plus("cost_of_revenue")), ("costs_and_expenses", plus("costs_and_expenses")),
                                                    ("costs_and_expenses - operating_expenses", lambda L: None if L("costs_and_expenses") is None or L("operating_expenses") is None else L("costs_and_expenses") - L("operating_expenses")),
                                                    ("costs_and_expenses - sga - research", lambda L: None if L("costs_and_expenses") is None or (L("selling_general_admin") is None and L("research") is None) else L("costs_and_expenses") - z(L("selling_general_admin")) - z(L("research"))),
                                                    ("interest_expense", plus("interest_expense")),
                                                    ("revenue - operating_income - sga - research", lambda L: None if L("revenue") is None or L("operating_income") is None or (L("selling_general_admin") is None and L("research") is None) else L("revenue") - L("operating_income") - z(L("selling_general_admin")) - z(L("research")))],
            ("income-statement", "operatingExpenses"): [("operating_expenses", plus("operating_expenses")),
                                                        ("gross_profit - operating_income", lambda L: None if L("gross_profit") is None or L("operating_income") is None else L("gross_profit") - L("operating_income")),
                                                        ("research + sga", any_of("research", "selling_general_admin")), ("research + sga + depreciation", any_of("research", "selling_general_admin", "depreciation")),
                                                        ("costs_and_expenses - cost_of_revenue", lambda L: None if L("costs_and_expenses") is None or L("cost_of_revenue") is None else L("costs_and_expenses") - L("cost_of_revenue")),
                                                        ("costs_and_expenses", plus("costs_and_expenses"))],
            ("income-statement", "costAndExpenses"): [("costs_and_expenses", plus("costs_and_expenses")),
                                                      ("revenue - operating_income", lambda L: None if L("revenue") is None or L("operating_income") is None else L("revenue") - L("operating_income")),
                                                      ("cost_of_revenue + operating_expenses", lambda L: None if L("cost_of_revenue") is None or L("operating_expenses") is None else L("cost_of_revenue") + L("operating_expenses")),
                                                      ("revenue - pretax", lambda L: None if L("revenue") is None or L("pretax_income") is None else L("revenue") - L("pretax_income"))],
            ("income-statement", "sellingGeneralAndAdministrativeExpenses"): [("selling_general_admin", plus("selling_general_admin")), ("general_admin + selling_marketing", any_of("general_admin", "selling_marketing")),
                                                                              ("general_admin", plus("general_admin"))],
            ("income-statement", "nonOperatingIncomeExcludingInterest"): [("pretax - operating - interest_income + interest_expense", lambda L: None if L("pretax_income") is None or L("operating_income") is None else L("pretax_income") - L("operating_income") - z(L("interest_income")) + z(L("interest_expense"))),
                                                                         ("operating - pretax + interest_income - interest_expense", lambda L: None if L("pretax_income") is None or L("operating_income") is None else L("operating_income") - L("pretax_income") + z(L("interest_income")) - z(L("interest_expense"))),
                                                                         ("operating - pretax", lambda L: None if L("pretax_income") is None or L("operating_income") is None else L("operating_income") - L("pretax_income")),
                                                                         ("operating - pretax - interest_expense", lambda L: None if L("pretax_income") is None or L("operating_income") is None else L("operating_income") - L("pretax_income") - z(L("interest_expense")))],
            ("income-statement", "netInterestIncome"): [("interest_income - interest_expense", any_of("interest_income", "-interest_expense")), ("-interest_expense", plus("-interest_expense")),
                                                        ("interest_income", plus("interest_income"))],
            ("income-statement", "revenue"): [("revenue", plus("revenue")), ("revenue + interest_expense", plus("revenue", "interest_expense"))],
            ("balance-sheet-statement", "totalDebt"): [("debt_current + short_borrowings + debt_long", any_of("debt_current", "short_borrowings", "debt_long")),
                                                       ("... + operating leases", any_of("debt_current", "short_borrowings", "debt_long", "lease_current", "lease_long")),
                                                       ("... + finance leases", any_of("debt_current", "short_borrowings", "debt_long", "finance_lease_current", "finance_lease_long")),
                                                       ("... + all leases", any_of("debt_current", "short_borrowings", "debt_long", "lease_current", "lease_long", "finance_lease_current", "finance_lease_long")),
                                                       ("the bank's total_debt", plus("total_debt")), ("debt_long + debt_current", any_of("debt_current", "debt_long")), ("debt_long", plus("debt_long"))],
            ("balance-sheet-statement", "shortTermDebt"): [("debt_current + short_borrowings", any_of("debt_current", "short_borrowings")), ("debt_current", plus("debt_current")), ("short_borrowings", plus("short_borrowings")),
                                                           ("... + operating lease current", any_of("debt_current", "short_borrowings", "lease_current")),
                                                           ("... + both leases current", any_of("debt_current", "short_borrowings", "lease_current", "finance_lease_current"))],
            ("balance-sheet-statement", "longTermDebt"): [("debt_long", plus("debt_long")), ("debt_long + operating lease long", any_of("debt_long", "lease_long")),
                                                          ("debt_long + finance lease long", any_of("debt_long", "finance_lease_long")), ("debt_long + both leases long", any_of("debt_long", "lease_long", "finance_lease_long"))],
            ("balance-sheet-statement", "totalCurrentAssets"): [("current_assets", plus("current_assets")),
                                                                ("cash + sti + receivables + other_receivables + inventory + prepaids + other_current", any_of("cash", "short_term_investments", "receivables", "other_receivables", "inventory", "prepaids", "other_current_assets")),
                                                                ("cash + sti + receivables + inventory", any_of("cash", "short_term_investments", "receivables", "inventory")), ("cash + sti", any_of("cash", "short_term_investments"))],
            ("balance-sheet-statement", "cashAndShortTermInvestments"): [("cash + short_term_investments", any_of("cash", "short_term_investments")), ("cash", plus("cash")), ("cash_at_end", plus("cash_at_end")),
                                                                         ("cash_at_end + short_term_investments", any_of("cash_at_end", "short_term_investments"))],
            ("balance-sheet-statement", "cashAndCashEquivalents"): [("cash", plus("cash")), ("cash_at_end", plus("cash_at_end"))],
            ("balance-sheet-statement", "totalNonCurrentAssets"): [("noncurrent_assets (filed)", plus("noncurrent_assets")),
                                                                   ("assets - current_assets", lambda L: None if L("assets") is None or L("current_assets") is None else L("assets") - L("current_assets"))],
            ("balance-sheet-statement", "totalNonCurrentLiabilities"): [("noncurrent_liabilities (filed)", plus("noncurrent_liabilities")),
                                                                        ("liabilities - current_liabilities", lambda L: None if L("liabilities") is None or L("current_liabilities") is None else L("liabilities") - L("current_liabilities"))],
            ("balance-sheet-statement", "totalEquity"): [("equity_total", plus("equity_total")), ("equity + minority_interest", plus("equity", "minority_interest")), ("equity", plus("equity"))],
            ("balance-sheet-statement", "netReceivables"): [("receivables + other_receivables", any_of("receivables", "other_receivables")), ("receivables", plus("receivables"))],
            ("balance-sheet-statement", "totalPayables"): [("payables", plus("payables")), ("payables + tax_payables", any_of("payables", "tax_payables")), ("payables + accrued_liabilities", any_of("payables", "accrued_liabilities"))],
            ("cash-flow-statement", "capitalExpenditure"): [("-capex", plus("-capex")), ("investing_cash_flow", plus("investing_cash_flow"))],
            ("cash-flow-statement", "commonStockRepurchased"): [("-buybacks", plus("-buybacks"))],
            ("cash-flow-statement", "changeInWorkingCapital"): [("ocf - net - d&a - sbc - deferred tax", lambda L: None if L("operating_cash_flow") is None or L("net_income") is None else L("operating_cash_flow") - L("net_income") - z(L("depreciation")) - z(L("stock_compensation")) - z(L("deferred_tax"))),
                                                                ("-receivables - inventory + payables", any_of("-change_receivables", "-change_inventory", "change_payables"))],
            ("cash-flow-statement", "netDebtIssuance"): [("debt_issued - debt_repaid + short_debt_net", any_of("debt_issued", "-debt_repaid", "short_debt_net")), ("debt_issued - debt_repaid", any_of("debt_issued", "-debt_repaid"))],
            ("cash-flow-statement", "netStockIssuance"): [("stock_issued - buybacks", any_of("stock_issued", "-buybacks")), ("-buybacks", plus("-buybacks"))],
        }
        tried = {k: [[0, 0, 0, 0] for _ in v] for k, v in FORMULAS.items()}          # [defined, within 1%, defined where ours writes 0, within 1% there]
        seen_f = Counter()
        for (path, sym, day), (got, row) in annual.items():
            i = place[sym].get(got["date"])
            if i is None:
                continue
            cols = columns[sym]

            def L(key, cols=cols, i=i):
                col = cols.get(key)
                return col[i] if col and i < len(col) else None
            for (fpath, f), ways in FORMULAS.items():
                if fpath != path or not row.get(f):
                    continue
                seen_f[(fpath, f)] += 1
                zero = not got.get(f)
                for n, (label, fn) in enumerate(ways):
                    try:
                        v = fn(L)
                    except Exception:  # noqa: BLE001
                        v = None
                    if v is None or v is True:
                        continue
                    ok = near(v, row[f], 0.01) if v else False
                    tried[(fpath, f)][n][0] += 1
                    tried[(fpath, f)][n][1] += 1 if ok else 0
                    if zero:
                        tried[(fpath, f)][n][2] += 1
                        tried[(fpath, f)][n][3] += 1 if ok else 0
        for (fpath, f), ways in FORMULAS.items():
            n = seen_f[(fpath, f)]
            r.log("**%s** (%s; the paid column has a figure in %d company-years)" % (f, fpath, n))
            for (label, _), (d, ok, d0, ok0) in zip(ways, tried[(fpath, f)]):
                r.log("   %-64s can be worked out in %5d, agrees in %5d (%5.1f%% of those, %5.1f%% of all) | where our row writes 0: %4d, agrees %4d" % (
                    label, d, ok, 100.0 * ok / d if d else 0, 100.0 * ok / n if n else 0, d0, ok0))

        r.section("5. the door, in this process only")
        import fmp_bank
        import fmp_bankfirst
        real_small = fmp_bank._own_small
        real_wjson = fmp_bank._wjson

        def with_statements(key):                          # a document from before the bank kept statements: made here, in this process, by the same mapping
            doc = real_wjson(key)
            if isinstance(doc, dict) and str(key).startswith(S.ROOT + "t/") and "statements" not in doc:
                doc = dict(doc, statements=R.block(doc))
            return doc
        fmp_bank._wjson = with_statements

        def pretend(key):                                  # the switch reads "first" for this process alone: nothing is written anywhere
            return json.dumps({"statements": "first"}).encode() if key == S.SWITCH else real_small(key)

        def answers(path, qs, on):
            fmp_bank._own_small = pretend if on else real_small
            S.forget()
            fmp_bank.reset_last_answer()
            t0 = time.time()
            rows = fmp_bank.try_bank(path, qs)
            key = str(fmp_bank.last_answer().get("key") or "")
            who = "the own bank" if key.startswith(S.ROOT) else "the paid bank" if rows else "nobody (the provider)"
            return rows, who, (time.time() - t0) * 1000

        try:
            check(S.mode("justhodl-any", real_small) == "off" if not switch else True, "as the bucket stands the switch is %s" % ("off for every engine" if not switch else "set (see 1)"))
            S.forget()
            shapes = (("income-statement", "symbol=AAPL&limit=5"), ("income-statement", "symbol=AAPL&period=annual&limit=40"), ("balance-sheet-statement", "symbol=MSFT&period=quarter&limit=8"),
                      ("cash-flow-statement", "symbol=JPM&limit=3"), ("income-statement", "symbol=NVDA&period=quarter&limit=20"), ("cash-flow-statement", "symbol=COST&period=FY&limit=10"),
                      ("income-statement", "symbol=BRK.B&limit=4"), ("balance-sheet-statement", "symbol=BRK-B&limit=4"))
            for path, qs in shapes:
                off, who_off, ms_off = answers(path, qs, False)
                on, who_on, ms_on = answers(path, qs, True)
                r.log("%-26s %-40s switch off: %s rows from %s (%.0f ms) | switch on: %s rows from %s (%.0f ms)" % (
                    path, qs, len(off) if off else 0, who_off, ms_off, len(on) if on else 0, who_on, ms_on))
                if on and who_on == "the own bank":
                    check(tuple(on[0]) == R.COLUMNS[path] and "cik" not in on[0], "%s %s: the own bank's rows carry the paid source's columns in its order, and no registration number" % (path, qs))
            for sym in FOREIGN:
                on, who_on, ms_on = answers("income-statement", "symbol=%s&limit=3" % sym, True)
                check(who_on != "the own bank", "a foreign filer (%s) is not answered by the own bank: %s rows from %s (%.0f ms)" % (sym, len(on) if on else 0, who_on, ms_on))
            for sym in ("AAPL", "JPM", "COST"):
                for path in S.PATHS:
                    off, who_off, _ = answers(path, "symbol=%s&limit=2" % sym, False)
                    on, who_on, _ = answers(path, "symbol=%s&limit=2" % sym, True)
                    if not off or not on:
                        r.log("%s %s: off %s, on %s" % (sym, path, who_off, who_on))
                        continue
                    a, b = on[0], off[0]
                    shown = [f for f in SHOW if f in a]
                    r.log("%s %s, newest year - ours %s (%s) | paid %s (%s)" % (sym, path, a.get("date"), a.get("fiscalYear"), b.get("date"), b.get("fiscalYear")))
                    r.log("   " + "; ".join("%s %s | %s" % (f, money(a.get(f)), money(number(b.get(f)))) for f in shown))
            t0, n, hit = time.time(), 0, 0
            for sym in list(docs)[:120]:
                for path in S.PATHS:
                    rows, who, _ = answers(path, "symbol=%s&limit=5" % sym, True)
                    n += 1
                    hit += 1 if who == "the own bank" else 0
            r.log("120 companies x 3 statements with the switch on: %d of %d answered by the own bank, %.0f ms a request" % (hit, n, 1000 * (time.time() - t0) / max(1, n)))
            r.log("the bank reader's counters: %s" % {k: v for k, v in fmp_bank.STATS.items() if v})
            check(fmp_bank.STATS.get("own_bank_errors", 0) == 0, "no error inside the own bank's reader")
            check(callable(getattr(fmp_bankfirst, "_own", None)), "the bank-first door knows the own bank's answers apart")
        finally:
            fmp_bank._own_small = real_small
            fmp_bank._wjson = real_wjson
            S.forget()
        after = raw(S.SWITCH)
        check(after == switch, "the switch file is as it was: %s" % ("absent" if after is None else "unchanged"))

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails), companies=len(docs))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
