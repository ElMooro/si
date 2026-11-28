"""Deploy gate for the Damodaran bank (2026-11-28): justhodl-damodaran, justhodl-eva-spread reading its premium and
its industries, justhodl-gf-value discounting at the industry cost of capital, and cost-of-capital.html.

Khalid, 2026-11-27: "add whatever my system needs" (after fifty sites were weighed: his data was the one no engine
read, while the EVA engine carried a fixed 5.50% premium under his name).
Khalid, 2026-11-28: "2- your call just implement what you think is best 3- replace its flat 9% with the industry cost
of capital now in the warehouse." (bank 1.1.0 with his company list, EVA 1.3.0 with a rule for betas no cost of
equity can be built on, GF Value 1.1.0.)
"""
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BANK = ROOT / "aws/lambdas/justhodl-damodaran"
EVA = ROOT / "aws/lambdas/justhodl-eva-spread"
GFV = ROOT / "aws/lambdas/justhodl-gf-value"


def _run(path):
    out = subprocess.run([sys.executable, str(path)], capture_output=True, text=True, timeout=900, cwd=str(ROOT))
    assert out.returncode == 0, (out.stdout[-1500:], out.stderr[-800:])
    return out.stdout


# What the live bucket's policy lets anyone read (statement PublicReadMergedV1, as read by ops 7011 on 2026-11-28).
# "*" runs across slashes: every key ending .json or .html is public wherever it is kept.
PUBLIC_READ = ["*.html", "*.json", "_health/*", "ai-prediction.json", "analytics/*", "archive/*", "bot/*", "cot/*", "crypto-intel.json", "data/*", "divergence/*", "edgar-insiders/*",
               "edge-data.json", "equity-critique/*", "equity-prewarm/*", "equity-research-history/*", "equity-research/*", "etf-flows/*", "flow-data.json", "health.html", "intel/*",
               "intelligence-report.json", "investor-debate/*", "khalid/*", "learning/*", "macro/*", "morning-brief.json", "opportunities/*", "options-flow.json", "portfolio/*", "regime/*",
               "repo-data.json", "reports/*", "risk/*", "screener/*", "secretary/*", "sentiment/*", "stock/*", "tools/*", "valuations.json"]


def _served_to_anyone(key):
    import fnmatch
    return any(fnmatch.fnmatchcase(key, p) for p in PUBLIC_READ)


def test_the_three_engine_suites_pass():
    assert "22 tests passed" in _run(BANK / "tests/run_tests.py")
    assert "8 tests passed" in _run(EVA / "tests/run_tests.py")
    assert "5 tests passed" in _run(GFV / "tests/run_tests.py")


def test_the_bank_runs_once_a_day_and_starts_nothing():
    cfg = json.loads((BANK / "config.json").read_text())
    sched = cfg["eventbridge_scheduler"]
    m = re.fullmatch(r"cron\((\d+) (\d+) \* \* \? \*\)", sched["cron"])
    assert m and sched["timezone"] == "UTC" and sched["schedule_name"] == "justhodl-damodaran-daily", "one fixed minute of one fixed hour, every day"
    assert (int(m.group(2)), int(m.group(1))) == (23, 17), "after his working day and before the EVA engine's 00:45 UTC run"
    assert cfg["timeout"] == 600 and cfg["memory"] == 512 and int(cfg["env"]["BUDGET_SECONDS"]) < cfg["timeout"] - 120, "a run stops asking well before the function's limit"
    entry = [s for s in json.loads((ROOT / "config/schedule-manifest.json").read_text())["schedules"] if s["name"] == "justhodl-damodaran-daily"]
    assert len(entry) == 1 and entry[0]["expr"] == sched["cron"] and entry[0]["state"] == "ENABLED" and entry[0]["targets"][0]["arn"].endswith(":function:justhodl-damodaran")
    src = (BANK / "source/lambda_function.py").read_text() + (BANK / "source/dam_core.py").read_text()
    for word in ('client("lambda")', "client('lambda')", "put_events", ".invoke(", "sns", "sqs", "events.amazonaws"):
        assert word not in src, "the bank starts no engine and publishes no event: %s" % word
    assert "@" not in src, "no address is written into the bank; its requests name the site"
    assert re.search(r'UA = "Mozilla/5\.0 \(compatible; JustHodl\.AI research data bank; \+https://justhodl\.ai\)"', src)
    hosts = set(re.findall(r"https?://([a-z0-9.-]+)", src))
    assert hosts <= {"pages.stern.nyu.edu", "justhodl.ai", "schemas.openxmlformats.org"}, "the bank calls his site and no other: %s" % sorted(hosts)


def test_his_files_are_kept_where_the_site_does_not_serve_them():
    cfg = json.loads((BANK / "config.json").read_text())["env"]
    src = (BANK / "source/lambda_function.py").read_text()
    assert cfg["RAW_PREFIX"] == "damodaran/raw/" and not cfg["RAW_PREFIX"].startswith("data/"), "his spreadsheets are kept whole, outside what the site serves"
    assert cfg["OUT_PREFIX"] == "data/warm/damodaran/" and cfg["PREMIUM_KEY"] == "data/equity-risk-premium.json"
    for name, default in (("RAW_PREFIX", "damodaran/raw/"), ("OUT_PREFIX", "data/warm/damodaran/"), ("PREMIUM_KEY", "data/equity-risk-premium.json"),
                          ("COUNTRY_KEY", "data/country-risk-premiums.json"), ("INDUSTRY_KEY", "data/industry-benchmarks.json")):
        assert '%s = os.environ.get("%s", "%s")' % (name, name, default) in src, "%s is a literal in the handler's own module, with the same default as its config" % name
        assert cfg[name] == default
    assert '"%s_superseded/%s.%s" % (RAW_PREFIX, name, stamp(' in src and "s3.copy_object(" in src, "a file he replaces is kept before the new one is written"
    assert "delete_object" not in src, "nothing in the bank is ever erased"
    assert src.index("s3.copy_object(") < src.index('s3.put_object(Bucket=bucket, Key=RAW_PREFIX + name'), "the copy comes first"


def test_every_document_names_him_and_carries_his_caution():
    core = (BANK / "source/dam_core.py").read_text()
    src = (BANK / "source/lambda_function.py").read_text()
    assert 'SOURCE = "Aswath Damodaran, Damodaran Online (NYU Stern)"' in core and "ATTRIBUTION = " in core and "not a " in core and "real-time source for valuing one company" in core
    assert src.count('"attribution": C.ATTRIBUTION') == 5, "the premium, the countries, the industries, every table, and the company list"
    assert 'HEADLINE = "sustainable_payout"' in core, "the measure his page states first, over the ten-year Treasury rate"
    assert (BANK / "source/xlrd/__init__.py").exists() and (BANK / "source/xlrd-2.0.1.dist-info/LICENSE").exists(), "the old Excel format is read with the xlrd the fleet already carries, with its licence"


def test_the_eva_engine_reads_the_premium_from_the_warehouse_and_says_so():
    bank = (BANK / "source/lambda_function.py").read_text()
    eva = (EVA / "source/lambda_function.py").read_text()
    key = re.search(r'PREMIUM_KEY = os\.environ\.get\("PREMIUM_KEY", "([^"]+)"\)', bank).group(1)
    assert 'ERP_KEY = "%s"' % key in eva, "the engine reads the key the bank writes"
    assert 'VERSION = "1.3.0"' in eva and "set_premium(premium_from_bank())" in eva and "erp_pct=None" in eva and 'erp_pct = _ERP["pct"]' in eva
    assert "ERP_MAX_AGE_DAYS = 75" in eva and "not 1.0 <= pct <= 12.0" in eva, "a stale or impossible figure is not used"
    assert '"equity_risk_premium_pct": _ERP["pct"]' in eva and '"erp_fixed": bool(_ERP.get("fixed"))' in eva and '"source_erp": premium_words()' in eva
    assert "(hardcoded)" not in eva and "Damodaran 2026 implied equity risk premium" not in eva, "no fixed figure carries his name any more"
    assert "us.get(\"premium_pct\")" in eva and '"premium_pct": head["pct"] if head else None' in bank, "the field the engine reads is the field the bank writes"
    page = (ROOT / "eva.html").read_text()
    assert 'id="erp-source"' in page and "/cost-of-capital.html" in page


def test_the_desk_page_reads_only_what_the_bank_publishes():
    bank = (BANK / "source/lambda_function.py").read_text()
    js = (ROOT / "jh-cost-of-capital.js").read_text()
    page = (ROOT / "cost-of-capital.html").read_text()
    for name in ("PREMIUM_KEY", "COUNTRY_KEY", "INDUSTRY_KEY"):
        key = re.search(r'%s = os\.environ\.get\("%s", "([^"]+)"\)' % (name, name), bank).group(1)
        assert 'get("%s")' % key in js, key
    assert "get(t.key)" in js and '"%stables/%s.json" % (OUT_PREFIX, tid)' in bank, "a table is fetched by the key the bank lists for it"
    assert "/jh-cost-of-capital.js?v=" in page and "JHCostOfCapital.mount(window)" in page
    for field in ("premium_pct", "a_month_before", "a_year_before", "tbond_pct", "expected_return_pct", "measures", "months_his_file_skips", "premiums_worked_here",
                  "mature_market_premium", "us_premium", "frontier", "benchmarks", "regions", "tables"):
        assert field in js and field in bank + (BANK / "source/dam_core.py").read_text(), field


def test_his_company_list_is_read_for_us_listings_only_and_kept_off_the_site():
    cfg = json.loads((BANK / "config.json").read_text())["env"]
    src = (BANK / "source/lambda_function.py").read_text()
    core = (BANK / "source/dam_core.py").read_text()
    assert 'VERSION = "1.2.0"' in core
    assert 'COMPANY_KEY = os.environ.get("COMPANY_KEY", "damodaran/derived/company-industry-us.json.gz")' in src and cfg["COMPANY_KEY"] == "damodaran/derived/company-industry-us.json.gz"
    assert not _served_to_anyone(cfg["COMPANY_KEY"]) and not _served_to_anyone(cfg["RAW_PREFIX"] + "indname.xls"), "which company he places where is his list: the engines read it, the bucket hands it to no one else"
    assert _served_to_anyone("damodaran/derived/company-industry-us.json") and _served_to_anyone("private/x.json") and _served_to_anyone(cfg["PREMIUM_KEY"]), \
        "a .json name is public whatever its prefix (ops 7010 found the map's first name answered from outside)"
    assert 's3.put_object(Bucket=bucket, Key=COMPANY_KEY, Body=gzip.compress(body, mtime=0), ContentType="application/gzip", CacheControl="no-store")' in src, "written by its own name, so the engine manifest knows who writes it"
    assert 'if group == "company" and COMPANY_KEY not in ((derived.get(group) or {}).get("documents") or {}):' in src, "a map never written where it is kept now is written on the next run"
    assert 'EXTRA = {"indname.xls": C.SITE + "pc/datasets/indname.xls"}' in src, "his company list is asked for by its own address on his site"
    assert 'US_EXCHANGES = ("NYSE", "NasdaqGS", "NasdaqGM", "NasdaqCM", "NYSEAM", "NYSEArca", "BATS")' in core, "a ticker alone is not a company: COP in Frankfurt and ALL in Sydney are other listings (ops 7008)"
    assert "set_aside_two_industries" in core and "on_other_exchanges" in core and "industries_not_in_the_table" in src
    for page in ("cost-of-capital.html", "eva.html", "gf-value.html", "jh-cost-of-capital.js"):
        assert "damodaran/derived" not in (ROOT / page).read_text(), "%s does not ask for the company list" % page


def test_both_engines_read_his_industries_through_the_same_code_from_the_warehouse():
    a, b = (EVA / "source/dam_industry.py").read_text(), (GFV / "source/dam_industry.py").read_text()
    assert a == b, "one reader, carried by each engine (a shared file would redeploy the whole fleet)"
    bank = (BANK / "source/lambda_function.py").read_text()
    assert 'BENCH_KEY = "%s"' % re.search(r'INDUSTRY_KEY = os\.environ\.get\("INDUSTRY_KEY", "([^"]+)"\)', bank).group(1) in a
    assert 'MAP_KEY = "%s"' % re.search(r'COMPANY_KEY = os\.environ\.get\("COMPANY_KEY", "([^"]+)"\)', bank).group(1) in a
    assert 'MARKET = "Total Market"' in a and not re.search(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", a), "no address is written into the reader"
    for word in ("urllib", "requests", "http://", "https://"):
        assert word not in a, "the reader asks the warehouse and nothing else: %s" % word


def test_a_beta_no_cost_of_equity_can_be_built_on_is_replaced_and_the_output_says_so():
    eva = (EVA / "source/lambda_function.py").read_text()
    assert "BETA_LOW, BETA_HIGH = 0.2, 3.0" in eva and "import dam_industry as _ind" in eva
    order = [eva.index(x) for x in ('return own, "own", industry', 'return round(b, 3), "industry", industry', 'return b, "sector peers", industry', 'return 1.0, "market", industry')]
    assert order == sorted(order), "the company's own, then his industry's, then its sector peers', then 1.0"
    assert eva.count("beta_for(symbol, sector, own_beta)") == 2 and eva.count("beta_note(wacc_comp, own_beta, beta_source, his_industry)") == 2, "both passes: the fifty and the whole market"
    assert '_INDUSTRIES["obj"] = _ind.Industries.load(' in eva and '"beta_rule":' in eva and '"betas": beta_counts(valid)' in eva
    assert 'replaced.sort(key=lambda x: -(x.get("market_cap_usd") or 0))' in eva, "the companies whose beta was set aside are listed largest first"
    page = (ROOT / "eva.html").read_text()
    assert 'id="beta-rule"' in page and 'id="betas"' in page and "function betasHTML(" in page
    for field in ("n_replaced", "replaced", "counts", "usable_from", "usable_to", "industry_table_as_of", "beta_rule"):
        assert field in page and field in eva, field


def test_gf_value_discounts_at_the_industry_cost_of_capital_and_keeps_the_flat_rate_only_as_a_fallback():
    gfv = (GFV / "source/lambda_function.py").read_text()
    assert 'VERSION = "1.2.0"' in gfv and "WACC_DEFAULT = 0.09" in gfv and "RATE_LOW, RATE_HIGH = 0.03, 0.20" in gfv and "import dam_industry as _ind" in gfv
    order = [gfv.index(x) for x in ('if ind.is_financial(symbol):', 'ind.figure(industry, "cost_of_equity", RATE_LOW, RATE_HIGH)', 'return round(r, 4), "industry equity", industry',
                                    'ind.figure(industry, "cost_of_capital", RATE_LOW, RATE_HIGH)', 'ind.market("cost_of_capital", RATE_LOW, RATE_HIGH)', 'return WACC_DEFAULT, "fixed", None')]
    assert order == sorted(order), "a financial company's cost of equity, then the industry's cost of capital, then the whole market's, then the flat rate"
    assert "rate, rate_source, industry = discount_rate(symbol)" in gfv and '_INDUSTRIES["obj"] = _ind.Industries.load(s3, S3_BUCKET)' in gfv
    assert '"discounting": discounting_summary(' in gfv, "the run says how many companies got which rate"
    assert "@" not in gfv
    page = (ROOT / "gf-value.html").read_text()
    assert 'id="disc_note"' in page and 'data-col="rate"' in page and 'data-col="industry"' in page and "discounted at 9% WACC" not in page
    for field in ("discounting", "discount_source", "industry_table_as_of", "dcf_meta"):
        assert field in page and field in gfv, field


def test_a_company_his_list_calls_financial_is_discounted_at_the_cost_of_equity():
    """Khalid, 2026-11-28: "I trust your call ... Do whats best". His own practice: a financial service company is
    valued on its equity (its debt is raw material). Which companies those are is read from his list, not decided here."""
    core = (BANK / "source/dam_core.py").read_text()
    bank = (BANK / "source/lambda_function.py").read_text()
    reader = (GFV / "source/dam_industry.py").read_text()
    gfv = (GFV / "source/lambda_function.py").read_text()
    assert 'FINANCIAL_SECTOR = r"financials?"' in core and 're.search(r"primary sector", c, re.I)' in core and "re.fullmatch(FINANCIAL_SECTOR, sector.get(k, \"\"), re.I)" in core, \
        "the Primary Sector column of his list says which companies are financial"
    assert '"financial": t["financial"]' in bank and '"n_financial": len(t["financial"])' in bank and '"sectors": t["sectors"]' in bank, "the private map carries them by ticker"
    assert 'self.financial = set((companies or {}).get("financial") or [])' in reader and "def is_financial(self, ticker):" in reader and "return any(k in self.financial for k in spellings(ticker))" in reader
    assert '"cost_of_equity"' in core and "cost_of_equity" in gfv, "the bank's industry table carries his cost of equity, and the engine reads it"
    assert '"financial_companies_he_lists"' in gfv and "Financials sector at its industry's cost of equity" in gfv
    page = (ROOT / "gf-value.html").read_text()
    assert 'm.discount_source==="industry equity"' in page and 'data-rate-kind="equity"' in page and "financial companies at their industry's cost of equity" in page and "function discNote(x){" in page


def test_the_eva_page_keeps_to_the_width_of_a_phone():
    page = (ROOT / "eva.html").read_text()
    assert "@media(max-width:920px){.cardw,.super{overflow-x:auto;" in page and ".two>div{min-width:0}" in page, "each table scrolls inside its own card on a narrow screen"
