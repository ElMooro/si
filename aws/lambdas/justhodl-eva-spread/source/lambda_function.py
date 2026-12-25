"""
justhodl-eva-spread -- Pro Pack v3 #10 - Economic Value Added (EVA) Spread

═══════════════════════════════════════════════════════════════════════════════
INSTITUTIONAL ENGINE
────────────────────
Stern Stewart's flagship metric, the way hedge funds use it (Bennett Stewart
2002 enhancements). Identifies true economic value creators vs. accounting-
profitable but economically-destructive companies.

Per Bennett Stewart's research, EVA correlates with stock returns ~50% better
than EPS. This is the single most important compounder identifier in the
institutional toolkit.

CORE FORMULA
────────────
   EVA            = NOPAT - (WACC * Invested Capital)
   EVA Spread     = ROIC - WACC                          (cross-sectional rank)
   EVA Margin     = EVA / Revenue                        (scale-normalized)
   EVA Momentum   = (EVA_t - EVA_t-1) / IC_t-1           (Bennett Stewart preferred)
   MVA            = MarketCap - InvestedCapital          (cumulative market verdict)

WACC COMPUTATION (CAPM + IG spread)
────────────────────────────────────
   Ke (cost of equity)  = Rf + Beta * ERP
                          Rf  = FRED DGS10 (US 10Y Treasury)
                          ERP = the implied premium the warehouse holds (justhodl-damodaran:
                                Aswath Damodaran's start-of-month figure, trailing 12 months with
                                sustainable payout, over the 10Y Treasury); 5.50% fixed only when
                                the warehouse has none newer than 75 days, and the output says so
   Kd (cost of debt)    = Rf + IG_credit_spread
                          IG  = FRED BAMLC0A4CBBB (BBB IG OAS)
   E/V, D/V             = MarketCap / (MarketCap + Total Debt)
   T (tax shield)       = effectiveTaxRateTTM (FMP)
   WACC                 = E/V * Ke + D/V * Kd * (1 - T)

ROIC SOURCE
───────────
   Use FMP /stable/key-metrics-ttm returnOnInvestedCapitalTTM (validated in #8)

UNIVERSE
────────
   STATIC_TOP50_SPX (consistency with #4 StarMine / #7 Predictability / #8 Smart Beta).
   Deterministic, FMP-quota-friendly, allows cross-engine compounder fusion.

REGIME CLASSIFICATION
─────────────────────
   CREATING_VALUE_BROAD     : >=70% of universe has EVA Spread > 0
   MIXED                    : 40-70% positive EVA Spread
   DESTROYING_VALUE_BROAD   : <40% positive EVA Spread

SUPER COMPOUNDER FILTER (cross-engine — flagged in output for fusion w/ #7 #8)
────────────────────────────────────────────────────────────────────────────────
   EVA Spread > 5%  AND  ROIC > 20%  AND  EVA Momentum > 0  =  flag

OUTPUT
──────
   s3://justhodl-dashboard-live/data/eva-spread.json
   Schedule: daily 00:45 UTC (after Smart Beta 00:15)

v1.1.0 (2026-10-26, bank fusion wave 2)
───────────────────────────────────────
   The TTM inputs (market cap, price, beta, ROIC, invested capital, EV, effective
   tax, revenue/share) come from the factor book (FMP bulks at the bank close,
   labelled `source`), the 3-year EVA series from the dated FMP statement bulks
   (`fmp_bank.statements`, labelled `history_source`); live FMP stays the
   fallback for a name the banks lack.  The STATIC_TOP50_SPX universe_state keeps
   its cross-engine meaning; a labelled `market` block asks the same EVA question
   of every US common stock >= $2B from the book (bank-only; EVA momentum for the
   top names by spread).  Formulas, WACC inputs and thresholds are unchanged.

═══════════════════════════════════════════════════════════════════════════════
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import os
import statistics
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

import boto3
import dam_industry as _ind
try:
    import _fred_shim  # noqa: F401
except Exception:
    pass
try:  # v1.1.0: the factor book (aws/shared/bank_enrich) - TTM facts + the whole-market candidate list, projection reads only
    import bank_enrich as _book
except Exception:  # noqa: BLE001
    _book = None
try:  # the FMP statement bulks (aws/shared/fmp_bank) - the 3-year EVA series without a live call
    import fmp_bank as _bank
except Exception:  # noqa: BLE001
    _bank = None

VERSION = "1.3.1"
MARKET_MIN_MCAP_USD = 2_000_000_000
MARKET_CANDIDATES = int(os.environ.get("EVA_MARKET_CANDIDATES", "1500"))
MARKET_MOMENTUM_TOP = int(os.environ.get("EVA_MARKET_MOMENTUM_TOP", "60"))
BOOK_FIELDS = ["mcap", "price", "beta", "roic", "invested_capital", "ev", "effective_tax_rate", "revenue_per_share", "sector",
               "altman_z", "piotroski", "pt_upside_pct", "composite_quality"]

FMP_BASE = "https://financialmodelingprep.com/stable"
FMP_KEY = os.environ.get("FMP_KEY", "")
FRED_BASE = "https://api.stlouisfed.org/fred/series/observations"
FRED_KEY = os.environ.get("FRED_KEY", "")
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
S3_KEY = "data/eva-spread.json"

FMP_SLEEP_SEC = 0.4
HTTP_TIMEOUT = 25
HISTORY_YEARS = 3   # for EVA Momentum
ERP_PCT = 5.50      # the fixed premium every run used until v1.2.0; now only when the warehouse holds no fresh figure
ERP_KEY = "data/equity-risk-premium.json"   # justhodl-damodaran: his implied premium at the start of each month
ERP_MAX_AGE_DAYS = 75                       # a monthly figure: two missed months and the fixed premium is used, and said
_ERP = {"pct": ERP_PCT, "as_of": None, "fixed": True, "measure": None, "age_days": None}
DEFAULT_IG_SPREAD_PCT = 1.50  # fallback if FRED BAMLC0A4CBBB call fails

# Same universe as starmine + predictability + smart-beta for cross-engine fusion.
STATIC_TOP50_SPX = [
    ("AAPL", "Technology"), ("MSFT", "Technology"), ("NVDA", "Technology"),
    ("GOOGL", "Communication Services"), ("GOOG", "Communication Services"),
    ("AMZN", "Consumer Cyclical"), ("META", "Communication Services"),
    ("BRK-B", "Financial Services"), ("LLY", "Healthcare"),
    ("AVGO", "Technology"), ("TSLA", "Consumer Cyclical"),
    ("JPM", "Financial Services"), ("WMT", "Consumer Defensive"),
    ("V", "Financial Services"), ("UNH", "Healthcare"),
    ("XOM", "Energy"), ("MA", "Financial Services"),
    ("ORCL", "Technology"), ("COST", "Consumer Defensive"),
    ("PG", "Consumer Defensive"), ("JNJ", "Healthcare"),
    ("HD", "Consumer Cyclical"), ("NFLX", "Communication Services"),
    ("BAC", "Financial Services"), ("CVX", "Energy"),
    ("ABBV", "Healthcare"), ("CRM", "Technology"),
    ("KO", "Consumer Defensive"), ("AMD", "Technology"),
    ("WFC", "Financial Services"), ("MRK", "Healthcare"),
    ("CSCO", "Technology"), ("ADBE", "Technology"),
    ("PEP", "Consumer Defensive"), ("LIN", "Basic Materials"),
    ("TMO", "Healthcare"), ("ACN", "Technology"),
    ("MCD", "Consumer Cyclical"), ("ABT", "Healthcare"),
    ("CMCSA", "Communication Services"), ("INTU", "Technology"),
    ("IBM", "Technology"), ("DHR", "Healthcare"),
    ("TXN", "Technology"), ("PM", "Consumer Defensive"),
    ("DIS", "Communication Services"), ("CAT", "Industrials"),
    ("VZ", "Communication Services"), ("PFE", "Healthcare"),
    ("QCOM", "Technology"),
]


# ---------- HTTP ----------
def http_json(url, retries=4):
    backoffs = [5, 15, 30, 60]
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": "JustHodl-EVA/1.0"})
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and i < retries:
                time.sleep(backoffs[min(i, len(backoffs) - 1)])
                continue
            print(f"http_json err {e.code}: {url[:90]}")
            return None
        except Exception as e:
            if i < retries:
                time.sleep(backoffs[min(i, len(backoffs) - 1)])
                continue
            print(f"http_json fail: {e}")
            return None
    return None


# ---------- FRED ----------
def fred_latest(series_id):
    """Most recent observation for a FRED series."""
    if not FRED_KEY:
        return None
    url = (f"{FRED_BASE}?series_id={series_id}&api_key={FRED_KEY}"
           f"&file_type=json&sort_order=desc&limit=10")
    d = http_json(url)
    if not d:
        return None
    for obs in d.get("observations", []):
        if obs.get("value") not in (".", None, ""):
            try:
                return float(obs["value"])
            except (ValueError, TypeError):
                continue
    return None


# ---------- FMP ----------
def fmp_quote(symbol):
    url = f"{FMP_BASE}/quote?symbol={symbol}&apikey={FMP_KEY}"
    d = http_json(url)
    return d[0] if isinstance(d, list) and d else {}


def fmp_profile(symbol):
    url = f"{FMP_BASE}/profile?symbol={symbol}&apikey={FMP_KEY}"
    d = http_json(url)
    return d[0] if isinstance(d, list) and d else {}


def fmp_key_metrics_ttm(symbol):
    url = f"{FMP_BASE}/key-metrics-ttm?symbol={symbol}&apikey={FMP_KEY}"
    d = http_json(url)
    return d[0] if isinstance(d, list) and d else {}


def fmp_ratios_ttm(symbol):
    url = f"{FMP_BASE}/ratios-ttm?symbol={symbol}&apikey={FMP_KEY}"
    d = http_json(url)
    return d[0] if isinstance(d, list) and d else {}


def fmp_income_statement(symbol, years=HISTORY_YEARS):
    url = (f"{FMP_BASE}/income-statement?symbol={symbol}"
           f"&period=annual&limit={years}&apikey={FMP_KEY}")
    d = http_json(url)
    return d if isinstance(d, list) else []


def fmp_key_metrics_annual(symbol, years=HISTORY_YEARS):
    url = (f"{FMP_BASE}/key-metrics?symbol={symbol}"
           f"&period=annual&limit={years}&apikey={FMP_KEY}")
    d = http_json(url)
    return d if isinstance(d, list) else []


# ---------- factor book / FMP bank ----------
def book_ok():
    try:
        return _book is not None and _book.available()
    except Exception:  # noqa: BLE001
        return False


def facts_from_row(row):
    """The factor-book matrix row in the four live-call shapes analyze_ticker reads (quote, profile, key-metrics-ttm,
    ratios-ttm), or None when the row lacks the EVA core (ROIC / invested capital / market cap)."""
    if not row or row.get("mcap") is None or row.get("roic") is None or row.get("invested_capital") is None:
        return None
    q = {"marketCap": row.get("mcap"), "price": row.get("price")}
    prof = {"beta": row.get("beta")}
    km = {"returnOnInvestedCapitalTTM": row.get("roic"), "investedCapitalTTM": row.get("invested_capital"),
          "enterpriseValueTTM": row.get("ev")}
    ratios = {"effectiveTaxRateTTM": row.get("effective_tax_rate"), "revenuePerShareTTM": row.get("revenue_per_share")}
    return q, prof, km, ratios


def book_facts(symbol):
    if not book_ok():
        return None, None
    try:
        row = _book.lookup(symbol, BOOK_FIELDS)
    except Exception:  # noqa: BLE001
        return None, None
    return facts_from_row(row), row


def bank_annual(path, symbol, years=HISTORY_YEARS):
    """Annual statement rows from the FMP bank (bank-only, no key), newest first; None when unbanked."""
    if _bank is None:
        return None
    try:
        rows = _bank.statements(path, symbol, period="annual", limit=years)
    except Exception:  # noqa: BLE001
        return None
    return rows if isinstance(rows, list) and rows else None


def bank_context_from_row(row):
    if not row:
        return None
    return {"altman_z": row.get("altman_z"), "piotroski": row.get("piotroski"), "pt_upside_pct": row.get("pt_upside_pct"),
            "composite_quality": row.get("composite_quality"), "as_of": (_book.as_of() if book_ok() else None), "source": "factor-book"}


# ---------- Stats ----------
def safe_float(x):
    try:
        if x is None or x == "":
            return None
        return float(x)
    except (ValueError, TypeError):
        return None


def percentile_rank(values, sample):
    """Percentile of sample within values (0..100)."""
    if sample is None or not values:
        return None
    cleaned = [v for v in values if v is not None]
    if not cleaned:
        return None
    n_below = sum(1 for v in cleaned if v < sample)
    n_equal = sum(1 for v in cleaned if v == sample)
    return round(100.0 * (n_below + 0.5 * n_equal) / len(cleaned), 1)


# ---------- the beta ----------
# A beta is the company's own when it is one a cost of equity can be built on. Outside 0.2 to 3 it is an accident of
# the window it was measured over (a spin-off's first weeks, an oil major in a year the market ran on something
# else): FDXF's -7.34 gave a cost of capital of -25.7% and the top of the ranking. Then, in order: the beta of the
# company's industry in Damodaran's table (his own company list says which industry); the median usable beta of its
# sector among the companies of this run; 1.0. The output says which, for every company.
BETA_LOW, BETA_HIGH = 0.2, 3.0
BETA_LIST = 400            # the companies whose beta was set aside that the document lists, largest first
_INDUSTRIES = {"obj": None}
_SECTOR_BETA = {}


SECOND_CLASS = {"GOOG": "GOOGL", "FOX": "FOXA", "NWS": "NWSA", "BRK-A": "BRK-B"}
BALANCE_SHEET_INDUSTRIES = ("bank", "insurance", "reinsurance", "brokerage")
MIN_CAPITAL_TO_VALUE = 0.01      # invested capital under 1% of the company's value: the return on it is a ratio of nothing
MAX_ROIC = 2.0                   # 200% a year either way


def one_per_company(pairs):
    """Without the second share class of a company that is in the list already."""
    held = {p[0] for p in pairs}
    return [p for p in pairs if SECOND_CLASS.get(p[0]) not in held]


def not_comparable(industry, roic, invested_capital, market_cap):
    """Why a company's return on invested capital cannot be set against others', or None.  The measure is made for
    companies without deposits or policy money, and says nothing when there is next to no capital."""
    if str(industry or "").lower().startswith(BALANCE_SHEET_INDUSTRIES):
        return "a bank, insurer or broker: return on invested capital does not fit its balance sheet"
    if market_cap and invested_capital < MIN_CAPITAL_TO_VALUE * market_cap:
        return "invested capital is under 1% of the company's value"
    if abs(roic) > MAX_ROIC:
        return "a return above 200% either way: the invested capital figure is not one to compare with"
    return None


def usable(beta):
    return beta is not None and BETA_LOW <= beta <= BETA_HIGH


def beta_for(symbol, sector, own):
    """(the beta to use, where it came from, the company's industry in his list or None)."""
    ind = _INDUSTRIES["obj"]
    industry = ind.industry_of(symbol) if ind is not None else None
    if usable(own):
        return own, "own", industry
    if industry:
        b = ind.figure(industry, "beta", BETA_LOW, BETA_HIGH)
        if b is not None:
            return round(b, 3), "industry", industry
    b = _SECTOR_BETA.get(sector)
    if b is not None:
        return b, "sector peers", industry
    return 1.0, "market", industry


def sector_betas(rows):
    """{sector: median usable beta} over the companies of a run."""
    by = {}
    for r in rows:
        b = safe_float(r.get("beta"))
        if usable(b) and r.get("sector"):
            by.setdefault(r["sector"], []).append(b)
    return {k: round(statistics.median(v), 3) for k, v in by.items() if len(v) >= 5}


def beta_note(comp, own, source, industry):
    if isinstance(comp, dict):
        comp.update(beta_own=own, beta_source=source, industry=industry)
    return comp


# ---------- the equity risk premium ----------
def premium_from_bank(s3=None, today=None):
    """The implied equity risk premium the warehouse holds (justhodl-damodaran reads Aswath Damodaran's monthly file):
    {"pct", "as_of", "measure", "age_days", "fixed": False}, or None when the document is missing, older than
    ERP_MAX_AGE_DAYS, or not a premium (outside 1% to 12%). It is the premium over the ten-year Treasury rate, which
    is the risk-free rate this engine uses."""
    try:
        doc = json.loads((s3 or boto3.client("s3")).get_object(Bucket=S3_BUCKET, Key=ERP_KEY)["Body"].read())
        us = doc.get("us") or {}
        pct, as_of = us.get("premium_pct"), str(us.get("as_of") or "")
        day = datetime.strptime(as_of[:10], "%Y-%m-%d").date()
        age = ((today or datetime.now(timezone.utc).date()) - day).days
        if isinstance(pct, bool) or not isinstance(pct, (int, float)) or not 1.0 <= pct <= 12.0 or not 0 <= age <= ERP_MAX_AGE_DAYS:
            return None
        return {"pct": round(float(pct), 2), "as_of": as_of[:10], "measure": us.get("measure"), "age_days": age, "fixed": False}
    except Exception:  # noqa: BLE001 - no document, an unreadable one: the fixed premium, and the output says so
        return None


def set_premium(found):
    """The premium every cost of equity in this run is built on: the warehouse's, else the fixed one."""
    _ERP.clear()
    _ERP.update(found or {"pct": ERP_PCT, "as_of": None, "fixed": True, "measure": None, "age_days": None})
    return _ERP


def premium_words():
    if _ERP.get("fixed"):
        return "fixed %.2f%% (the warehouse held no implied premium newer than %d days)" % (_ERP["pct"], ERP_MAX_AGE_DAYS)
    return "Damodaran implied ERP at the start of %s, trailing 12 months with sustainable payout (data/equity-risk-premium.json)" % _ERP["as_of"][:7]


# ---------- WACC ----------
def compute_wacc(market_cap, total_debt, beta, eff_tax,
                  rf_pct, ig_spread_pct, erp_pct=None):
    """Returns (wacc_pct, components_dict) or (None, components)."""
    if erp_pct is None:
        erp_pct = _ERP["pct"]
    components = {
        "risk_free_pct": rf_pct,
        "erp_pct": erp_pct,
        "ig_spread_pct": ig_spread_pct,
        "beta": beta,
        "effective_tax_rate": eff_tax,
        "market_cap_usd": market_cap,
        "total_debt_usd": total_debt,
    }
    if not market_cap or market_cap <= 0:
        return None, components
    if beta is None:
        beta = 1.0  # market beta default
    if eff_tax is None or eff_tax < 0 or eff_tax > 1:
        eff_tax = 0.21  # statutory US corporate
    # Cost of equity (CAPM)
    ke = rf_pct + beta * erp_pct
    # Cost of debt (Rf + IG spread)
    kd = rf_pct + ig_spread_pct
    # Weights
    if total_debt is None or total_debt < 0:
        total_debt = 0.0
    v = market_cap + total_debt
    we = market_cap / v
    wd = total_debt / v
    wacc = we * ke + wd * kd * (1 - eff_tax)
    components.update({
        "cost_of_equity_pct": round(ke, 3),
        "cost_of_debt_pct": round(kd, 3),
        "weight_equity": round(we, 4),
        "weight_debt": round(wd, 4),
    })
    return round(wacc, 3), components


# ---------- EVA ----------
def compute_eva_history(symbol, wacc_pct, bank_only=False, source_out=None):
    """3y annual income + key metrics (FMP bank first, live FMP as the fallback), EVA per year, return trend."""
    inc = bank_annual("income-statement", symbol)
    km_hist = bank_annual("key-metrics", symbol)
    if inc and km_hist:
        if source_out is not None:
            source_out["history_source"] = "fmp-bank statements"
    elif bank_only:
        if source_out is not None:
            source_out["history_source"] = "unbanked (bank-only pass)"
        return None
    else:
        inc = fmp_income_statement(symbol)
        time.sleep(FMP_SLEEP_SEC)
        km_hist = fmp_key_metrics_annual(symbol)
        time.sleep(FMP_SLEEP_SEC)
        if source_out is not None:
            source_out["history_source"] = "fmp live" if (inc and km_hist) else "unavailable"
    if not inc or not km_hist:
        return None
    # Index both by year
    inc_by_year = {}
    for row in inc:
        y = (row.get("date") or "")[:4]
        if y:
            inc_by_year[y] = row
    km_by_year = {}
    for row in km_hist:
        y = (row.get("date") or "")[:4]
        if y:
            km_by_year[y] = row
    years = sorted(set(inc_by_year) & set(km_by_year), reverse=False)
    if len(years) < 2:
        return None
    series = []
    for y in years:
        r_inc = inc_by_year[y]
        r_km = km_by_year[y]
        op_income = safe_float(r_inc.get("operatingIncome"))
        tax_rate = safe_float(r_inc.get("effectiveTaxRate")) or 0.21
        ic = safe_float(r_km.get("investedCapital"))
        revenue = safe_float(r_inc.get("revenue"))
        if op_income is None or ic is None or ic <= 0:
            continue
        nopat = op_income * (1 - tax_rate)
        eva = nopat - (wacc_pct / 100.0) * ic
        series.append({
            "year": y,
            "revenue": revenue,
            "nopat": round(nopat, 0),
            "invested_capital": round(ic, 0),
            "eva": round(eva, 0),
        })
    return series if len(series) >= 2 else None


def compute_eva_momentum(series):
    """EVA Momentum = (EVA_t - EVA_t-1) / IC_t-1, expressed as percent."""
    if not series or len(series) < 2:
        return None
    latest = series[-1]
    prior = series[-2]
    if not prior.get("invested_capital") or prior["invested_capital"] <= 0:
        return None
    delta = latest["eva"] - prior["eva"]
    return round(100.0 * delta / prior["invested_capital"], 2)


# ---------- Per-ticker analysis ----------
def analyze_ticker(symbol, sector, rf_pct, ig_spread_pct, bank_only=False, row=None):
    """One name's EVA read.  `row` = its factor-book matrix row when the caller already holds it (the market pass);
    bank_only = never fall back to live FMP (the whole-market pass pays no live call)."""
    labels = {}
    facts = facts_from_row(row) if row is not None else None
    if facts is None and row is None:
        facts, row = book_facts(symbol)
    if facts:
        q, prof, km, ratios = facts
        labels["source"] = "factor-book (bank close)"
    elif bank_only:
        return {"ticker": symbol, "sector": sector, "ok": False, "reason": "not in the factor book (bank-only pass)", "source": None}
    else:
        q = fmp_quote(symbol)
        time.sleep(FMP_SLEEP_SEC)
        prof = fmp_profile(symbol)
        time.sleep(FMP_SLEEP_SEC)
        km = fmp_key_metrics_ttm(symbol)
        time.sleep(FMP_SLEEP_SEC)
        ratios = fmp_ratios_ttm(symbol)
        time.sleep(FMP_SLEEP_SEC)
        labels["source"] = "fmp live" if (q or km) else "unavailable"

    market_cap = safe_float(q.get("marketCap"))
    price = safe_float(q.get("price"))
    own_beta = safe_float(prof.get("beta"))
    beta, beta_source, his_industry = beta_for(symbol, sector, own_beta)
    eff_tax = safe_float(ratios.get("effectiveTaxRateTTM"))
    roic_ttm = safe_float(km.get("returnOnInvestedCapitalTTM"))  # decimal
    invested_capital = safe_float(km.get("investedCapitalTTM"))
    total_debt = safe_float(km.get("netDebtToEBITDATTM"))  # placeholder check
    # Better: get total debt from key-metrics-ttm enterpriseValue - market_cap + cash
    ev = safe_float(km.get("enterpriseValueTTM"))
    if ev is not None and market_cap is not None:
        total_debt = max(0.0, ev - market_cap)
    revenue_per_share = safe_float(ratios.get("revenuePerShareTTM"))

    if (roic_ttm is None or invested_capital is None or
            invested_capital <= 0 or market_cap is None):
        return {"ticker": symbol, "sector": sector, "ok": False,
                "reason": "missing core fields (roic/ic/mcap)", "source": labels.get("source")}
    why_not = not_comparable(his_industry or (row or {}).get("industry"), roic_ttm, invested_capital, market_cap)
    if why_not:
        return {"ticker": symbol, "sector": sector, "ok": False, "reason": why_not, "source": labels.get("source")}

    wacc_pct, wacc_comp = compute_wacc(
        market_cap, total_debt, beta, eff_tax, rf_pct, ig_spread_pct)
    beta_note(wacc_comp, own_beta, beta_source, his_industry)
    if wacc_pct is None:
        return {"ticker": symbol, "sector": sector, "ok": False,
                "reason": "wacc calc failed", "source": labels.get("source")}

    roic_pct = roic_ttm * 100.0
    eva_spread_pct = round(roic_pct - wacc_pct, 3)
    eva_usd = round((eva_spread_pct / 100.0) * invested_capital, 0)
    mva = round(market_cap - invested_capital, 0)

    # EVA history & momentum
    eva_series = compute_eva_history(symbol, wacc_pct, bank_only=bank_only, source_out=labels)
    eva_momentum_pct = compute_eva_momentum(eva_series) if eva_series else None

    # EVA Margin
    latest_revenue = (eva_series[-1].get("revenue")
                      if eva_series else None)
    eva_margin_pct = None
    if latest_revenue and latest_revenue > 0:
        eva_margin_pct = round(100.0 * eva_usd / latest_revenue, 2)

    return {
        "ticker": symbol,
        "sector": sector,
        "ok": True,
        "price_usd": price,
        "market_cap_usd": market_cap,
        "invested_capital_usd": invested_capital,
        "total_debt_usd": total_debt,
        "roic_ttm_pct": round(roic_pct, 3),
        "wacc_pct": wacc_pct,
        "eva_spread_pct": eva_spread_pct,
        "eva_usd": eva_usd,
        "eva_margin_pct": eva_margin_pct,
        "eva_momentum_pct": eva_momentum_pct,
        "mva_usd": mva,
        "mva_multiple": (round(market_cap / invested_capital, 2)
                          if invested_capital else None),
        "wacc_components": wacc_comp,
        "eva_history": eva_series,
        "value_creator": eva_spread_pct > 0,
        "super_compounder": (eva_spread_pct > 5 and roic_pct > 20 and
                             (eva_momentum_pct or 0) > 0),
        "source": labels.get("source"),
        "history_source": labels.get("history_source"),
        "bank_context": bank_context_from_row(row) if row else None,
    }


# ---------- whole-market pass (factor book, bank-only) ----------
def market_pass(rf_pct, ig_spread_pct):
    """The same EVA question asked of every US common stock >= $2B the factor book holds with ROIC + invested capital:
    EVA spread for all, EVA momentum (bank statement history) for the top MARKET_MOMENTUM_TOP by spread.  Bank-only -
    no live call - and labelled; {} when the book is absent."""
    if not book_ok():
        return {"available": False, "reason": "factor book unavailable"}
    try:
        rows = _book.screen(lambda r: (r.get("mcap") or 0) >= MARKET_MIN_MCAP_USD and not r.get("is_adr")
                            and r.get("roic") is not None and (r.get("invested_capital") or 0) > 0,
                            fields=BOOK_FIELDS)
    except Exception as e:  # noqa: BLE001
        return {"available": False, "reason": "factor book screen failed: %s" % str(e)[:80]}
    rows.sort(key=lambda r: -(r.get("mcap") or 0))
    rows = rows[:MARKET_CANDIDATES]
    _SECTOR_BETA.clear()
    _SECTOR_BETA.update(sector_betas(rows))
    results = []
    for r in rows:
        try:
            # spread only here (no history): momentum is computed below for the top names
            res = _eva_spread_only(r["symbol"], r.get("sector"), rf_pct, ig_spread_pct, r)
        except Exception as e:  # noqa: BLE001
            res = {"ticker": r.get("symbol"), "sector": r.get("sector"), "ok": False, "reason": "exception: %s" % str(e)[:80]}
        results.append(res)
    valid = [x for x in results if x.get("ok")]
    valid.sort(key=lambda x: -x["eva_spread_pct"])
    for x in valid[:MARKET_MOMENTUM_TOP]:
        series = compute_eva_history(x["ticker"], x["wacc_pct"], bank_only=True, source_out=x)
        x["eva_momentum_pct"] = compute_eva_momentum(series) if series else None
        x["eva_history"] = series
        rev = series[-1].get("revenue") if series else None
        x["eva_margin_pct"] = round(100.0 * x["eva_usd"] / rev, 2) if rev and rev > 0 else None
        x["super_compounder"] = bool(x["eva_spread_pct"] > 5 and x["roic_ttm_pct"] > 20 and (x["eva_momentum_pct"] or 0) > 0)
    n_valid = len(valid)
    n_creators = sum(1 for x in valid if x.get("value_creator"))
    spreads = [x["eva_spread_pct"] for x in valid]
    slim = lambda x: {k: x.get(k) for k in ("ticker", "sector", "market_cap_usd", "roic_ttm_pct", "wacc_pct", "eva_spread_pct", "eva_usd",
                                             "eva_momentum_pct", "eva_margin_pct", "mva_usd", "mva_multiple", "super_compounder", "history_source", "bank_context")}
    return {
        "available": True,
        "universe_basis": "factor book: US common stocks >= $2B with TTM ROIC + invested capital (cap %d, bank-only reads; not ADRs)" % MARKET_CANDIDATES,
        "book_as_of": _book.as_of(),
        "momentum_scope": "EVA momentum + margin computed for the top %d names by EVA spread (FMP bank statement history); null elsewhere" % MARKET_MOMENTUM_TOP,
        "n_candidates": len(rows),
        "n_valid": n_valid,
        "n_value_creators": n_creators,
        "n_value_destroyers": n_valid - n_creators,
        "pct_value_creators": round(100.0 * n_creators / n_valid, 1) if n_valid else None,
        "regime": classify_universe(results),
        "n_super_compounders": sum(1 for x in valid if x.get("super_compounder")),
        "betas": beta_counts(valid),
        "medians": {"eva_spread_pct": round(statistics.median(spreads), 2) if spreads else None,
                    "roic_pct": round(statistics.median([x["roic_ttm_pct"] for x in valid]), 2) if valid else None,
                    "wacc_pct": round(statistics.median([x["wacc_pct"] for x in valid]), 2) if valid else None},
        "sector_breakdown": sector_breakdown(results),
        "top_25_eva_spread": [slim(x) for x in valid[:25]],
        "bottom_10_destroyers": [slim(x) for x in sorted(valid, key=lambda x: x["eva_spread_pct"])[:10]],
        "super_compounders": [slim(x) for x in valid[:MARKET_MOMENTUM_TOP] if x.get("super_compounder")],
    }


def _eva_spread_only(symbol, sector, rf_pct, ig_spread_pct, row):
    """analyze_ticker's TTM arithmetic from a factor-book row, without the statement history (the market pass)."""
    facts = facts_from_row(row)
    if not facts:
        return {"ticker": symbol, "sector": sector, "ok": False, "reason": "missing core fields (roic/ic/mcap)", "source": "factor-book (bank close)"}
    q, prof, km, ratios = facts
    market_cap = safe_float(q.get("marketCap"))
    price = safe_float(q.get("price"))
    own_beta = safe_float(prof.get("beta"))
    beta, beta_source, his_industry = beta_for(symbol, sector, own_beta)
    eff_tax = safe_float(ratios.get("effectiveTaxRateTTM"))
    roic_ttm = safe_float(km.get("returnOnInvestedCapitalTTM"))
    invested_capital = safe_float(km.get("investedCapitalTTM"))
    ev = safe_float(km.get("enterpriseValueTTM"))
    total_debt = max(0.0, ev - market_cap) if (ev is not None and market_cap is not None) else None
    if roic_ttm is None or invested_capital is None or invested_capital <= 0 or market_cap is None:
        return {"ticker": symbol, "sector": sector, "ok": False, "reason": "missing core fields (roic/ic/mcap)", "source": "factor-book (bank close)"}
    why_not = not_comparable(his_industry or row.get("industry"), roic_ttm, invested_capital, market_cap)
    if why_not:
        return {"ticker": symbol, "sector": sector, "ok": False, "reason": why_not, "source": "factor-book (bank close)"}
    wacc_pct, wacc_comp = compute_wacc(market_cap, total_debt, beta, eff_tax, rf_pct, ig_spread_pct)
    beta_note(wacc_comp, own_beta, beta_source, his_industry)
    if wacc_pct is None:
        return {"ticker": symbol, "sector": sector, "ok": False, "reason": "wacc calc failed", "source": "factor-book (bank close)"}
    roic_pct = roic_ttm * 100.0
    eva_spread_pct = round(roic_pct - wacc_pct, 3)
    eva_usd = round((eva_spread_pct / 100.0) * invested_capital, 0)
    return {"ticker": symbol, "sector": sector, "ok": True, "price_usd": price, "market_cap_usd": market_cap,
            "invested_capital_usd": invested_capital, "total_debt_usd": total_debt, "roic_ttm_pct": round(roic_pct, 3),
            "wacc_pct": wacc_pct, "eva_spread_pct": eva_spread_pct, "eva_usd": eva_usd, "eva_margin_pct": None,
            "eva_momentum_pct": None, "mva_usd": round(market_cap - invested_capital, 0),
            "mva_multiple": round(market_cap / invested_capital, 2), "wacc_components": wacc_comp, "eva_history": None,
            "value_creator": eva_spread_pct > 0, "super_compounder": False, "source": "factor-book (bank close)",
            "history_source": None, "bank_context": bank_context_from_row(row)}


# ---------- Aggregation ----------
def classify_universe(results):
    valid = [r for r in results if r.get("ok")]
    if not valid:
        return "NO_DATA"
    n_pos = sum(1 for r in valid if r.get("value_creator"))
    pct = n_pos / len(valid)
    if pct >= 0.70:
        return "CREATING_VALUE_BROAD"
    if pct >= 0.40:
        return "MIXED"
    return "DESTROYING_VALUE_BROAD"


def beta_counts(valid):
    """How many companies' betas came from where, and every company whose own beta was set aside, largest first."""
    counts, replaced = {}, []
    for r in valid:
        c = r.get("wacc_components") or {}
        src = c.get("beta_source") or "own"
        counts[src] = counts.get(src, 0) + 1
        if src != "own":
            replaced.append({"ticker": r.get("ticker"), "sector": r.get("sector"), "market_cap_usd": r.get("market_cap_usd"),
                             "own": c.get("beta_own"), "used": c.get("beta"), "from": src, "industry": c.get("industry"),
                             "wacc_pct": r.get("wacc_pct"), "eva_spread_pct": r.get("eva_spread_pct")})
    replaced.sort(key=lambda x: -(x.get("market_cap_usd") or 0))
    return {"usable_from": BETA_LOW, "usable_to": BETA_HIGH, "counts": counts, "n_replaced": len(replaced),
            "replaced": replaced[:BETA_LIST], "n_listed": min(len(replaced), BETA_LIST)}


def sector_breakdown(results):
    by_sec = {}
    for r in results:
        if not r.get("ok"):
            continue
        s = r.get("sector") or "Unknown"
        d = by_sec.setdefault(s, {"n": 0, "n_creators": 0,
                                   "eva_spreads": [], "roics": [],
                                   "waccs": []})
        d["n"] += 1
        if r.get("value_creator"):
            d["n_creators"] += 1
        d["eva_spreads"].append(r["eva_spread_pct"])
        d["roics"].append(r["roic_ttm_pct"])
        d["waccs"].append(r["wacc_pct"])
    out = {}
    for s, d in by_sec.items():
        out[s] = {
            "n": d["n"],
            "n_creators": d["n_creators"],
            "pct_creators": round(100.0 * d["n_creators"] / d["n"], 1),
            "median_eva_spread_pct": round(statistics.median(
                d["eva_spreads"]), 2),
            "median_roic_pct": round(statistics.median(d["roics"]), 2),
            "median_wacc_pct": round(statistics.median(d["waccs"]), 2),
        }
    return out


def lambda_handler(event, context):
    started = time.time()
    if not FMP_KEY:
        return {"statusCode": 500,
                "body": json.dumps({"ok": False,
                                     "error": "FMP_KEY not set"})}

    # Pull macro inputs (Rf + IG spread)
    rf_pct = fred_latest("DGS10")
    ig_oas_pct = fred_latest("BAMLC0A4CBBB")
    if rf_pct is None:
        rf_pct = 4.41   # last-known fallback
    if ig_oas_pct is None:
        ig_oas_pct = DEFAULT_IG_SPREAD_PCT
    set_premium(premium_from_bank())
    _INDUSTRIES["obj"] = _ind.Industries.load(boto3.client("s3"), S3_BUCKET)
    _SECTOR_BETA.clear()

    results = []
    for sym, sector in one_per_company(STATIC_TOP50_SPX):
        try:
            r = analyze_ticker(sym, sector, rf_pct, ig_oas_pct)
        except Exception as e:
            r = {"ticker": sym, "sector": sector, "ok": False,
                  "reason": f"exception: {str(e)[:120]}"}
        results.append(r)
        # progress log every 10
        if len(results) % 10 == 0:
            print(f"  progress: {len(results)}/{len(STATIC_TOP50_SPX)}"
                   f" — last={sym}")

    valid = [r for r in results if r.get("ok")]
    n_valid = len(valid)
    source_counts = {}
    for r in results:
        k = r.get("source") or "none"
        source_counts[k] = source_counts.get(k, 0) + 1
    history_counts = {}
    for r in valid:
        k = r.get("history_source") or "none"
        history_counts[k] = history_counts.get(k, 0) + 1

    # whole-market pass from the factor book (bank-only, labelled; {} -> unavailable)
    try:
        market = market_pass(rf_pct, ig_oas_pct)
    except Exception as e:  # noqa: BLE001
        market = {"available": False, "reason": "market pass failed: %s" % str(e)[:100]}

    # Universe state
    regime = classify_universe(results)
    n_creators = sum(1 for r in valid if r.get("value_creator"))
    n_destroyers = n_valid - n_creators
    n_super = sum(1 for r in valid if r.get("super_compounder"))

    # Add cross-sectional percentile ranks
    all_spreads = [r["eva_spread_pct"] for r in valid]
    all_momentum = [r["eva_momentum_pct"] for r in valid
                    if r.get("eva_momentum_pct") is not None]
    all_mva = [r["mva_usd"] for r in valid]
    for r in valid:
        r["eva_spread_pct_pctile"] = percentile_rank(
            all_spreads, r["eva_spread_pct"])
        if r.get("eva_momentum_pct") is not None:
            r["eva_momentum_pctile"] = percentile_rank(
                all_momentum, r["eva_momentum_pct"])
        r["mva_pctile"] = percentile_rank(all_mva, r["mva_usd"])

    # Sort + tops
    top_spread = sorted(valid, key=lambda x: x["eva_spread_pct"],
                         reverse=True)[:10]
    top_momentum = sorted(
        [r for r in valid if r.get("eva_momentum_pct") is not None],
        key=lambda x: x["eva_momentum_pct"], reverse=True)[:10]
    top_mva = sorted(valid, key=lambda x: x["mva_usd"],
                      reverse=True)[:10]
    bottom_spread = sorted(valid, key=lambda x: x["eva_spread_pct"])[:5]
    super_compounders = [r for r in valid if r.get("super_compounder")]

    output = {
        "engine": "eva-spread",
        "version": VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "universe": "STATIC_TOP50_SPX (cross-engine fusion with #4/#7/#8)",
        "universe_basis": "STATIC_TOP50_SPX; TTM facts %s" % ("from the factor book (bank close) where held, live FMP otherwise" if book_ok() else "live FMP (factor book unavailable)"),
        "book_as_of": (_book.as_of() if book_ok() else None),
        "source_counts": source_counts,
        "history_source_counts": history_counts,
        "market": market,
        "universe_state": regime,
        "n_analyzed": len(results),
        "n_valid": n_valid,
        "n_value_creators": n_creators,
        "n_value_destroyers": n_destroyers,
        "n_super_compounders": n_super,
        "wacc_inputs": {
            "risk_free_10y_pct": rf_pct,
            "equity_risk_premium_pct": _ERP["pct"],
            "erp_as_of": _ERP.get("as_of"),
            "erp_fixed": bool(_ERP.get("fixed")),
            "erp_age_days": _ERP.get("age_days"),
            "erp_fixed_until_v1_2_pct": ERP_PCT,
            "beta_rule": "a company's own beta when it lies between %s and %s; otherwise its industry's beta in Damodaran's table, then the median of its sector in this run, then 1.0" % (BETA_LOW, BETA_HIGH),
            "betas": beta_counts(valid),
            "industry_table_as_of": getattr(_INDUSTRIES["obj"], "as_of", None),
            "companies_he_places": getattr(_INDUSTRIES["obj"], "companies", 0),
            "ig_credit_spread_pct": ig_oas_pct,
            "source_rf": "FRED DGS10",
            "source_ig_spread": "FRED BAMLC0A4CBBB",
            "source_erp": premium_words(),
        },
        "universe_medians": {
            "eva_spread_pct": round(statistics.median(all_spreads), 2)
                if all_spreads else None,
            "roic_pct": round(statistics.median(
                [r["roic_ttm_pct"] for r in valid]), 2) if valid else None,
            "wacc_pct": round(statistics.median(
                [r["wacc_pct"] for r in valid]), 2) if valid else None,
            "eva_momentum_pct": round(statistics.median(all_momentum), 2)
                if all_momentum else None,
        },
        "top_10_eva_spread": [
            {k: r[k] for k in
             ("ticker", "sector", "roic_ttm_pct", "wacc_pct",
              "eva_spread_pct", "eva_spread_pct_pctile", "eva_usd",
              "eva_margin_pct", "eva_momentum_pct", "mva_usd",
              "super_compounder")} for r in top_spread],
        "top_10_eva_momentum": [
            {k: r[k] for k in
             ("ticker", "sector", "eva_momentum_pct",
              "eva_spread_pct", "roic_ttm_pct", "wacc_pct",
              "eva_usd", "super_compounder")} for r in top_momentum],
        "top_10_mva": [
            {k: r[k] for k in
             ("ticker", "sector", "mva_usd", "market_cap_usd",
              "invested_capital_usd", "mva_multiple",
              "eva_spread_pct")} for r in top_mva],
        "bottom_5_destroyers": [
            {k: r[k] for k in
             ("ticker", "sector", "eva_spread_pct", "roic_ttm_pct",
              "wacc_pct", "eva_usd", "eva_momentum_pct")}
            for r in bottom_spread],
        "super_compounders": [
            {k: r[k] for k in
             ("ticker", "sector", "eva_spread_pct", "roic_ttm_pct",
              "wacc_pct", "eva_momentum_pct", "eva_margin_pct",
              "mva_multiple")} for r in super_compounders],
        "sector_breakdown": sector_breakdown(results),
        "all_tickers": [
            {"ticker": r["ticker"], "ok": r.get("ok"),
             "sector": r.get("sector"),
             "eva_spread_pct": r.get("eva_spread_pct"),
             "roic_ttm_pct": r.get("roic_ttm_pct"),
             "wacc_pct": r.get("wacc_pct"),
             "beta": (r.get("wacc_components") or {}).get("beta"),
             "beta_source": (r.get("wacc_components") or {}).get("beta_source"),
             "industry": (r.get("wacc_components") or {}).get("industry"),
             "eva_momentum_pct": r.get("eva_momentum_pct"),
             "mva_usd": r.get("mva_usd"),
             "value_creator": r.get("value_creator"),
             "super_compounder": r.get("super_compounder"),
             "source": r.get("source"), "history_source": r.get("history_source"),
             "bank_context": r.get("bank_context"),
             "reason": r.get("reason")} for r in results],
        "methodology": {
            "framework": "Stern Stewart EVA + Bennett Stewart (2002) EVA Momentum",
            "formula": "EVA = NOPAT - (WACC * Invested Capital)",
            "spread": "EVA Spread = ROIC - WACC (cross-sectional rank)",
            "momentum": "EVA Momentum = (EVA_t - EVA_t-1) / IC_t-1 (per BS 2002)",
            "mva": "MVA = MarketCap - InvestedCapital (cumulative market verdict)",
            "wacc": (
                "Ke = Rf + Beta*ERP (CAPM); "
                "Kd = Rf + IG_spread; "
                "WACC = E/V*Ke + D/V*Kd*(1-T). "
                f"Rf from FRED DGS10={rf_pct}, ERP={_ERP['pct']}% ({premium_words()}), "
                f"IG spread from FRED BAMLC0A4CBBB={ig_oas_pct}."
            ),
            "super_compounder_filter": (
                "EVA Spread > 5pp AND ROIC > 20% AND EVA Momentum > 0. "
                "Fuse with #7 Predictability 5-star + #8 Smart Beta quality "
                "leader for the institutional compound-and-hold screen."
            ),
            "regime_thresholds": {
                "CREATING_VALUE_BROAD": ">=70% of universe EVA Spread > 0",
                "MIXED": "40-70% positive EVA Spread",
                "DESTROYING_VALUE_BROAD": "<40% positive EVA Spread",
            },
        },
        "data_sources": {
            "factor_book": "data/warm/factor-book (TTM market cap, price, beta, ROIC, invested capital, EV, effective tax, revenue/share at the bank close; the market pass)",
            "fmp_bank_statements": "data/warm/fmp-bank income-statement-bulk + key-metrics-bulk annual (3y EVA series, no live call)",
            "fmp_quote": "/stable/quote (market cap, price) - fallback",
            "fmp_profile": "/stable/profile (beta) - fallback",
            "fmp_key_metrics_ttm": "/stable/key-metrics-ttm (ROIC, IC, EV) - fallback",
            "fmp_ratios_ttm": "/stable/ratios-ttm (effective tax) - fallback",
            "fmp_income_statement": "/stable/income-statement (3y, EVA series) - fallback",
            "fmp_key_metrics_annual": "/stable/key-metrics (3y, IC series) - fallback",
            "equity_risk_premium": "data/equity-risk-premium.json (justhodl-damodaran: Aswath Damodaran's implied premium at the start of each month)",
            "fred_dgs10": "10Y Treasury (risk-free)",
            "fred_bamlc0a4cbbb": "BBB IG OAS (cost of debt spread)",
        },
        "duration_seconds": round(time.time() - started, 1),
    }

    s3 = boto3.client("s3")
    s3.put_object(
        Bucket=S3_BUCKET, Key=S3_KEY,
        Body=json.dumps(output, default=str).encode("utf-8"),
        ContentType="application/json",
        CacheControl="public, max-age=900")

    return {
        "statusCode": 200,
        "body": json.dumps({
            "ok": True,
            "version": VERSION,
            "universe_state": regime,
            "n_valid": n_valid,
            "n_value_creators": n_creators,
            "n_value_destroyers": n_destroyers,
            "n_super_compounders": n_super,
            "wacc_inputs": output["wacc_inputs"],
            "universe_medians": output["universe_medians"],
            "top_3_eva_spread": [
                {"t": r["ticker"], "spread": r["eva_spread_pct"],
                 "roic": r["roic_ttm_pct"], "wacc": r["wacc_pct"]}
                for r in top_spread[:3]],
            "super_compounders": [r["ticker"]
                                   for r in super_compounders],
        }),
    }


if __name__ == "__main__":
    print(json.dumps(lambda_handler({}, None), indent=2))
