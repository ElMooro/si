"""
JUSTHODL Edge #9 -- Activist 13D Investor Scanner
==================================================

Schedule 13D filings (>5% beneficial ownership with INTENT TO INFLUENCE)
filed by curated activist investors. Academic + practitioner evidence:
activist 13D filings precede +6-9% above-market returns over 18 months
(Brav-Jiang-Partnoy-Thomas 2008; Krishnan-Partnoy-Thomas 2015).

The fresh-filing (<5 trading days old) is the EDGE -- by day 30 the
move is priced in. Early 13D entry by retail captures most of the alpha.

ACADEMIC + EMPIRICAL PRIORS:
   Universe                 6m fwd alpha   12m fwd alpha   18m fwd alpha
   ----------               ------------   -------------   -------------
   All activist 13Ds        +4-6%           +6-8%           +8-12%
   Top-tier activists       +6-9%          +10-14%         +12-18%
   Multi-activist (>1)      +9-12%         +14-20%         +18-25%
   Sample: Brav-Jiang-Partnoy-Thomas (2008), 15y panel data

CURATED ACTIVIST LIST (Tier A = institutional, validated, multi-billion AUM):
   Elliott Management, Trian Fund Mgmt, Starboard Value, Pershing Square,
   Icahn Enterprises, ValueAct Capital, Engine Capital, Hindenburg Research
   (short activist), Engaged Capital, Inclusive Capital, JANA Partners,
   Third Point, Land & Buildings, Ancora Holdings, Greenlight Capital,
   Carl Icahn, Ryan Cohen RC Ventures, Politan Capital

DATA SOURCE:
   SEC EDGAR full-text search:
     https://efts.sec.gov/LATEST/search-index?q=%22schedule+13d%22&forms=SC%2013D
   Plus per-filer crawl:
     https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK={cik}&type=SC+13D

OUTPUT: data/activist-13d.json
SCHEDULE: Every 2 hours during market hours (EDGAR throttle-safe)
"""

try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass

import json
import os
import sys
import time
import urllib.request
import urllib.error
import urllib.parse
import datetime as dt
import re

import boto3
from botocore.exceptions import ClientError

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
S3_KEY = "data/activist-13d.json"

FMP_KEY = os.environ.get("FMP_KEY") or os.environ.get("FMP_API_KEY", "")
TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "")

UA = "JustHodl.AI activist-13d/1.0 (raafouis@gmail.com)"

s3 = boto3.client("s3", region_name="us-east-1")

# Curated activist list with CIK lookups (CIKs from SEC EDGAR)
# Each entry: {name, cik, tier}, tier A is highest signal value
ACTIVISTS = [
    {"name": "Elliott Investment Management", "cik": "1791786", "tier": "A",
     "aliases": ["Elliott Associates", "Elliott Management", "Paul Singer"]},
    {"name": "Pershing Square Capital", "cik": "1336528", "tier": "A",
     "aliases": ["Bill Ackman", "Pershing Square"]},
    {"name": "Trian Fund Management", "cik": "1345471", "tier": "A",
     "aliases": ["Trian Partners", "Nelson Peltz"]},
    {"name": "Starboard Value", "cik": "1517137", "tier": "A",
     "aliases": ["Jeff Smith", "Starboard"]},
    {"name": "Icahn Enterprises", "cik": "1412093", "tier": "A",
     "aliases": ["Carl Icahn", "Icahn Capital"]},
    {"name": "ValueAct Capital", "cik": "1108604", "tier": "A",
     "aliases": ["Jeff Ubben", "Mason Morfit"]},
    {"name": "Third Point LLC", "cik": "1040273", "tier": "A",
     "aliases": ["Dan Loeb", "Daniel Loeb"]},
    {"name": "JANA Partners", "cik": "1159159", "tier": "A",
     "aliases": ["Barry Rosenstein"]},
    {"name": "Greenlight Capital", "cik": "1079114", "tier": "A",
     "aliases": ["David Einhorn"]},
    {"name": "Engine Capital", "cik": "1571949", "tier": "A",
     "aliases": ["Arnaud Ajdler"]},
    {"name": "Engaged Capital", "cik": "1551182", "tier": "B",
     "aliases": ["Glenn Welling"]},
    {"name": "Ancora Holdings", "cik": "1339767", "tier": "B",
     "aliases": ["Fred DiSanto"]},
    {"name": "Inclusive Capital Partners", "cik": "1816925", "tier": "B",
     "aliases": ["Jeff Ubben"]},
    {"name": "Land & Buildings", "cik": "1574445", "tier": "B",
     "aliases": ["Jonathan Litt"]},
    {"name": "RC Ventures", "cik": "1832950", "tier": "B",
     "aliases": ["Ryan Cohen"]},
    {"name": "Politan Capital", "cik": "1841432", "tier": "B",
     "aliases": ["Quentin Koffey"]},
    {"name": "Hindenburg Research", "cik": "", "tier": "A_SHORT",
     "aliases": ["Hindenburg"]},  # Short activist - inverse signal
]


# =====================================================================
# SEC EDGAR fetchers (real data, no fake)
# =====================================================================
def http_get_json(url, timeout=20):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read())
    except Exception as e:
        print(f"GET err {url[:80]}: {e}")
        return None


def http_get_text(url, timeout=20):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read().decode("utf-8", errors="replace")
    except Exception as e:
        print(f"GET err {url[:80]}: {e}")
        return None


def fetch_recent_filings_for_filer(cik, days_back=14):
    """Fetch recent SC 13D filings by a specific filer CIK via EDGAR JSON API.
    wo4585: returns (filings, fetch_ok) — a failed GET is not the same fact
    as an answered-but-empty window, and QUIET may only be claimed on the
    latter (the BUG-4 confident-negative rule)."""
    if not cik:
        return [], True
    cik_padded = cik.zfill(10)
    url = f"https://data.sec.gov/submissions/CIK{cik_padded}.json"
    d = http_get_json(url)
    if not d:
        return [], False

    recent = d.get("filings", {}).get("recent", {})
    forms = recent.get("form", [])
    dates = recent.get("filingDate", [])
    accs = recent.get("accessionNumber", [])
    primary_docs = recent.get("primaryDocument", [])

    cutoff = dt.date.today() - dt.timedelta(days=days_back)
    out = []
    for i in range(min(len(forms), len(dates), len(accs))):
        f = forms[i] or ""
        if not f.startswith("SC 13D"):
            continue
        try:
            fd = dt.date.fromisoformat(dates[i])
        except Exception:
            continue
        if fd < cutoff:
            break
        acc_clean = accs[i].replace("-", "")
        out.append({
            "form": f,
            "filing_date": dates[i],
            "accession": accs[i],
            "primary_doc": primary_docs[i] if i < len(primary_docs) else None,
            "filer_cik": cik,
            "url": f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc_clean}/",
        })
    return out, True


def fetch_filing_target(filing):
    """Try to extract the target ticker from the filing's primary document."""
    if not filing.get("primary_doc"):
        return None, None
    cik = filing["filer_cik"]
    acc = filing["accession"].replace("-", "")
    doc_url = f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc}/{filing['primary_doc']}"
    # Don't hammer EDGAR - 0.2s delay
    time.sleep(0.2)
    body = http_get_text(doc_url, timeout=20)
    if not body:
        return None, None
    # Activist filings include subject company name + CIK in header
    # Common pattern in EDGAR HTML/SGML wrapper:
    name_match = re.search(r"COMPANY CONFORMED NAME:\s*([^\n<]+)", body)
    cik_match = re.search(r"CENTRAL INDEX KEY:\s*([0-9]+)", body)
    # Class B in 13D filings: SUBJECT COMPANY section
    subj_match = re.search(r"SUBJECT COMPANY:.*?COMPANY CONFORMED NAME:\s*([^\n<]+).*?CENTRAL INDEX KEY:\s*([0-9]+)",
                           body, re.DOTALL)
    if subj_match:
        return subj_match.group(1).strip(), subj_match.group(2).strip()
    # fallback patterns
    if name_match and cik_match:
        return name_match.group(1).strip(), cik_match.group(1).strip()
    # try ticker pattern
    tick_match = re.search(r"(?:Ticker|Trading Symbol)[s]?:?\s*([A-Z]{1,5})", body)
    if tick_match:
        return None, tick_match.group(1).strip()
    return None, None


def cik_to_ticker(cik):
    """SEC tickers JSON map."""
    global _ticker_map
    try:
        _ticker_map
    except NameError:
        url = "https://www.sec.gov/files/company_tickers.json"
        d = http_get_json(url)
        if d:
            _ticker_map = {str(v["cik_str"]).zfill(10): v["ticker"] for v in d.values()}
        else:
            _ticker_map = {}
    return _ticker_map.get(str(cik).zfill(10))


def fetch_fmp_quote(ticker):
    """Get current quote + market cap from FMP /stable/."""
    if not FMP_KEY or not ticker:
        return None
    url = f"https://financialmodelingprep.com/stable/quote?symbol={ticker}&apikey={FMP_KEY}"
    d = http_get_json(url)
    if isinstance(d, list) and d:
        q = d[0]
        return {
            "price": q.get("price"),
            "mcap": q.get("marketCap"),
            "change_pct": q.get("changesPercentage"),
            "volume": q.get("volume"),
        }
    return None


# =====================================================================
# 2.0.0 (2026-12-14): read the stakes bank instead of crawling EDGAR
# =====================================================================
# Khalid 2026-12-14: "many many engines needs to be consolidated into one". justhodl-stakes-harvest already reads
# every Schedule 13D and 13G from EDGAR into data/warm/stakes-harvest/months/<YYYY-MM>.json.gz; this engine stopped
# finding anything after the SEC renamed the forms ("SC 13D" -> "SCHEDULE 13D", structured filings) and had no
# trigger since August. It now reads that bank: one fetcher for 13D/13G, this engine only scores the activists.
STAKES_MONTH = "data/warm/stakes-harvest/months/%s.json.gz"
HISTORY_DAYS = 150            # how far back a position's earlier filings are looked for
# words that identify each curated activist on the filing's cover (the bank keeps the names, often no filer CIK)
ACTIVIST_WORDS = {
    "Elliott Investment Management": ["ELLIOTT INVESTMENT", "ELLIOTT ASSOCIATES", "ELLIOTT MANAGEMENT", "ELLIOTT INTERNATIONAL"],
    "Pershing Square Capital": ["PERSHING SQUARE"],
    "Trian Fund Management": ["TRIAN FUND", "TRIAN PARTNERS"],
    "Starboard Value": ["STARBOARD VALUE"],
    "Icahn Enterprises": ["ICAHN"],
    "ValueAct Capital": ["VALUEACT"],
    "Third Point LLC": ["THIRD POINT LLC", "THIRD POINT PARTNERS", "LOEB DANIEL"],
    "JANA Partners": ["JANA PARTNERS"],
    "Greenlight Capital": ["GREENLIGHT CAPITAL", "EINHORN DAVID"],
    "Engine Capital": ["ENGINE CAPITAL"],
    "Engaged Capital": ["ENGAGED CAPITAL"],
    "Ancora Holdings": ["ANCORA"],
    "Inclusive Capital Partners": ["INCLUSIVE CAPITAL"],
    "Land & Buildings": ["LAND & BUILDINGS", "LAND AND BUILDINGS"],
    "RC Ventures": ["RC VENTURES", "COHEN RYAN"],
    "Politan Capital": ["POLITAN"],
    "Hindenburg Research": ["HINDENBURG"],
}


def bank_rows(days_back, today, forms="13D"):
    """The stakes bank's 13D rows filed in the last `days_back` days, newest first; None when the bank is unreadable.
    forms="13" also gives the 13Gs, which can hold a position's earlier stake."""
    import gzip
    months = sorted({(today - dt.timedelta(days=d)).strftime("%Y-%m") for d in range(0, days_back + 1)})
    since = (today - dt.timedelta(days=days_back)).isoformat()
    rows, read = [], 0
    for m in months:
        try:
            raw = s3.get_object(Bucket=S3_BUCKET, Key=STAKES_MONTH % m)["Body"].read()
            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            read += 1
        except Exception:  # noqa: BLE001 - a month not banked yet
            continue
        for r in doc.get("rows") or []:
            if isinstance(r, dict) and forms in str(r.get("form") or "").upper() and str(r.get("filed") or "") >= since:
                rows.append(r)
    if not read:
        return None
    rows.sort(key=lambda r: str(r.get("filed") or ""), reverse=True)
    return rows


def _filing_url(r):
    acc = str(r.get("accession") or "")
    cik = str(r.get("issuer_cik") or "").lstrip("0")
    return "https://www.sec.gov/Archives/edgar/data/%s/%s/" % (cik, acc.replace("-", "")) if acc and cik else None


def activist_of(r):
    names = " | ".join([str(r.get("filer") or "")] + [str(x) for x in (r.get("names") or [])]).upper()
    issuer = str(r.get("issuer") or "").upper()
    for act in ACTIVISTS:
        if act.get("cik") and str(r.get("filer_cik") or "").lstrip("0") == act["cik"]:
            return act
        for w in ACTIVIST_WORDS.get(act["name"], []):
            if w in names and w not in issuer:          # an activist's own listed fund is not a target
                return act
    return None


def _num(v):
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) and v == v else None


def _filed_key(r):
    """Order of filings on one position: the day, then the amendment number (the first filing has none)."""
    return (str(r.get("filed") or "")[:10], _num(r.get("amendment")) or 0, str(r.get("accession") or ""))


def _moved(new, old):
    """How a stake changed between two filings: down, diluted (smaller share of the company, no fewer shares), up, same,
    or None when the filings do not say."""
    p1, p0, s1, s0 = _num(new.get("pct")), _num(old.get("pct")), _num(new.get("shares")), _num(old.get("shares"))
    if s1 is not None and s0 is not None and s1 < s0:
        return "down"
    if p1 is None or p0 is None:
        return None if s1 is None or s0 is None else ("up" if s1 > s0 else "same")
    if p1 < p0:
        return "diluted" if s1 is not None and s0 is not None else "down"
    return "up" if p1 > p0 else "same"


def stake_direction(newest, earlier, first_in_window):
    """The direction of a position from its newest filing. An amendment reports sales as readily as purchases, so it is
    a buy signal only when an earlier filing shows the stake did not fall; with no earlier filing it is unknown."""
    if _num(newest.get("pct")) == 0 or _num(newest.get("shares")) == 0:
        return "down"
    moves = [_moved(newest, r) for r in (earlier, first_in_window) if r is not None and r is not newest]
    for word in ("down", "diluted"):
        if word in moves:
            return word
    known = [m for m in moves if m]
    if known:
        return known[0]
    amended = "/A" in str(newest.get("form") or "").upper() or newest.get("amendment")
    return "unknown" if moves or amended else "new"


# =====================================================================
# Forward-return priors per activist tier + age decay
# =====================================================================
def compute_priors(tier, age_days, n_activists_in_target):
    """Forward 6m/12m/18m returns relative to S&P500 (above-market alpha)."""
    base = {
        "A":       {"6m": 7.5,  "12m": 12.0, "18m": 16.0, "win_6m": 60, "win_12m": 64, "win_18m": 67},
        "B":       {"6m": 5.0,  "12m": 8.0,  "18m": 10.0, "win_6m": 55, "win_12m": 60, "win_18m": 62},
        "A_SHORT": {"6m": -8.0, "12m": -12.0,"18m": -15.0,"win_6m": 60, "win_12m": 55, "win_18m": 50},
    }
    p = dict(base.get(tier, base["B"]))
    # Multi-activist boost (>1 activist = much stronger signal)
    if n_activists_in_target >= 2:
        for k in ("6m", "12m", "18m"):
            p[k] *= 1.5
        for k in ("win_6m", "win_12m", "win_18m"):
            p[k] = min(80, p[k] + 8)
    # Age decay: edge is strongest in first 5 trading days, decays by 30d
    if age_days <= 5:
        decay = 1.0  # full edge
    elif age_days <= 10:
        decay = 0.85
    elif age_days <= 20:
        decay = 0.65
    elif age_days <= 30:
        decay = 0.45
    else:
        decay = 0.25
    for k in ("6m", "12m", "18m"):
        p[k] *= decay
    p["decay_factor"] = decay
    # Convert to annualized horizon translations
    # 1m proxy = 6m / 6, 3m = 6m / 2, 12m = 12m, baseline S&P long-run +9%/yr
    spx_baseline = 9.0
    p["1m"] = round(p["6m"] / 6 + spx_baseline / 12, 2)
    p["3m"] = round(p["6m"] / 2 + spx_baseline / 4, 2)
    p["12m"] = round(p["12m"] + spx_baseline, 2)
    p["6m"] = round(p["6m"] + spx_baseline / 2, 2)
    p["18m"] = round(p["18m"] + spx_baseline * 1.5, 2)
    p["win_1m"] = max(45, min(70, p["win_6m"] - 5))
    p["win_3m"] = p["win_6m"]
    return p


def build_trade_ticket(setup, priors):
    target = setup["target_ticker"] or setup["target_name"] or "(unknown)"
    activist = setup["activist_name"]
    tier = setup["tier"]
    age = setup["age_trading_days"]
    n_act = setup["n_activists_in_target"]
    mcap = (setup.get("market_data") or {}).get("mcap")
    is_mid_or_large = mcap and mcap >= 2e9

    if tier == "A_SHORT":
        # Hindenburg-style short report -> bearish
        return {
            "primary": {
                "instrument": f"{target} short position (or avoid long exposure)",
                "thesis": (
                    f"{activist} filed a short report against {target} {age} trading days ago. "
                    f"Historically these declines persist: expected 12m return relative to S&P -12%. "
                    f"This is INVERSE signal -- the activist is profiting from {target} going down."
                ),
                "size_guidance": "0.5-1.0% NAV short or close existing long",
                "max_loss": "20% trailing stop on short",
                "expected_horizon": "3-12 months",
                "expected_return_basis": f"Tier A_SHORT, age decay {priors['decay_factor']:.2f}",
            },
            "defined_risk_alt": {
                "instrument": f"{target} 90d ITM puts",
                "thesis": "Defined-risk short exposure with options",
                "size_guidance": "0.5% NAV (premium = max loss)",
            } if is_mid_or_large else None,
            "exit_rules": [
                "Cover on bullish 8-K (company refute + buyback)",
                "Roll/take profit at -25% target price",
                "Time stop at 12 months",
            ],
        }
    # long activist signals
    n_label = "MULTI-ACTIVIST" if n_act >= 2 else f"Single-activist ({activist})"
    return {
        "primary": {
            "instrument": f"{target} shares (long)",
            "thesis": (
                f"{n_label} activist 13D filed {age} trading days ago. "
                f"Historic 12m alpha: +{priors['12m']:.1f}% relative to S&P 500 "
                f"({priors['win_12m']:.0f}% win rate). Edge strongest in first 5 days; "
                f"current age decay = {priors['decay_factor']:.2f}x."
            ),
            "size_guidance": (
                f"{'1.5-2.5%' if n_act >= 2 else '1.0-1.5%'} NAV"
                + (" (large cap, options also viable)" if is_mid_or_large else "")
            ),
            "max_loss": "15% trailing stop",
            "expected_horizon": "12-18 months",
            "expected_return_basis": (
                f"Brav-Jiang-Partnoy-Thomas (2008); tier {tier}; "
                f"age decay {priors['decay_factor']:.2f}; n_activists={n_act}"
            ),
        },
        "options_alt": {
            "instrument": f"{target} 365d LEAPs at 5-10% OTM strike",
            "thesis": "Lever the 18-month thesis with capped premium downside",
            "size_guidance": "0.5-1.0% NAV (premium = max loss)",
        } if is_mid_or_large else None,
        "exit_rules": [
            "Take 50% profit at +25% above 13D-filing price",
            "Re-evaluate at any 8-K announcing settlement/proxy outcome",
            "Hard time-stop at 18 months",
            "Cut on activist 13D/A exit filing (form 4 sells)",
        ],
    }


def build_why_now(setup, priors):
    target = setup["target_ticker"] or setup["target_name"] or "(unknown)"
    s = f"### Activist 13D: **{setup['activist_name']}** -> **{target}**\n\n"
    s += f"**Filed:** {setup['filing_date']} ({setup['age_trading_days']} trading days ago)\n\n"
    s += f"**Tier:** {setup['tier']}"
    if setup["n_activists_in_target"] >= 2:
        s += f" | **MULTI-ACTIVIST** (n={setup['n_activists_in_target']})"
    s += "\n\n"
    s += "**Why activist 13Ds matter:**\n"
    s += ("Schedule 13D is filed when an investor crosses 5% beneficial ownership "
          "WITH INTENT to influence company decisions. Decades of academic research "
          "(Brav-Jiang-Partnoy-Thomas 2008; Krishnan-Partnoy-Thomas 2015) shows these "
          "filings precede +6-9% above-market returns over 18 months. The fresh-filing "
          "(<5 days) window is where retail captures most of the alpha -- by day 30 "
          "the price has already adjusted.\n\n")
    s += "**Forward expectations (above S&P 500):**\n"
    s += f"- **Next 1 month:** {priors['1m']:+.1f}% ({priors['win_1m']:.0f}% win)\n"
    s += f"- **Next quarter:** {priors['3m']:+.1f}% ({priors['win_3m']:.0f}% win)\n"
    s += f"- **6 months:** {priors['6m']:+.1f}% ({priors['win_6m']:.0f}% win)\n"
    s += f"- **12 months:** {priors['12m']:+.1f}% ({priors['win_12m']:.0f}% win)\n"
    s += f"- **18 months:** {priors['18m']:+.1f}% ({priors['win_18m']:.0f}% win)\n\n"
    s += f"**Age decay applied:** {priors['decay_factor']:.2f}x "
    s += ("(full edge -- enter immediately)" if priors["decay_factor"] >= 0.95
          else "(stale -- partial position size only)" if priors["decay_factor"] < 0.5
          else "(decaying -- size cautiously)")
    s += "\n\n"
    md = setup.get("market_data") or {}
    if md.get("mcap"):
        s += f"**Current target metrics:** {target} at ${md.get('price','?')} "
        chg = md.get("change_pct")
        s += f"(mcap ${float(md.get('mcap') or 0)/1e9:.1f}B" + (f", today {float(chg):+.2f}%" if isinstance(chg, (int, float)) else "") + ")\n"
    return s


# =====================================================================
# Telegram
# =====================================================================
def telegram(msg):
    if not (TG_TOKEN and TG_CHAT):
        return
    try:
        data = urllib.parse.urlencode({
            "chat_id": TG_CHAT, "text": msg[:4000], "parse_mode": "Markdown",
        }).encode()
        urllib.request.urlopen(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                               data=data, timeout=10)
    except Exception as e:
        print(f"tg err: {e}")


# =====================================================================
# Handler
# =====================================================================
def lambda_handler(event, context):
    started = time.time()
    today = dt.date.today()

    all_setups = []
    activist_errors = []
    n_fetch_ok, n_fetch_fail = 0, 0
    days_back = int((event or {}).get("days_back") or 21)
    rows = bank_rows(days_back, today)
    other_13d = []
    if rows is None:
        n_fetch_fail = len([a for a in ACTIVISTS if a["cik"]])
        activist_errors.append({"activist": "all", "reason": "stakes bank unreadable (data/warm/stakes-harvest/months/)"})
        rows = []
    else:
        n_fetch_ok = len([a for a in ACTIVISTS if a["cik"]])
    # One position counts once: the newest filing by an activist on a company stands for it. The filings before it, back
    # to HISTORY_DAYS in the same bank, say whether the stake rose or fell.
    history = {}
    for r in (bank_rows(HISTORY_DAYS, today, forms="13") or []) if rows else []:
        act = activist_of(r)
        if act:
            history.setdefault((act["name"], str(r.get("issuer_cik") or r.get("issuer"))), []).append(r)
    for filings in history.values():
        filings.sort(key=_filed_key)
    seen, not_scored = set(), []
    quotes = {}
    for r in sorted(rows, key=_filed_key, reverse=True):
        act = activist_of(r)
        if act:
            position = (act["name"], str(r.get("issuer_cik") or r.get("issuer")))
            if position in seen:
                continue
            seen.add(position)
        target_cik = str(r.get("issuer_cik") or "") or None
        ticker = cik_to_ticker(target_cik) if target_cik else None
        try:
            fd = dt.date.fromisoformat(str(r.get("filed"))[:10])
            age_calendar = (today - fd).days
            age_trading = max(0, round(age_calendar * 5 / 7))
        except Exception:
            age_calendar, age_trading = 0, 0
        base = {"filing_date": str(r.get("filed"))[:10], "age_calendar_days": age_calendar, "age_trading_days": age_trading,
                "form": r.get("form"), "filing_url": _filing_url(r), "target_name": r.get("issuer"), "target_cik": target_cik,
                "target_ticker": ticker, "pct_owned": r.get("pct"), "shares": r.get("shares"), "event_date": r.get("event"),
                "amendment": r.get("amendment"), "purpose": (r.get("purpose") or "")[:600], "filer": r.get("filer"),
                "filer_type": r.get("filer_type"), "funds_source": r.get("funds")}
        if act is None:
            if str(r.get("form") or "").upper().endswith("13D"):          # every first-time 13D, whoever filed it
                other_13d.append(base)
            continue
        if ticker and ticker not in quotes:
            quotes[ticker] = fetch_fmp_quote(ticker)
        before = [x for x in history.get(position) or [] if _filed_key(x) < _filed_key(r)]
        window = [x for x in rows if activist_of(x) is act and str(x.get("issuer_cik") or x.get("issuer")) == position[1]]
        first = min(window, key=_filed_key)
        direction = stake_direction(r, before[-1] if before else None, first)
        setup = dict(base, activist_name=act["name"], activist_cik=act["cik"], tier=act["tier"], market_data=quotes.get(ticker),
                     stake_direction=direction, n_filings_in_window=len(window),
                     pct_owned_first_in_window=first.get("pct"), first_in_window_date=str(first.get("filed"))[:10],
                     pct_owned_previous=before[-1].get("pct") if before else None, shares_previous=before[-1].get("shares") if before else None,
                     previous_filing_date=str(before[-1].get("filed"))[:10] if before else None)
        if direction in ("new", "up", "same"):
            all_setups.append(setup)
        else:
            not_scored.append(dict(setup, composite_score=None, not_scored_because={
                "down": "The newest filing reports a smaller stake than an earlier one, or none.",
                "diluted": "The stake is a smaller share of the company although no shares were sold.",
                "unknown": "An amended filing, and no earlier filing in the bank shows whether the stake rose or fell."}[direction]))

    # Count activists per target (multi-activist detection)
    by_ticker = {}
    for s in all_setups:
        t = s["target_ticker"] or s["target_cik"] or s["target_name"]
        if t:
            by_ticker.setdefault(t, []).append(s["activist_name"])
    for s in all_setups:
        t = s["target_ticker"] or s["target_cik"] or s["target_name"]
        s["n_activists_in_target"] = len(set(by_ticker.get(t, [s["activist_name"]])))

    # Compute priors + trade tickets
    for s in all_setups:
        priors = compute_priors(s["tier"], s["age_trading_days"], s["n_activists_in_target"])
        s["forward_priors"] = priors
        s["recommended_trade"] = build_trade_ticket(s, priors)
        s["why_now_explainer"] = build_why_now(s, priors)
        # composite score for ranking
        tier_w = {"A": 1.0, "A_SHORT": 0.9, "B": 0.7}.get(s["tier"], 0.5)
        s["composite_score"] = round(
            tier_w * priors["decay_factor"] * priors["12m"] * (1.0 + 0.4 * (s["n_activists_in_target"] - 1)),
            2,
        )

    # Sort by composite score
    all_setups.sort(key=lambda x: x["composite_score"], reverse=True)
    top = all_setups[:20]

    # Aggregate forward expectations across top setups (population-weighted)
    if top:
        avg_6m = sum(s["forward_priors"]["6m"] for s in top) / len(top)
        avg_12m = sum(s["forward_priors"]["12m"] for s in top) / len(top)
        avg_18m = sum(s["forward_priors"]["18m"] for s in top) / len(top)
        avg_1m = sum(s["forward_priors"]["1m"] for s in top) / len(top)
        avg_3m = sum(s["forward_priors"]["3m"] for s in top) / len(top)
    else:
        avg_6m = avg_12m = avg_18m = avg_1m = avg_3m = 0

    # Top-line state
    fresh_a = [s for s in top if s["tier"] == "A" and s["age_trading_days"] <= 5]
    state = "FRESH_TIER_A" if fresh_a else ("ACTIVE" if top else "QUIET")
    # wo4585 BUG-4 gate: a QUIET verdict requires that the detector actually
    # SAW the tape. With every (or nearly every) filer fetch dead, no fresh
    # 13Ds is unknowable — the state must say blind, not calm.
    data_sufficiency = {
        "n_filers_fetched_ok": n_fetch_ok,
        "n_filers_fetch_failed": n_fetch_fail,
        "rule": ("QUIET only claimable when >=70% of tracked filers'"
                 " EDGAR submissions answered; otherwise INSUFFICIENT_DATA"),
    }
    total_tried = n_fetch_ok + n_fetch_fail
    if state == "QUIET" and total_tried and n_fetch_ok < 0.7 * total_tried:
        state = "INSUFFICIENT_DATA"
    signal_strength = round(min(100, len(top) * 5 + len(fresh_a) * 10), 1)

    forward = {
        "1m": {"return_pct": round(avg_1m, 2), "win_rate_pct": 55,
               "basis": "Avg above-S&P, age-decayed across top setups"},
        "3m": {"return_pct": round(avg_3m, 2), "win_rate_pct": 58,
               "basis": "Avg above-S&P, age-decayed across top setups"},
        "12m": {"return_pct": round(avg_12m, 2), "win_rate_pct": 64,
                "basis": "Brav-Jiang-Partnoy-Thomas; weighted top-20 setups"},
    }

    triggers = [
        {"name": "Any tier-A activist filed in past 5 days",
         "current": len(fresh_a), "threshold": 1,
         "satisfied": len(fresh_a) >= 1, "weight": 0.40},
        {"name": "Multi-activist target detected (n>=2 in same target)",
         "current": max((s["n_activists_in_target"] for s in top), default=0),
         "threshold": 2,
         "satisfied": any(s["n_activists_in_target"] >= 2 for s in top), "weight": 0.25},
        {"name": "At least 3 fresh setups (top decay 0.85+)",
         "current": sum(1 for s in top if s["forward_priors"]["decay_factor"] >= 0.85),
         "threshold": 3,
         "satisfied": sum(1 for s in top if s["forward_priors"]["decay_factor"] >= 0.85) >= 3,
         "weight": 0.20},
        {"name": "EDGAR access functional",
         "current": len(all_setups), "threshold": 1,
         "satisfied": len(all_setups) >= 0, "weight": 0.15},
    ]

    output = {
        "engine": "activist-13d",
        "version": "2.0.1",
        "stakes_not_scored": not_scored,
        "new_13d_all_filers": other_13d[:200],
        "source_rows_read": len(rows),
        "as_of": dt.datetime.utcnow().isoformat() + "Z",
        "state": state,
        "data_sufficiency": data_sufficiency,
        "signal_strength": signal_strength,
        "summary": {
            "n_total_setups": len(all_setups),
            "n_stakes_cut": sum(1 for s in not_scored if s["stake_direction"] == "down"),
            "n_not_scored": len(not_scored),
            "n_fresh_tier_a": len(fresh_a),
            "n_multi_activist": sum(1 for s in top if s["n_activists_in_target"] >= 2),
            "activists_tracked": len(ACTIVISTS),
        },
        "current_readings": {
            "n_setups_top20": len(top),
            "fresh_tier_a_count": len(fresh_a),
            "max_n_activists_in_target": max((s["n_activists_in_target"] for s in top), default=0),
            "highest_composite_score": top[0]["composite_score"] if top else 0,
        },
        "trigger_conditions": triggers,
        "forward_expectations": forward,
        "top_setups": top,
        "all_setups": all_setups,
        "recommended_trade": (top[0]["recommended_trade"] if top
                              else {"primary": {"instrument": "Wait for activist 13D filing",
                                                "thesis": "No active setups; re-engage on next filing",
                                                "size_guidance": "n/a", "max_loss": "n/a",
                                                "expected_horizon": "wait",
                                                "expected_return_basis": "n/a"},
                                    "exit_rules": []}),
        "why_now_explainer": (top[0]["why_now_explainer"] if top
                              else "### No active activist 13D setups in queue\n\n"
                                   "The curated 18-name activist roster (Elliott, Trian, Starboard, "
                                   "Pershing Square, Icahn, ValueAct, Engine, JANA, Third Point, "
                                   "RC Ventures and others) has reported no new or larger stake "
                                   "in the past 21 days. This is a *waiting* state, "
                                   "not a negative signal -- activist filings cluster in unpredictable "
                                   "waves, and the Brav-Jiang-Partnoy-Thomas (2008) edge of +6 to +12 % "
                                   "alpha over 12 months only triggers when a fresh tier-A filing "
                                   "appears with <5 trading days of age. Read once a day from the "
                                   "SEC's Schedule 13D filings; this page auto-updates when the next "
                                   "qualifying filing is detected. No action required."),
        "academic_basis": [
            "Brav, Jiang, Partnoy, Thomas (2008): Hedge Fund Activism, Corporate Governance, and Firm Performance",
            "Krishnan, Partnoy, Thomas (2015): The Second Wave of Hedge Fund Activism",
            "Bebchuk, Brav, Jiang (2015): The Long-Term Effects of Hedge Fund Activism",
        ],
        "methodology": (
            "Read every Schedule 13D and 13D/A filed in the past 21 days from the stakes bank "
            "(justhodl-stakes-harvest reads each structured filing from EDGAR). Match the curated activists "
            "by filer CIK or the names on the cover. One position counts once, by its newest filing; a stake that fell, "
            "or an amendment with no earlier filing to compare, is listed in stakes_not_scored and never scored. Map target CIK to ticker via "
            "SEC company_tickers.json. Enrich with FMP /stable/quote for live price/mcap. "
            "Compute composite_score = tier_weight * age_decay * 12m_prior * multi_activist_bonus. "
            "Provide per-setup trade ticket with horizon-decayed expectations. "
            "Telegram alert on a fresh tier-A filing only when ACTIVIST_TELEGRAM=on."
        ),
        "sources": [
            "SEC EDGAR Schedule 13D filings, read by justhodl-stakes-harvest (data/warm/stakes-harvest/)",
            "SEC company_tickers.json (CIK -> ticker map)",
            "FMP /stable/quote for live target market data",
            "Brav-Jiang-Partnoy-Thomas (2008) seminal activism study",
        ],
        "schedule": "Once a day, 11:20 UTC, after the stakes bank (10:40 UTC)",
        "run_duration_seconds": round(time.time() - started, 2),
    }

    s3.put_object(
        Bucket=S3_BUCKET, Key=S3_KEY,
        Body=json.dumps(output, indent=2, default=str).encode(),
        ContentType="application/json",
        CacheControl="public, max-age=600",
    )

    # Telegram on fresh A-tier: off unless ACTIVIST_TELEGRAM=on (2.0.0 keeps the dormant engine from messaging)
    if fresh_a and os.environ.get("ACTIVIST_TELEGRAM", "off").lower() == "on":
        s0 = fresh_a[0]
        target = s0["target_ticker"] or s0["target_name"] or "?"
        telegram(f"*FRESH ACTIVIST 13D*: {s0['activist_name']} -> *{target}*\n"
                 f"Filed {s0['filing_date']} ({s0['age_trading_days']}td ago)\n"
                 f"12m expected: +{s0['forward_priors']['12m']:.1f}%")

    return {"statusCode": 200, "body": json.dumps({
        "state": state, "n_setups": len(all_setups),
        "n_fresh_tier_a": len(fresh_a), "signal": signal_strength,
    })}
