"""
Historical producer documentation (inactive; canonical handler is authoritative).

justhodl-13f-positions — Parse 13F infotables, extract holdings,
                         compute BUYS / SELLS / NEW / EXIT vs prior quarter

Why a separate Lambda?
----------------------
justhodl-sec-13f tracks WHEN funds file. This Lambda parses WHAT they
own — the actual positions, and crucially the position changes vs
their previous filing.

What "Big Investors are Buying / Selling" means:
  NEW       Position appears in latest filing but wasn't there last quarter
  ADD       Position grew vs last quarter (>5% increase)
  TRIM      Position shrunk vs last quarter (>5% decrease)
  EXIT      Position disappeared
  HOLD      Position roughly unchanged

Output:
  data/13f-positions.json — per-fund positions + per-stock aggregate

Schema:
  {
    "generated_at": ...,
    "as_of_quarter": "2025-Q4",
    "funds_parsed": int,
    "funds_failed": int,
    "by_fund": {
      "BERKSHIRE": {
        "name": "Berkshire Hathaway",
        "filed_at": "2026-02-17",
        "period_of_report": "2025-12-31",
        "total_value_usd": 380_500_000_000,
        "n_positions": 41,
        "top_positions": [
          {"name": "APPLE INC", "cusip": "037833100", "ticker": "AAPL",
           "value_usd": 75_000_000_000, "shares": 300_000_000,
           "pct_of_portfolio": 19.7,
           "change": "ADD", "prior_value": 70_000_000_000, "value_delta_pct": 7.1},
          ...
        ],
        "changes_summary": {
          "new": [...],   "exit": [...],
          "adds": [...],  "trims": [...]
        }
      }
    },
    "aggregate_by_ticker": {
      "AAPL": {
        "name": "Apple Inc",
        "n_funds_holding": 12,
        "total_value": 250_000_000_000,
        "n_funds_adding": 5,
        "n_funds_trimming": 2,
        "n_funds_new_position": 1,
        "n_funds_exiting": 0,
        "net_action_score": +4,    # adds + new - trims - exits
      },
      ...
    },
    "most_bought": [{ticker, name, n_funds_buying, total_added_value}, ...],
    "most_sold":   [{ticker, name, n_funds_selling, total_trimmed_value}, ...],
    "consensus_holds": [{ticker, n_funds_holding, ...}, ...],
    "rare_picks":  [{ticker, only_held_by: [funds]}, ...]
  }

Caching strategy:
  - Each fund's parsed positions are cached at:
        13f-cache/{FUND_KEY}/{accession}.json
    so we never re-parse the same filing twice.
  - When we see the same accession as the previous run, skip parse.
  - On first run, parse all 18 funds' latest filings.

Schedule:
  rate(6 hours) — checks for new filings 4× daily.
  13F filings hit SEC during ~Feb 15, May 15, Aug 15, Nov 15. Outside those
  windows the Lambda just confirms cache is current.
"""
from __future__ import annotations

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import os
import re
import time
import urllib.parse
import urllib.request
import urllib.error
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict

import boto3
import chain_guard  # the fleet-wide trigger cap: every engine start is admitted, counted and stamped
from botocore.exceptions import ClientError

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
S3_KEY = os.environ.get("S3_KEY", "data/13f-positions.json")
# ops 4968 live-delta: shared state keys
CIK_OVR_KEY = "data/13f-state/cik-overrides.json"   # probe-verified only
LEDGER_KEY = "data/13f-state/first-seen.json"       # rolling novelty ledger
S3_CACHE_PREFIX = os.environ.get("S3_CACHE_PREFIX", "13f-cache/")
S3_FILINGS_KEY = os.environ.get("S3_FILINGS_KEY", "data/institutional-positions.json")
USER_AGENT = os.environ.get("USER_AGENT", "JustHodl Research raafouis@gmail.com")
FMP_KEY = os.environ.get("FMP_KEY", "")
MAX_PARALLEL = int(os.environ.get("MAX_PARALLEL", "3"))   # SEC rate-limits aggressively

s3 = boto3.client("s3")

WATCHLIST = {
    "BERKSHIRE":      "0001067983",
    "BRIDGEWATER":    "0001350694",
    "RENAISSANCE":    "0001037389",
    "AQR":            "0001167557",
    "TWO_SIGMA":      "0001179392",
    "CITADEL":        "0001423053",
    "MILLENNIUM":     "0001273087",
    # 2026-12-23: Pershing files as PERSHING SQUARE INC. since the 2026-06-30 quarter (0001336528 stopped at 2026-03-31) and
    # Greenlight's book is filed by DME Capital Management, LP since 2023-12-31 (same Green Brick stake on top, Nuvation
    # line of the same 34,995 shares): both numbers and quarters are in data/institutions/managers.json. Scion stopped.
    "PERSHING":       "0002026053",
    "GREENLIGHT":     "0001489933",
    "SOROS":          "0001029160",
    "TIGER_GLOBAL":   "0001167483",
    "COATUE":         "0001135730",
    # ops 4940: SEC says 0001061165 IS Lone Pine and 0001061768 IS
    # Baupost -- the two were SWAPPED. Every "Baupost (Klarman)" card
    # on the page was actually Lone Pine's book, and vice versa.
    "BAUPOST":        "0001061768",
    # ops 4940: 0001286922 is ADTERACTIVE INC and files no 13F-HR.
    # Elliott re-registered; 0001791786 is current for 2026-06-30.
    "ELLIOTT":        "0001791786",
    "SCION":          "0001649339",
    "DURATION":       "0001582202",
    "POINT72":        "0001603466",
    "LONE_PINE":      "0001061165",
}

FUND_DISPLAY_NAMES = {
    "BERKSHIRE":      "Berkshire Hathaway",
    "BRIDGEWATER":    "Bridgewater Associates",
    "RENAISSANCE":    "Renaissance Technologies",
    "AQR":            "AQR Capital",
    "TWO_SIGMA":      "Two Sigma",
    "CITADEL":        "Citadel Advisors",
    "MILLENNIUM":     "Millennium Mgmt",
    "PERSHING":       "Pershing Square (Ackman)",
    "GREENLIGHT":     "Greenlight (Einhorn)",
    "SOROS":          "Soros Fund",
    "TIGER_GLOBAL":   "Tiger Global",
    "COATUE":         "Coatue",
    "BAUPOST":        "Baupost (Klarman)",
    "ELLIOTT":        "Elliott Mgmt",
    "SCION":          "Scion (Burry)",
    # ops 4940: SEC companyName for 0001582202 is "Swiss National
    # Bank". $191B across 2,301 mega-cap names was never a
    # boutique -- it is a central bank's US equity book. Real
    # data, wrong label. Relabelled, not deleted.
    "DURATION":       "Swiss National Bank",
    "POINT72":        "Point72 (Cohen)",
    "LONE_PINE":      "Lone Pine",
}

# Hard-coded CUSIP → ticker overrides for top names where FMP fails or is slow
CUSIP_OVERRIDES = {
    "037833100": ("AAPL", "Apple Inc"),
    "594918104": ("MSFT", "Microsoft Corp"),
    "02079K305": ("GOOGL", "Alphabet Inc Class A"),
    "02079K107": ("GOOG", "Alphabet Inc Class C"),
    "023135106": ("AMZN", "Amazon.com Inc"),
    "67066G104": ("NVDA", "Nvidia Corp"),
    "30303M102": ("META", "Meta Platforms Inc"),
    "88160R101": ("TSLA", "Tesla Inc"),
    "11135F101": ("AVGO", "Broadcom Inc"),
    "92826C839": ("V", "Visa Inc"),
    "57636Q104": ("MA", "Mastercard Inc"),
    "46625H100": ("JPM", "JPMorgan Chase"),
    "060505104": ("BAC", "Bank of America"),
    "949746101": ("WFC", "Wells Fargo"),
    "172967424": ("C", "Citigroup Inc"),
    "00287Y109": ("ABBV", "AbbVie Inc"),
    "478160104": ("JNJ", "Johnson & Johnson"),
    "58933Y105": ("MRK", "Merck & Co"),
    "717081103": ("PFE", "Pfizer Inc"),
    "00206R102": ("T", "AT&T Inc"),
    "92343V104": ("VZ", "Verizon Communications"),
    "30231G102": ("XOM", "ExxonMobil"),
    "166764100": ("CVX", "Chevron Corp"),
    "92189F106": ("VST", "Vistra Corp"),
    "931142103": ("WMT", "Walmart Inc"),
    "20825C104": ("KO", "Coca-Cola Co"),
    "742718109": ("PG", "Procter & Gamble"),
    "84265V105": ("GE", "GE Aerospace"),
    "459200101": ("IBM", "IBM Corp"),
    "00724F101": ("ADBE", "Adobe Inc"),
    "036752103": ("ORCL", "Oracle Corp"),
    "55617P104": ("MA", "Mastercard"),
    "832696405": ("JD", "JD.com"),
    "G87110105": ("STLA", "Stellantis"),
    "017175100": ("ALL", "Allstate Corp"),
    "032037103": ("AMP", "Ameriprise Financial"),
    "02005N100": ("ALLY", "Ally Financial"),
    "025816109": ("AXP", "American Express"),
    "031162100": ("AMGN", "Amgen Inc"),
    "036752103": ("ORCL", "Oracle Corp"),
    "056752108": ("BAX", "Baxter International"),
    "071813109": ("BAC", "Bank of America"),
    "097023105": ("BA", "Boeing Co"),
    "12572Q105": ("CMI", "Cummins Inc"),
    "126650100": ("CVS", "CVS Health"),
    "166764100": ("CVX", "Chevron"),
    "191216100": ("KO", "Coca-Cola Co"),
    "203363101": ("CMCSA", "Comcast Corp"),
    "247361702": ("DAL", "Delta Air Lines"),
    "254687106": ("DIS", "Walt Disney"),
    "278642103": ("EBAY", "eBay Inc"),
    "29355A107": ("ET", "Energy Transfer"),
    "302491303": ("FDX", "FedEx"),
    "316773100": ("FITB", "Fifth Third"),
    "337738108": ("FCX", "Freeport-McMoRan"),
    "369604103": ("GE", "GE Aerospace"),
    "375558103": ("GILD", "Gilead Sciences"),
    "370334104": ("GS", "Goldman Sachs"),
    "375558103": ("GILD", "Gilead Sciences"),
    "446150104": ("HUM", "Humana Inc"),
    "459200101": ("IBM", "IBM"),
    "464287200": ("IVV", "iShares Core S&P 500 ETF"),
    "464287655": ("IBB", "iShares Biotech ETF"),
    "464287200": ("IVV", "iShares Core S&P 500"),
    "478160104": ("JNJ", "Johnson & Johnson"),
    "532457108": ("LLY", "Eli Lilly"),
    "539830109": ("LMT", "Lockheed Martin"),
    "57636Q104": ("MA", "Mastercard"),
    "58155Q103": ("MCD", "McDonald's"),
    "58933Y105": ("MRK", "Merck"),
    "594918104": ("MSFT", "Microsoft"),
    "609207105": ("MS", "Morgan Stanley"),
    "61744J101": ("MS", "Morgan Stanley"),
    "654106103": ("NKE", "Nike"),
    "67066G104": ("NVDA", "Nvidia"),
    "693718108": ("PEP", "PepsiCo"),
    "713448108": ("PEP", "PepsiCo"),
    "742718109": ("PG", "Procter & Gamble"),
    "747525103": ("QCOM", "Qualcomm"),
    "78462F103": ("SPY", "SPDR S&P 500 ETF"),
    "808513105": ("SCHW", "Charles Schwab"),
    "84265V105": ("GE", "GE Aerospace"),
    "853157101": ("SQ", "Block Inc"),
    "87612E106": ("TGT", "Target Corp"),
    "884903105": ("TXN", "Texas Instruments"),
    "888559302": ("TMUS", "T-Mobile US"),
    "893830409": ("TMO", "Thermo Fisher"),
    "92343V104": ("VZ", "Verizon"),
    "924016105": ("V", "Visa"),
    "927804103": ("VOO", "Vanguard S&P 500"),
    "931142103": ("WMT", "Walmart"),
    "94106L109": ("WBA", "Walgreens Boots"),
    "94755P101": ("WCN", "Waste Connections"),
    "98138H101": ("WYNN", "Wynn Resorts"),
    # Berkshire's known top holdings + common 13F names
    "025816109": ("AXP", "American Express"),
    "191216100": ("KO", "Coca-Cola"),
    "20825C104": ("COP", "ConocoPhillips"),
    "532457108": ("LLY", "Eli Lilly"),
    "742718109": ("PG", "Procter & Gamble"),
    "713448108": ("PEP", "PepsiCo"),
    "742737109": ("PG", "Procter & Gamble"),  # alt cusip
    "92345Y106": ("VRTX", "Vertex Pharmaceuticals"),
    "92556H206": ("VICI", "VICI Properties"),
    "743315103": ("PM", "Philip Morris"),
    "740189105": ("PPG", "PPG Industries"),
    "733174100": ("POOL", "Pool Corp"),
    "722816107": ("PNC", "PNC Financial"),
    "709599105": ("PFE", "Pfizer"),  # alt
    "67103H107": ("OXY", "Occidental Petroleum"),
    "655664408": ("NOC", "Northrop Grumman"),
    "654106103": ("NKE", "Nike"),
    "63938C108": ("NFLX", "Netflix"),
    "615369105": ("MCO", "Moody's"),
    "60855R100": ("MOH", "Molina Healthcare"),
    "60628P303": ("MMM", "3M Company"),
    "59491610Z": ("MSFT", "Microsoft"),  # alt
    "58155Q103": ("MCD", "McDonald's"),
    "574599106": ("MSI", "Motorola Solutions"),
    "55354G100": ("MMC", "Marsh McLennan"),
    "54153E105": ("LLY", "Eli Lilly"),  # alt
    "509151107": ("LMT", "Lockheed Martin"),
    "501797309": ("LRCX", "Lam Research"),
    "493267108": ("KEYS", "Keysight Technologies"),
    "478366107": ("JNPR", "Juniper"),
    "459200101": ("IBM", "IBM"),
    "44891N208": ("HUBS", "HubSpot"),
    "443510607": ("HUM", "Humana"),
    "437076102": ("HD", "Home Depot"),
    "404119109": ("HCA", "HCA Healthcare"),
    "37733W105": ("GLW", "Corning"),
    "369604103": ("GE", "General Electric"),  # alt
    "369550108": ("HCA", "HCA Healthcare"),
    "353484103": ("FFIV", "F5 Networks"),
    "344849104": ("FCX", "Freeport-McMoRan"),
    "30303M102": ("META", "Meta Platforms"),
    "29786A106": ("FAST", "Fastenal"),
    "28176E108": ("EBAY", "eBay"),
    "278642103": ("EA", "Electronic Arts"),
    "247361702": ("DE", "Deere"),
    "24906P109": ("DHR", "Danaher"),
    "247203802": ("DEO", "Diageo"),
    "166764100": ("CVX", "Chevron"),
    "172967424": ("C", "Citigroup"),  # alt
    "172967101": ("C", "Citigroup"),
    "169656105": ("CHKP", "Check Point"),
    "164045100": ("CHTR", "Charter Communications"),
    "1592525095": ("CHWY", "Chewy"),
    "12572Q105": ("CME", "CME Group"),
    "125509106": ("CI", "Cigna"),
    "125896100": ("CMS", "CMS Energy"),
    "126650100": ("CVS", "CVS Health"),
    "126408103": ("CSX", "CSX Corporation"),
    "127190304": ("CAH", "Cardinal Health"),
    "108102206": ("BMY", "Bristol-Myers Squibb"),
    "097023105": ("BA", "Boeing"),
    "075887109": ("BSX", "Boston Scientific"),
    "071813109": ("BKNG", "Booking Holdings"),
    "06367W103": ("BK", "BNY Mellon"),
    "045327103": ("APH", "Amphenol"),
    "032654105": ("AMP", "Ameriprise Financial"),
    "037411105": ("APD", "Air Products"),
    "030490103": ("AKAM", "Akamai"),
    "025537101": ("AME", "Ametek"),
    "00724F101": ("ADBE", "Adobe"),
    "00191U102": ("AAPL", "Apple Inc"),  # alt sometimes
    "00130H105": ("ALB", "Albemarle"),
    "00079N105": ("AAP", "Advance Auto Parts"),
    # Common ETF / fund holdings
    "78462F103": ("SPY", "SPDR S&P 500"),
    "464287200": ("IWM", "iShares Russell 2000"),
    "464287465": ("IVV", "iShares Core S&P 500"),
    "46428P457": ("AGG", "iShares Aggregate Bond"),
    "464287317": ("EFA", "iShares MSCI EAFE"),
    "464287481": ("EEM", "iShares MSCI Emerging Markets"),
    "46090E103": ("ICLN", "iShares Global Clean Energy"),
    "46428793": ("IBB", "iShares Biotech"),
    "46137V357": ("IEF", "iShares 7-10 Yr Treasury"),
}


def _fetch(url, timeout=20):
    req = urllib.request.Request(url, headers={
        "User-Agent": USER_AGENT, "Accept": "*/*",
    })
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def get_s3_json(key, default=None):
    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
        return json.loads(obj["Body"].read())
    except Exception:
        return default


def put_s3_json(key, body):
    s3.put_object(
        Bucket=S3_BUCKET, Key=key,
        Body=json.dumps(body, default=str).encode(),
        ContentType="application/json", CacheControl="no-cache",
    )


def get_filing_index_dir(cik: str, accession: str):
    """Return the SEC archive directory URL for a filing."""
    cik_int = str(int(cik))
    acc_clean = accession.replace("-", "")
    return f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{acc_clean}/"


def _has_info_table(text: str) -> bool:
    """Check if XML contains an infoTable element under any namespace prefix.
    Matches: <infoTable, <ns1:infoTable, <n1:infoTable, <abc:infoTable, etc.
    """
    return bool(re.search(r"<(\w+:)?infoTable\b", text))


def find_infotable_xml(filing_dir: str):
    """Locate the infotable XML in a 13F filing directory.

    Returns (url, xml_text), or (None, None).

    Strategy:
      1. Try filing_dir/infotable.xml directly (standard SEC filename)
      2. Else fetch index.json + iterate xml files until one has <infoTable>
      3. Fallback to primary_doc.xml in case it's combined
    """
    # Step 1: try infotable.xml directly (the standard filename)
    direct_url = filing_dir + "infotable.xml"
    try:
        text = _fetch(direct_url, timeout=15).decode("utf-8", errors="ignore")
        if _has_info_table(text):
            return direct_url, text
    except Exception:
        pass   # fall through

    # Step 2: walk index.json
    try:
        raw = _fetch(filing_dir + "index.json")
        idx = json.loads(raw.decode("utf-8"))
        items = idx.get("directory", {}).get("item", [])
        xml_files = [i.get("name", "") for i in items if i.get("name", "").endswith(".xml")]

        # Probe each in order, skipping primary_doc and any we've already tried
        for name in xml_files:
            if name == "primary_doc.xml" or name == "infotable.xml":
                continue
            url = filing_dir + name
            try:
                text = _fetch(url, timeout=15).decode("utf-8", errors="ignore")
                if _has_info_table(text):
                    return url, text
            except Exception:
                continue

        # Step 3: fallback to primary_doc.xml
        if "primary_doc.xml" in xml_files:
            url = filing_dir + "primary_doc.xml"
            text = _fetch(url, timeout=15).decode("utf-8", errors="ignore")
            if _has_info_table(text):
                return url, text
    except Exception as e:
        print(f"  index probe fail {filing_dir}: {e}")
    return None, None


def parse_infotable(xml_text: str):
    """Parse infotable XML into list of position dicts.

    Returns: [{name, cusip, value_usd, shares, share_type}, ...]
    Note: <value> is in THOUSANDS per SEC instructions; we multiply by 1000.

    Handles two namespace patterns commonly seen in SEC 13F filings:
      Pattern A: prefixed namespaces (<ns1:infoTable>)
      Pattern B: default namespace (xmlns="..." on root, plain <infoTable>)

    Strategy: aggressively strip ALL namespace declarations and prefixes
    so ElementTree treats elements as bare tags.
    """
    # Step 1: strip namespace prefixes from element tags (ns1:foo → foo)
    cleaned = re.sub(r"<(/?)\w+:", r"<\1", xml_text)
    # Step 2: strip default namespace declarations from any element
    # so ET.iter("infoTable") matches without {namespace}infoTable.
    cleaned = re.sub(r'\s+xmlns(:\w+)?="[^"]*"', "", cleaned)
    # Step 3: strip prefixed attributes (xsi:schemaLocation, etc.) that
    # would now be "unbound" since their namespace declaration is gone.
    # Match attribute names like `xsi:schemaLocation="..."` inside tags.
    cleaned = re.sub(r'\s+\w+:\w+="[^"]*"', "", cleaned)

    positions = []
    _unit_votes = []          # ops 4937: filing-wide units vote
    try:
        root = ET.fromstring(cleaned)
    except ET.ParseError as e:
        print(f"  parse fail: {e}")
        return positions

    # Find all infoTable elements (now namespace-free)
    for it in root.iter("infoTable"):
        try:
            name = (it.findtext("nameOfIssuer") or "").strip()
            title = (it.findtext("titleOfClass") or "").strip()
            cusip = (it.findtext("cusip") or "").strip().upper()
            value_str = it.findtext("value") or "0"
            shrs_node = it.find("shrsOrPrnAmt")
            shares = "0"
            stype = "SH"
            if shrs_node is not None:
                shares = (shrs_node.findtext("sshPrnamt") or "0").strip()
                stype = (shrs_node.findtext("sshPrnamtType") or "SH").strip()
            put_call = (it.findtext("putCall") or "").strip().upper() or None  # ops 3279

            # SEC 13F-HR <value>: documented as "in thousands of dollars" but
            # many filers report whole dollars. Auto-detect by sanity-checking
            # the implied per-share price.
            value_int = int(float(value_str))
            shares_int = int(float(shares))
            # ops 4937: units are a property of the FILING, not the row.
            # Deciding per row let odd share counts flip the guess, so a
            # handful of rows in an otherwise-dollars filing got x1000
            # (GOSS $2.6B on a ~$300M cap, XRX $4.1B, HTZ $8.6B). The
            # per-row vote is now COLLECTED here and applied to the whole
            # filing after the loop, by majority.
            value_usd = value_int   # provisional; re-decided post-loop
            if shares_int > 0 and value_int > 0:
                _pt = (value_int * 1000) / shares_int
                _pd = value_int / shares_int
                _t_ok = 0.5 <= _pt <= 5000
                _d_ok = 0.5 <= _pd <= 5000
                if _t_ok and not _d_ok:
                    _unit_votes.append(1000)
                elif _d_ok and not _t_ok:
                    _unit_votes.append(1)
                elif _d_ok and _t_ok:
                    _unit_votes.append(
                        1 if abs(_pd - 50) < abs(_pt - 50) else 1000)

            if not name or not cusip:
                continue
            positions.append({
                "name": name,
                "title": title,
                "cusip": cusip,
                "value_usd": value_usd,
                "shares": shares_int,
                "share_type": stype,
                "put_call": put_call,
            })
        except (ValueError, TypeError, AttributeError):
            continue

    # Multiple infoTable rows can exist for the same name+cusip (different
    # voting authority configurations). Collapse to one per cusip.
    by_cusip = defaultdict(lambda: {
        "name": "", "title": "", "cusip": "",
        "value_usd": 0, "shares": 0, "share_type": "SH",
        "put_call": None,
    })
    # ops 4937: apply ONE units decision to the whole filing. Majority of
    # the per-row votes wins; ties and empty votes fall back to dollars
    # (the SEC post-2023 norm). This is what kills the x1000 outliers —
    # a filing is either in thousands or it is not.
    if _unit_votes:
        _mult = 1000 if _unit_votes.count(1000) > _unit_votes.count(1) else 1
    else:
        _mult = 1
    if _mult != 1:
        for _p in positions:
            _p["value_usd"] = _p["value_usd"] * _mult
    for p in positions:
        key = (p["cusip"], p.get("put_call") or "")  # ops 3279c
        agg = by_cusip[key]
        agg["name"] = p["name"]
        agg["title"] = p["title"]
        agg["cusip"] = p["cusip"]
        agg["value_usd"] += p["value_usd"]
        agg["shares"] += p["shares"]
        agg["share_type"] = p["share_type"]
        agg["put_call"] = p.get("put_call")

    return list(by_cusip.values())


def cusip_to_ticker(cusip: str, name: str):
    """Resolve CUSIP → ticker via override map.

    NOTE: FMP API lookups were originally used as fallback but were causing
    Lambda timeouts (each call ~200-500ms × thousands of CUSIPs per run).
    Now we only resolve via the static override map (94 top names) during
    Lambda execution. Tickers for positions outside the override map are
    null, and the frontend displays the issuer name instead. This keeps
    the Lambda fast and reliable; ticker resolution can be done lazily
    on-demand for the few that matter (top positions per fund).
    """
    if cusip in CUSIP_OVERRIDES:
        ticker, full_name = CUSIP_OVERRIDES[cusip]
        return ticker, full_name
    return None, name


US_EXCHANGES = {"NYSE", "NASDAQ", "AMEX", "NYSEARCA", "BATS", "OTC",
                "PNK", "NMS", "NGS", "NCM", "ASE", "ARCA"}   # ops 4936


_FIGI_MASTER = {"loaded": False, "by_cusip": {}}


def _figi_master_by_cusip():
    """data/symbology/master.json (OpenFIGI-mapped, SEC CUSIP spine) indexed by cusip -- consumers read the master
    first so OpenFIGI is not hammered per engine (ops 5579)."""
    if _FIGI_MASTER["loaded"]:
        return _FIGI_MASTER["by_cusip"]
    _FIGI_MASTER["loaded"] = True
    try:
        doc = json.loads(s3.get_object(Bucket=S3_BUCKET, Key="data/symbology/master.json")["Body"].read())
        recs = doc.get("by_ticker") or doc.get("tickers") or {}
        for tk, r in recs.items():
            if isinstance(r, dict) and r.get("cusip") and r.get("figi"):
                _FIGI_MASTER["by_cusip"][str(r["cusip"]).upper()] = {"ticker": tk, "name": r.get("name") or "", "figi": r["figi"]}
    except Exception:
        pass
    return _FIGI_MASTER["by_cusip"]


def cusip_to_ticker_via_figi(cusip: str, name: str):
    """SECOND resolver (after SEC/FMP): the symbology master, then one paced OpenFIGI ID_CUSIP mapping. Output is
    ticker/name/figi only -- OpenFIGI never supplies CUSIP/ISIN. Unresolved stays unresolved; nothing is invented."""
    hit = _figi_master_by_cusip().get(str(cusip).upper())
    if hit:
        return hit["ticker"], hit["name"] or name, "symbology-master"
    try:
        from managed_secret import managed_secret
        key = managed_secret(("OPENFIGI_API_KEY", "OPENFIGI_KEY"), ("/justhodl/openfigi/api-key",))
    except Exception:
        key = ""
    if not key:
        return None, name, None
    try:
        body = json.dumps([{"idType": "ID_CUSIP", "idValue": cusip}]).encode()
        req = urllib.request.Request("https://api.openfigi.com/v3/mapping", data=body, method="POST",
                                     headers={"X-OPENFIGI-APIKEY": key, "Content-Type": "application/json", "User-Agent": "JustHodl/13f"})
        with urllib.request.urlopen(req, timeout=12) as r:
            out = json.loads(r.read().decode())
        data = (out[0].get("data") or []) if isinstance(out, list) and out and isinstance(out[0], dict) else []
        us = [d for d in data if str(d.get("exchCode") or "") == "US"] or data
        if us and us[0].get("ticker"):
            return str(us[0]["ticker"]).upper(), us[0].get("name") or name, "openfigi"
    except Exception:
        pass
    return None, name, None


def cusip_to_ticker_via_fmp(cusip: str, name: str):
    """Optional FMP lookup for individual cusips.
    Used during async resolve, NOT during parse. Returns (ticker, name) or (None, name).
    """
    if not FMP_KEY:
        return None, name
    try:
        url = f"https://financialmodelingprep.com/stable/cusip?cusip={cusip}&apikey={FMP_KEY}"
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=8) as r:
            data = json.loads(r.read())
        if isinstance(data, list) and data:
            t = data[0].get("ticker") or data[0].get("symbol")
            if t:
                return t.upper(), data[0].get("company") or name
    except Exception:
        pass
    # ops 3278: name-search fallback ladder — many small caps miss the
    # cusip endpoint (ARGAN class). Validate by first significant word.
    try:
        words = [w for w in re.sub(r"[^A-Za-z ]", " ", name or "")
                 .split() if len(w) >= 4][:3]
        if words:
            q = urllib.parse.quote(" ".join(words[:2]))
            for ep in ("search-name", "search-symbol"):
                try:
                    u2 = (f"https://financialmodelingprep.com/stable/"
                          f"{ep}?query={q}&limit=3&apikey={FMP_KEY}")
                    rq = urllib.request.Request(
                        u2, headers={"User-Agent": USER_AGENT})
                    with urllib.request.urlopen(rq, timeout=8) as r2:
                        cand = json.loads(r2.read())
                    for c in (cand or []):
                        nm2 = str(c.get("name") or c.get("company")
                                  or "").upper()
                        sym = str(c.get("symbol") or "").upper()
                        exch = str(c.get("exchangeShortName")
                                   or c.get("exchange") or "").upper()
                        # ops 4936 GATE A — a 13F can only hold US-listed
                        # securities. Reject crypto/forex/foreign outright.
                        if exch and exch not in US_EXCHANGES:
                            continue
                        if (sym.endswith("USD") or sym.endswith("USDT")
                                or "." in sym or "-" in sym
                                or not sym.isalpha() or len(sym) > 5):
                            continue
                        # ops 4936 GATE B — require TWO significant words to
                        # match, not one. One-word matching is what let
                        # "CPAY" resolve to F N B / PG&E / SLM / ODP.
                        hits = sum(1 for w in words if w.upper() in nm2)
                        if hits < min(2, len(words)):
                            continue
                        return (sym, c.get("name") or name)
                except Exception:
                    continue
    except Exception:
        pass
    return None, name


def parse_one_fund(fund_key: str, cik: str, latest_filing: dict, prior_filing: dict = None):
    """Parse a fund's latest filing + compare to prior. Returns full output dict."""
    accession = latest_filing.get("accession")
    if not accession:
        return {"fund_key": fund_key, "error": "no_accession"}

    # Cache check — version-tagged so unit fixes invalidate old cache
    PARSER_VERSION = "v6"   # ops 4941: FLUSH — v5 caches were written
    # during the 4936 run, BEFORE the 4937/4938 collision purge, and the
    # cache stores each position WITH its resolved ticker. So every
    # per-fund card kept rendering pre-fix tickers (ICLN->"INVESCO QQQ
    # TR", CPAY->"PG&E CORP", ORCL->"ELEVANCE HEALTH") and the phantom
    # -$23.80B ICLN most-sold row survived every later fix. Fixing a
    # resolver does nothing if the cache still holds its old answers.
    cache_key = f"{S3_CACHE_PREFIX}{fund_key}/{accession.replace('-', '')}_{PARSER_VERSION}.json"
    cached = get_s3_json(cache_key)
    if cached and cached.get("positions") and cached.get("parser_version") == PARSER_VERSION:
        positions = cached["positions"]
        print(f"  {fund_key}: using cached positions ({len(positions)})")
    else:
        # Parse fresh
        filing_dir = get_filing_index_dir(cik, accession)
        url, xml_text = find_infotable_xml(filing_dir)
        if not xml_text:
            return {"fund_key": fund_key, "error": "infotable_not_found"}
        positions = parse_infotable(xml_text)
        if not positions:
            return {"fund_key": fund_key, "error": "parse_returned_empty"}

        # Resolve tickers
        for p in positions:
            ticker, full_name = cusip_to_ticker(p["cusip"], p["name"])
            p["ticker"] = ticker
            p["resolved_name"] = full_name

        # Cache
        try:
            put_s3_json(cache_key, {
                "fund_key": fund_key,
                "accession": accession,
                "parser_version": PARSER_VERSION,
                "positions": positions,
                "cached_at": datetime.now(timezone.utc).isoformat(),
            })
        except Exception as e:
            print(f"  cache write fail {fund_key}: {e}")

    # Compute portfolio totals
    equity_rows = [p for p in positions
                   if not p.get("put_call")]   # ops 3279c
    total_value = sum(p.get("value_usd", 0) for p in equity_rows)

    # Sort by value desc and assign pct_of_portfolio
    positions.sort(key=lambda p: -p.get("value_usd", 0))
    for p in positions:
        p["pct_of_portfolio"] = round(100 * p["value_usd"] / max(total_value, 1), 2)

    # Compute changes vs prior filing
    prior_positions = []
    if prior_filing and prior_filing.get("accession"):
        prior_acc = prior_filing["accession"]
        prior_cache_key = f"{S3_CACHE_PREFIX}{fund_key}/{prior_acc.replace('-', '')}_{PARSER_VERSION}.json"
        prior_cached = get_s3_json(prior_cache_key)
        if prior_cached and prior_cached.get("parser_version") == PARSER_VERSION:
            prior_positions = prior_cached.get("positions", [])
        else:
            # Parse prior on-the-fly
            prior_dir = get_filing_index_dir(cik, prior_acc)
            _, prior_xml = find_infotable_xml(prior_dir)
            if prior_xml:
                prior_positions = parse_infotable(prior_xml)
                for p in prior_positions:
                    ticker, full_name = cusip_to_ticker(p["cusip"], p["name"])
                    p["ticker"] = ticker
                    p["resolved_name"] = full_name
                # Cache
                try:
                    put_s3_json(prior_cache_key, {
                        "fund_key": fund_key,
                        "accession": prior_acc,
                        "parser_version": PARSER_VERSION,
                        "positions": prior_positions,
                        "cached_at": datetime.now(timezone.utc).isoformat(),
                    })
                except Exception:
                    pass

    prior_by_cusip = {p["cusip"]: p for p in prior_positions}

    # Tag each position with change vs prior
    new_pos, exits, adds, trims, holds = [], [], [], [], []
    for p in positions:
        if p.get("put_call"):            # ops 3280: options aside
            p["change"] = "OPTION"
            continue
        prior = prior_by_cusip.get(p["cusip"])
        if not prior:
            p["change"] = "NEW"
            p["prior_value"] = 0
            p["value_delta_pct"] = None
            new_pos.append(p)
        else:
            prior_val = prior.get("value_usd", 0)
            cur_val = p["value_usd"]
            if prior_val > 0:
                delta_pct = (cur_val - prior_val) / prior_val * 100
            else:
                delta_pct = 0
            p["prior_value"] = prior_val
            p["value_delta_pct"] = round(delta_pct, 2)
            if delta_pct > 5:
                p["change"] = "ADD"
                adds.append(p)
            elif delta_pct < -5:
                p["change"] = "TRIM"
                trims.append(p)
            else:
                p["change"] = "HOLD"
                holds.append(p)

    # EXITS = in prior but not in current
    cur_cusips = {p["cusip"] for p in positions}
    for prior_p in prior_positions:
        if prior_p["cusip"] not in cur_cusips:
            exit_entry = {**prior_p, "change": "EXIT", "value_usd": 0,
                         "shares": 0, "prior_value": prior_p.get("value_usd", 0)}
            exits.append(exit_entry)

    return {
        "fund_key": fund_key,
        "fund_name": FUND_DISPLAY_NAMES.get(fund_key, fund_key),
        "filed_at": latest_filing.get("filed_at"),
        "period_of_report": latest_filing.get("period_of_report"),
        "accession": accession,
        "n_positions": len(positions),
        "total_value_usd": total_value,
        "positions": positions,
        "top_positions": positions[:25],
        "changes_summary": {
            "new": sorted(new_pos, key=lambda p: -p["value_usd"])[:15],
            "exits": sorted(exits, key=lambda p: -p["prior_value"])[:15],
            "adds": sorted(adds, key=lambda p: -p["value_usd"])[:15],
            "trims": sorted(trims, key=lambda p: -(p["prior_value"] - p["value_usd"]))[:15],
            "n_new": len(new_pos),
            "n_exits": len(exits),
            "n_adds": len(adds),
            "n_trims": len(trims),
            "n_holds": len(holds),
        },
    }


CUSIP_MAP_KEY = "data/13f-cusip-map.json"
ANCHORS_KEY = "data/13f-price-anchors.json"


def _fmp_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=6) as r:
        return json.loads(r.read())


def _hist_closes(sym, frm):
    """Daily closes {date: close} via stable ladder."""
    for u in (
        f"https://financialmodelingprep.com/stable/historical-price-"
        f"eod/light?symbol={sym}&from={frm}&apikey={FMP_KEY}",
        f"https://financialmodelingprep.com/stable/historical-price-"
        f"eod/full?symbol={sym}&from={frm}&apikey={FMP_KEY}",
    ):
        try:
            d = _fmp_json(u)
            rows = d if isinstance(d, list) else                 (d or {}).get("historical") or []
            out = {r["date"]: float(r.get("close") or r.get("price"))
                   for r in rows if r.get("date")
                   and (r.get("close") or r.get("price"))}
            if out:
                return out
        except Exception:
            continue
    return {}


def _close_le(closes, date_str):
    ks = [k for k in closes if k <= date_str]
    return closes[max(ks)] if ks else None


def _batch_quotes(symbols):
    out = {}
    for i in range(0, len(symbols), 100):
        chunk = ",".join(symbols[i:i + 100])
        for u in (
            f"https://financialmodelingprep.com/stable/batch-quote"
            f"?symbols={chunk}&apikey={FMP_KEY}",
            f"https://financialmodelingprep.com/stable/quote"
            f"?symbol={chunk}&apikey={FMP_KEY}",
        ):
            try:
                d = _fmp_json(u)
                if isinstance(d, list) and d:
                    for r in d:
                        sy = str(r.get("symbol") or "").upper()
                        px = r.get("price") or r.get("previousClose")
                        if sy and px:
                            out[sy] = float(px)
                    break
            except Exception:
                continue
        time.sleep(0.12)
    return out


def _ph(label, t0):
    import time as _t
    print(f"[13f] phase {label}: {int(_t.time() - t0)}s")
    return _t.time()


def compute_performance(fund_results, by_ticker):
    """ops 3279: 13F clone returns — value-weighted MTD/QTD/YTD per
    manager vs SPY / IEF (US-10Y proxy) / BTCUSD. Anchors cached per
    period; current prices batched. Honest: static-since-filing clone,
    longs only, coverage shown."""
    from datetime import date as _d
    today = _d.today()
    y0 = f"{today.year - 1}-12-31"
    qm = (today.month - 1) // 3 * 3
    q0 = (f"{today.year}-{qm:02d}-30" if qm in (6, 9)
          else f"{today.year}-{qm:02d}-31" if qm in (3, 12)
          else y0) if qm else y0
    pm = today.month - 1
    m0 = (f"{today.year}-{pm:02d}-30" if pm in (4, 6, 9, 11)
          else f"{today.year}-{pm:02d}-28" if pm == 2
          else f"{today.year}-{pm:02d}-31") if pm else y0
    need = sorted({y0, q0, m0})
    import time as _tt
    _t0 = _tt.time()
    anch = get_s3_json(ANCHORS_KEY) or {}
    _t0 = _ph("anchors-load", _t0)

    weights = {}
    for fd in fund_results:
        if fd.get("error"):
            continue
        tot = fd.get("total_value_usd") or 0
        if not tot:
            continue
        w = {}
        for pos in fd.get("positions", []):
            # truth-layer ops4969: option notionals do NOT belong in the
            # clone weight set — Scion's $912M of PLTR calls over a $68M
            # share book printed coverage 2027%. Shares-only, as the
            # methodology footer always claimed.
            if (pos.get("put_call") or pos.get("putCall") or ""):
                continue
            tk = (pos.get("ticker") or "").upper()
            if tk and tk.isalpha() and len(tk) <= 6:
                w[tk] = w.get(tk, 0) + (pos.get("value_usd") or 0) / tot
        weights[fd["fund_key"]] = w

    bench = ["SPY", "IEF", "BTCUSD"]
    wsum = {}
    for w in weights.values():
        for t, x in w.items():
            wsum[t] = wsum.get(t, 0) + x
    uni = bench + sorted((t for t in wsum if t not in bench),
                         key=lambda t: -wsum[t])
    fetched = 0
    ANCHOR_BUDGET = 120          # ops 3280: 900s ceiling — converge
    for tk in uni:               # across runs, heaviest first
        e = anch.get(tk) or {}
        if all(d in e for d in need):
            continue
        if fetched >= ANCHOR_BUDGET and tk not in bench:
            continue
        fetched += 1
        cl = _hist_closes(tk, f"{today.year - 1}-12-15")
        time.sleep(0.1)
        for d in need:
            v = _close_le(cl, d)
            if v:
                e[d] = v
        anch[tk] = e
    _t0 = _ph("anchors-fetch", _t0)
    live = _batch_quotes(uni)
    _t0 = _ph("quotes", _t0)
    for tk, px in live.items():
        anch.setdefault(tk, {})["last"] = px
    try:
        s3.put_object(Bucket=S3_BUCKET, Key=ANCHORS_KEY,
                      Body=json.dumps(anch),
                      ContentType="application/json")
    except Exception:
        pass

    def ret(tk, d0):
        e = anch.get(tk) or {}
        a, b = e.get(d0), e.get("last")
        return (b / a - 1) * 100 if a and b else None

    def fund_perf(w):
        out = {}
        for lbl, d0 in (("mtd", m0), ("qtd", q0), ("ytd", y0)):
            num = den = 0.0
            for tk, wt in w.items():
                r = ret(tk, d0)
                if r is not None:
                    num += wt * r
                    den += wt
            out[lbl] = round(num / den, 2) if den >= 0.5 else None
            if lbl == "ytd":
                out["coverage_pct"] = round(100 * den, 1)
        return out

    perf = {"anchors": {"m0": m0, "q0": q0, "y0": y0},
            "note": ("13F clone: value-weighted disclosed longs, "
                     "static since filing; not fund NAV"),
            "benchmarks": {b: {"mtd": ret(b, m0) and
                               round(ret(b, m0), 2),
                               "qtd": ret(b, q0) and
                               round(ret(b, q0), 2),
                               "ytd": ret(b, y0) and
                               round(ret(b, y0), 2)}
                           for b in bench},
            "by_fund": {fk: fund_perf(w)
                        for fk, w in weights.items()},
            "anchors_fetched": fetched,
            "anchors_pending": sum(
                1 for t in uni
                if not all(d in (anch.get(t) or {})
                           for d in need))}
    print(f"[13f] perf: {fetched} anchor fetches, "
          f"{len(live)} live quotes")
    return perf



_STOP = {"INC", "CORP", "CO", "COM", "LTD", "PLC", "SA", "NEW",
         "CL", "CLASS", "A", "B", "THE", "HOLDINGS", "HLDGS",
         "GROUP", "GRP", "COMPANY", "CORPORATION", "TRUST"}


def _norm_name(n):
    """ops 3297b: expand SEC 13F abbreviations so OCCIDENTAL PETE
    matches Occidental Petroleum, etc., then strip suffix noise."""
    ABBR = {"PETE": "PETROLEUM", "HLDGS": "HOLDINGS", "HLDG":
            "HOLDING", "INTL": "INTERNATIONAL", "SVCS": "SERVICES",
            "SVC": "SERVICE", "MTRS": "MOTORS", "FINL": "FINANCIAL",
            "PWR": "POWER", "RES": "RESOURCES", "GRP": "GROUP",
            "LABS": "LABORATORIES", "PLATFMS": "PLATFORMS",
            "COMMUNS": "COMMUNICATIONS", "TECHNOL": "TECHNOLOGIES",
            "SEMICONDUCT": "SEMICONDUCTOR", "MFG": "MANUFACTURING",
            "PRODS": "PRODUCTS", "SYS": "SYSTEMS", "ENTMT":
            "ENTERTAINMENT", "BANCORP": "BANCORP", "CTRS": "CENTERS",
            "PPTYS": "PROPERTIES", "AMERN": "AMERICAN", "GENL":
            "GENERAL", "NATL": "NATIONAL", "STD": "STANDARD"}
    toks = re.sub(r"[^A-Z0-9 ]", " ", (n or "").upper()).split()
    toks = [ABBR.get(t, t) for t in toks]
    DROP = {"INC", "CORP", "CO", "LTD", "PLC", "SA", "NV", "AG",
            "DEL", "NEW", "THE", "CL", "A", "B", "C", "COM",
            "SHS", "ADR", "ADS", "SPONSORED", "COMPANY",
            "CORPORATION", "INCORPORATED", "LIMITED"}
    out = [t for t in toks if t not in DROP]
    return " ".join(out[:4])


def _sec_titles(m):
    """ops 3278c: SEC company_tickers.json = authoritative US
    name→ticker (kills FMP name-collisions like ARGAN INC→ARLLF).
    Cached daily inside the cusip-map doc."""
    import time as _t
    sec = m.get("_sec") or {}
    # ops 4938: cache must carry bytick too; v1 blobs lack it -> refetch.
    if _t.time() - float(sec.get("at") or 0) < 86400             and sec.get("byname") and sec.get("bytick"):
        return sec["byname"]
    try:
        req = urllib.request.Request(
            "https://www.sec.gov/files/company_tickers.json",
            headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=20) as r:
            data = json.loads(r.read())
        byname, bytick = {}, {}
        for v in (data or {}).values():
            t = str(v.get("ticker") or "").upper()
            nm = _norm_name(v.get("title"))
            if t and nm and nm not in byname:
                byname[nm] = t
            if t and nm:
                bytick.setdefault(t, nm)      # ops 4938: reverse authority
        m["_sec"] = {"at": _t.time(), "byname": byname, "bytick": bytick}
        print(f"[13f] SEC titles loaded: {len(byname)}")
        return byname
    except Exception as e:
        print(f"[13f] SEC titles fetch failed: {e}")
        return sec.get("byname") or {}


# ── ops 4937 ────────────────────────────────────────────────────────
SRC_RANK = {"fmp-profile": 3, "sec": 3, "figi": 2, "fmp": 1}  # high wins


def _purge_collisions(m, fmp_budget=0):
    """A ticker may be claimed by exactly ONE cusip. Anything else is a
    resolution error.

    Why this exists: ops 4936 tightened the FMP fallback so NEW lookups
    can't invent a ticker, but the persisted map is cusip-keyed and the
    resolver skips any cusip that already carries a ticker
    (`if e.get("ticker") and src != "fmp-loose": continue`). Every wrong
    answer the old loose ladder ever wrote was therefore FROZEN IN
    FOREVER. Live proof on 2026-08-20, one page: ticker CPAY rendered as
    F N B Corp, PG&E, SLM and The ODP Corp; ORCL rendered as Elevance;
    ICLN rendered as Invesco QQQ and manufactured a phantom -$23.80B
    "most sold" row.

    Resolution: keep the single most authoritative claimant
    (sec > figi > fmp; ties broken by the longer/more specific name),
    demote every other claimant to unresolved so the next pass re-reads
    it from SEC/OpenFIGI. An unresolved cusip is honest; a confidently
    wrong ticker ranks on a board and gets traded.
    """
    import time as _t2                      # truth-layer ops4969
    bytick = ((m.get("_sec") or {}).get("bytick")) or {}
    by_t = {}
    for cu, e in m.items():
        if not isinstance(e, dict):
            continue
        t = (e.get("ticker") or "").upper()
        if t:
            by_t.setdefault(t, []).append(cu)
    purged = 0
    unadjudicated = []
    fmp_cand = []
    for t, cus in by_t.items():
        if len(cus) < 2:
            continue
        # ops 4938: WHO WINS the ticker is decided by SEC's own title for
        # that ticker, not by name length. The 4937 tiebreak was
        # (src_rank, len(name)) -- so a longer WRONG name beat the correct
        # short one and the real cusip got demoted. Live damage: UBER,
        # BRK-B, SE, MKSI, BILL, RIVN, BRKR all lost their own tickers and
        # the unresolved bucket went $4.7B -> $70.7B.
        sec_nm = bytick.get(t) or ""
        sec_tok = set(sec_nm.split())

        def _score(c):
            nm = _norm_name(m[c].get("name") or "")
            overlap = len(sec_tok & set(nm.split())) if sec_tok else 0
            exact = 1 if ((sec_nm and nm == sec_nm)
                          or m[c].get("src") == "fmp-profile") else 0
            return (exact, overlap, SRC_RANK.get(m[c].get("src"), 0),
                    len(m[c].get("name") or ""))

        cus.sort(key=_score, reverse=True)
        if not sec_tok:
            # SEC cannot adjudicate this ticker (ETFs, dead names) —
            # truth-layer ops4969: hand it to the FMP profile round-trip
            # below instead of leaving the poison frozen in forever.
            fmp_cand.append((t, list(cus)))
            continue
        top = _score(cus[0])
        _tied = False
        for c in cus[1:]:
            # demote only where the winner is DEMONSTRABLY the better
            # match. Equal evidence is not evidence.
            if _score(c)[:2] >= top[:2]:
                _tied = True
                break
        if _tied:
            fmp_cand.append((t, list(cus)))
            continue
        for c in cus[1:]:
            m[c] = {"ticker": None, "name": m[c].get("name"),
                    "src": "purged-collision", "tried_at": 0}
            purged += 1
    # ── truth-layer ops4969: FMP profile round-trip — the authority SEC
    # lacks. The profile's own cusip for ticker t decides which claimant
    # IS t; every other claimant is demoted. If the real owner filed
    # under a cusip none of them carry, ALL claimants are wrong and the
    # verified owner gets the map entry. Verdicts cached 7d in m["_adj"].
    adj = m.get("_adj") or {}
    _tnow = _t2.time()
    fmp_used = 0
    for t, cus in fmp_cand:
        v = adj.get(t) or {}
        pcu = v.get("cusip")
        if _tnow - float(v.get("at") or 0) > 7 * 86400:
            pcu = None
        if pcu is None and fmp_used < fmp_budget and FMP_KEY:
            fmp_used += 1
            try:
                u = ("https://financialmodelingprep.com/stable/profile"
                     "?symbol=%s&apikey=%s" % (t, FMP_KEY))
                rows = json.loads(urllib.request.urlopen(
                    urllib.request.Request(
                        u, headers={"User-Agent": USER_AGENT}),
                    timeout=15).read().decode())
                r0 = rows[0] if isinstance(rows, list) and rows else {}
                pcu = (r0.get("cusip") or "").strip()
                adj[t] = {"cusip": pcu,
                          "name": (r0.get("companyName") or "")[:60],
                          "at": _tnow}
            except Exception:
                adj[t] = {"cusip": "", "at": _tnow}
                pcu = ""
            _t2.sleep(0.12)
        if not pcu or len(pcu) != 9:
            unadjudicated.append(t)      # honest: no authority anywhere
            continue
        if pcu in cus:
            m[pcu] = {"ticker": t,
                      "name": (m.get(pcu) or {}).get("name")
                      or (adj.get(t) or {}).get("name"),
                      "src": "fmp-profile", "tried_at": _tnow}
            for c in cus:
                if c != pcu:
                    m[c] = {"ticker": None, "name": m[c].get("name"),
                            "src": "purged-collision", "tried_at": 0}
                    purged += 1
        else:
            for c in cus:
                m[c] = {"ticker": None, "name": m[c].get("name"),
                        "src": "purged-collision", "tried_at": 0}
                purged += 1
            e0 = m.get(pcu)
            if not (isinstance(e0, dict) and e0.get("ticker")
                    and e0["ticker"] != t):
                m[pcu] = {"ticker": t,
                          "name": (adj.get(t) or {}).get("name"),
                          "src": "fmp-profile", "tried_at": _tnow}
    m["_adj"] = adj
    if fmp_used:
        print("  ops4969 fmp-adjudicated: %d lookups, %d candidates"
              % (fmp_used, len(fmp_cand)))
    if purged or unadjudicated:
        print(f"  ops4938 purge: {purged} demoted on SEC evidence; "
              f"{len(set(unadjudicated))} tickers left AS-IS (no authority)")
    globals()["_UNADJUDICATED"] = sorted(set(unadjudicated))
    return m


def _assert_no_collisions(m):
    """Post-resolution invariant. Returns {ticker: [cusips]} for any
    ticker still claimed twice — must be empty."""
    by_t = {}
    for cu, e in m.items():
        if isinstance(e, dict) and (e.get("ticker") or ""):
            by_t.setdefault(e["ticker"].upper(), []).append(cu)
    return {t: c for t, c in by_t.items() if len(c) > 1}


def resolve_missing_tickers(fund_results, budget=600):
    """ops 3278b/c: SEC-first authoritative resolution, FMP strict
    tier-2, persisted map with self-healing src upgrades."""
    import time as _t
    m = get_s3_json(CUSIP_MAP_KEY) or {}
    # ops 4938c ORDER MATTERS: _purge_collisions adjudicates using SEC's
    # ticker->title map, so _sec_titles MUST populate it first. Running the
    # purge first left bytick empty, the adjudicator fell back to the old
    # length tiebreak, and $88B of real positions were blanked.
    sec = _sec_titles(m)
    m = _purge_collisions(m, fmp_budget=0)
    # ops4969b: the per-accession cache FOSSILIZES tickers baked in by
    # old resolver runs — 4938 purged CPAY's poison from the map, yet
    # cached positions kept rendering PG&E/ODP/SLM as CPAY for months
    # because the resolver skips any position already wearing an
    # alphabetic ticker. The map is authoritative: every position
    # re-reads its ticker from it, and a purged cusip drops its stale
    # ticker so it re-enters resolution honestly.
    for fd in fund_results:
        if fd.get("error"):
            continue
        for pos in fd.get("positions", []) or []:
            cu = pos.get("cusip") or ""
            e = m.get(cu)
            if not isinstance(e, dict):
                # ops4969c: an alphabetic ticker with NO map backing can
                # only be an orphan of a deleted loose ladder — strip it
                # into honest re-resolution rather than trust it.
                if pos.get("ticker"):
                    pos["ticker"] = None
                continue
            if e.get("ticker"):
                pos["ticker"] = e["ticker"]
            elif pos.get("ticker"):
                pos["ticker"] = None     # map says unresolved: so are we
    now = _t.time()
    fresh = 0
    _pend = []          # ops 3297: resolve BIGGEST dollars first
    for fd in fund_results:
        if fd.get("error"):
            continue
        for pos in fd.get("positions", []):
            tk = (pos.get("ticker") or "").upper()
            if tk and all(c.isalpha() or c in ".-" for c in tk):
                continue
            _pend.append(pos)
    _pend.sort(key=lambda x: -(x.get("value_usd") or 0))

    # ── ops 3297b: OpenFIGI tier — authoritative CUSIP→ticker ──
    figi_cus, seen_cu = [], set()
    for pos in _pend:
        cu = pos.get("cusip") or ""
        e0 = m.get(cu) or {}
        if (len(cu) == 9 and cu not in seen_cu
                and e0.get("src") != "figi-miss"
                and not e0.get("ticker")):
            seen_cu.add(cu)
            figi_cus.append(cu)
        if len(figi_cus) >= 1200:
            break
    figi_hits = 0
    for i0 in range(0, len(figi_cus), 10):
        chunk = figi_cus[i0:i0 + 10]
        try:
            req = urllib.request.Request(
                "https://api.openfigi.com/v3/mapping",
                data=json.dumps([{"idType": "ID_CUSIP",
                                  "idValue": c, "exchCode": "US"}
                                 for c in chunk]).encode(),
                headers={"Content-Type": "application/json",
                         "User-Agent": USER_AGENT})
            rows = json.loads(urllib.request.urlopen(
                req, timeout=20).read().decode())
            for cu, r0 in zip(chunk, rows):
                dd = (r0 or {}).get("data") or []
                tk0 = (dd[0].get("ticker") if dd else "") or ""
                tk0 = tk0.replace("/", ".").upper()
                if tk0 and len(tk0) <= 6 and all(
                        c.isalnum() or c in ".-" for c in tk0):
                    m[cu] = {"ticker": tk0,
                             "name": (dd[0].get("name") or "")[:60],
                             "src": "figi", "tried_at": now}
                    figi_hits += 1
                else:
                    m[cu] = {"ticker": None,
                             "name": (m.get(cu) or {}).get("name"),
                             "src": "figi-miss", "tried_at": now}
        except Exception as _fe:
            if "429" in str(_fe):
                _t.sleep(4.0)      # ops 4938c: FIGI 429 backoff
            continue
            break
        _t.sleep(2.6)          # keyless limit ~25 req/min
    print("  [resolver] openfigi: %d/%d resolved"
          % (figi_hits, len(figi_cus)))
    for pos in _pend:          # apply fresh figi hits
        e1 = m.get(pos.get("cusip") or "") or {}
        if e1.get("src") == "figi" and e1.get("ticker"):
            pos["ticker"] = e1["ticker"]
    if True:
        for pos in _pend:
            cu = pos.get("cusip") or ""
            e = m.get(cu) or {}
            nm = pos.get("name") or e.get("name") or ""
            nn = _norm_name(nm)
            sec_t = sec.get(nn)
            if not sec_t and nn:
                pref = [t for k2, t in sec.items()
                        if k2.startswith(nn + " ")]
                if len(set(pref)) == 1:
                    sec_t = pref[0]
            if sec_t:
                if e.get("ticker") != sec_t:
                    m[cu] = {"ticker": sec_t, "name": nm,
                             "src": "sec", "tried_at": now}
                pos["ticker"] = sec_t
                continue
            if e.get("ticker") and e.get("src") != "fmp-loose":
                pos["ticker"] = e["ticker"]
                continue
            if now - float(e.get("tried_at") or 0) < 6 * 86400                     and e.get("src") == "fmp-strict-miss":
                continue
            if fresh >= budget:
                continue
            fresh += 1
            t2, n2 = cusip_to_ticker_via_fmp(cu, nm)
            src2 = "fmp"
            _t.sleep(0.15)
            if not t2:
                # SEC/FMP first, OpenFIGI second (ops 5579): master then one paced ID_CUSIP mapping
                t2, n2, src2 = cusip_to_ticker_via_figi(cu, nm)
                _t.sleep(0.3)
            ok2 = bool(t2) and len(
                set(_norm_name(n2).split())
                & set(nn.split())) >= min(2, max(1, len(nn.split())))
            if ok2 and t2.isalpha() and len(t2) <= 5:
                m[cu] = {"ticker": t2, "name": n2, "src": src2 or "fmp",
                         "tried_at": now}
                pos["ticker"] = t2
            else:
                m[cu] = {"ticker": None, "name": nm,
                         "src": "fmp-strict-miss", "tried_at": now}
    # ops 4937: a fresh lookup inside THIS run can re-create a collision
    # against an entry the purge already kept, so enforce the invariant
    # again immediately before persisting, then publish the residual.
    m = _purge_collisions(m, fmp_budget=40)
    _resid = _assert_no_collisions(m)
    globals()["_LAST_COLLISIONS"] = _resid
    if _resid:
        print(f"  ops4937 WARN residual collisions: {list(_resid)[:8]}")
    # positions that pointed at a demoted cusip must drop the stale
    # ticker; positions whose cusip now carries a PROFILE-VERIFIED win
    # adopt it; EXIT rows (built from the prior parse, so they can still
    # carry a raw cusip as ticker) get mapped through today's map.
    for fd in fund_results:
        for pos in fd.get("positions", []) or []:
            cu = pos.get("cusip")
            e = m.get(cu) if cu else None
            if not isinstance(e, dict):
                continue
            if not e.get("ticker") and pos.get("ticker"):
                if e.get("src") == "purged-collision":
                    pos["ticker"] = None
            elif e.get("ticker") and e.get("src") == "fmp-profile":
                pos["ticker"] = e["ticker"]
        cs = fd.get("changes_summary") or {}
        for _lst in ("new", "added", "trimmed", "exits"):
            for ex in cs.get(_lst, []) or []:
                cu = ex.get("cusip")
                e = m.get(cu) if cu else None
                tk = ex.get("ticker") or ""
                if not isinstance(e, dict):
                    if tk:               # ops4969c: unbacked = untrusted
                        ex["ticker"] = None
                    continue
                if e.get("ticker"):
                    if e["ticker"] != tk:
                        ex["ticker"] = e["ticker"]
                elif tk:
                    ex["ticker"] = None
    try:
        put_s3_json(CUSIP_MAP_KEY, m)
    except Exception:
        s3.put_object(Bucket=S3_BUCKET, Key=CUSIP_MAP_KEY,
                      Body=json.dumps(m),
                      ContentType="application/json")
    print(f"[13f] resolver: {fresh} fresh lookups, "
          f"{sum(1 for v in m.values() if v.get('ticker'))} mapped")
    return fund_results


def _verify_roster_labels(results):
    """ops 4940: assert each CIK's SEC companyName matches the label we
    print. This class of bug -- Baupost and Lone Pine swapped, Elliott
    pointed at ADTERACTIVE INC, the Swiss National Bank shown as
    "Duration Capital" -- survived for months because nothing ever
    compared the roster to the filer. Now every run does, and any
    disagreement is published rather than rendered as fact."""
    import time as _t
    bad = []
    for f in results:
        k = f.get("fund_key")
        cik = str(f.get("cik") or WATCHLIST.get(k) or "")
        if not cik:
            continue
        try:
            req = urllib.request.Request(
                "https://data.sec.gov/submissions/CIK%s.json" % cik.zfill(10),
                headers={"User-Agent": USER_AGENT})
            sec_name = json.loads(
                urllib.request.urlopen(req, timeout=15).read()).get("name")
            _t.sleep(0.12)
        except Exception:
            continue          # honest gap, never a guess
        sec_nm = _norm_name(sec_name or "")
        label = _norm_name(FUND_DISPLAY_NAMES.get(k, k))
        st, sl = set(sec_nm.split()), set(label.split())
        if st and sl and not (st & sl):
            bad.append({"fund_key": k, "label": FUND_DISPLAY_NAMES.get(k),
                        "sec_company_name": sec_name, "cik": cik})
    return bad


def _headline_quarter(successful):
    """ops 4936: modal period across the roster, ties -> most recent."""
    from collections import Counter
    per = [f.get("period_of_report") for f in successful
           if f.get("period_of_report")]
    if not per:
        return None
    c = Counter(per)
    return sorted(c.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]


def _scrub_sets(by_ticker):
    """ops 4936: drop the dedupe sets — json.dumps cannot serialise set."""
    for a in by_ticker.values():
        a.pop("_fund_set", None)
        a.pop("_act_set", None)
        a.pop("_exit_set", None)          # ops 4937
    return by_ticker


def aggregate_by_ticker(fund_results):
    """Aggregate positions across all funds, by ticker."""
    by_ticker = {}
    for fund_data in fund_results:
        if fund_data.get("error"):
            continue
        fund_key = fund_data["fund_key"]
        for p in fund_data.get("positions", []):
            tkr = p.get("ticker") or p.get("cusip", "?")[:9]
            if tkr not in by_ticker:
                by_ticker[tkr] = {
                    "ticker": p.get("ticker"),
                    "cusip": p.get("cusip"),
                    "name": p.get("resolved_name") or p.get("name"),
                    "n_funds_holding": 0,
                    "total_value": 0,
                    "n_funds_adding": 0,
                    "n_funds_trimming": 0,
                    "n_funds_new_position": 0,
                    "n_funds_exiting": 0,
                    "fund_actions": [],   # which funds did what
                    "put_funds": [],
                    "call_funds": [],
                    "bought_usd": 0, "sold_usd": 0,   # ops 3295
                }
            agg = by_ticker[tkr]
            pc = p.get("put_call")
            if pc in ("PUT", "CALL"):       # ops 3279c: clean books
                _lst = agg.setdefault(
                    "put_funds" if pc == "PUT" else "call_funds", [])
                _nm = fund_data.get("fund_name") or fund_key
                if _nm not in _lst:          # ops 4936: distinct funds
                    _lst.append(_nm)
                continue
            if not agg.get("name"):               # ops 3297
                agg["name"] = (p.get("resolved_name")
                               or p.get("name") or "")
            if not agg.get("title"):
                agg["title"] = p.get("title") or ""
            if not agg.get("share_type"):
                agg["share_type"] = p.get("share_type") or ""
            # ops 4936: DISTINCT funds, not infotable rows. A single fund
            # may file dozens of lots for the same CUSIP; pre-4936 each lot
            # incremented the counter, producing holder counts far above the
            # roster size (BSML 166, NZUS 131 on an 18-fund roster).
            _seen = agg.setdefault("_fund_set", set())
            if fund_key not in _seen:
                _seen.add(fund_key)
                agg["n_funds_holding"] += 1
            agg["total_value"] += p.get("value_usd", 0)
            change = p.get("change", "HOLD")
            _act = agg.setdefault("_act_set", set())
            _ak = (fund_key, change)
            if change == "ADD" and _ak not in _act:
                _act.add(_ak); agg["n_funds_adding"] += 1
            elif change == "TRIM" and _ak not in _act:
                _act.add(_ak); agg["n_funds_trimming"] += 1
            elif change == "NEW" and _ak not in _act:
                _act.add(_ak); agg["n_funds_new_position"] += 1
            agg["fund_actions"].append({
                "fund": fund_key,
                "fund_name": FUND_DISPLAY_NAMES.get(fund_key, fund_key),
                "value": p.get("value_usd", 0),
                "shares": p.get("shares", 0),
                "change": change,
                "pct_of_portfolio": p.get("pct_of_portfolio", 0),
                "delta_pct": p.get("value_delta_pct"),
            })

        # Also tally exits separately (these don't appear in positions)
        for ex in fund_data.get("changes_summary", {}).get("exits", []):
            tkr = ex.get("ticker") or ex.get("cusip", "?")[:9]
            if tkr not in by_ticker:
                by_ticker[tkr] = {
                    "ticker": ex.get("ticker"),
                    "cusip": ex.get("cusip"),
                    "name": ex.get("resolved_name") or ex.get("name"),
                    "n_funds_holding": 0, "total_value": 0,
                    "n_funds_adding": 0, "n_funds_trimming": 0,
                    "n_funds_new_position": 0, "n_funds_exiting": 0,
                    "fund_actions": [],
                    "bought_usd": 0, "sold_usd": 0,   # ops 3295
                }
            # ops 4937: DISTINCT funds. 4936 deduped the positions loop but
            # NOT this one, so the spotlight still printed "Citadel
            # Advisors, Citadel Advisors" for a multi-lot exit.
            _ex = by_ticker[tkr].setdefault("_exit_set", set())
            if fund_key not in _ex:
                _ex.add(fund_key)
                by_ticker[tkr]["n_funds_exiting"] += 1
            by_ticker[tkr]["fund_actions"].append({
                "fund": fund_key,
                "fund_name": FUND_DISPLAY_NAMES.get(fund_key, fund_key),
                "value": 0,
                "shares": 0,
                "change": "EXIT",
                "delta_pct": -100,
            })

    # Compute net_action_score for each
    for tkr, agg in by_ticker.items():
        agg["net_action_score"] = (
            agg["n_funds_adding"] + 2 * agg["n_funds_new_position"]
            - agg["n_funds_trimming"] - 2 * agg["n_funds_exiting"]
        )

    # truth-layer ops4969: corporate-action guard — an "exit" whose
    # issuer reappears as a NEW position under a sibling security name
    # (HON exit + HONA Honeywell Aerospace NEW = spinoff paperwork) is
    # not risk-off. Stamp it so boards/spotlights refuse to headline it.
    _new_toks = {}
    for tkr, agg in by_ticker.items():
        if (agg.get("n_funds_new_position") or 0) >= 1:
            for tok in _norm_name(agg.get("name") or "").split():
                if len(tok) >= 5:
                    _new_toks.setdefault(tok, set()).add(tkr)
    for tkr, agg in by_ticker.items():
        if (agg.get("n_funds_exiting") or 0) >= 2:
            toks = [t for t in _norm_name(
                agg.get("name") or "").split() if len(t) >= 5]
            if any(_new_toks.get(t, set()) - {tkr} for t in toks):
                agg["corporate_action_suspect"] = True

    return by_ticker


def lambda_handler(event, context):
    chain_guard.begin(event, context)  # trigger cap: continue the chain this run was started by (a root otherwise)
    # Canonical native source only. The former producer remains inactive below
    # for audit; no event action can invoke price guesses or transaction scores.
    from holdings_canonical import handle
    result = handle(event, s3, S3_BUCKET, USER_AGENT,
                    request_id=getattr(context, 'aws_request_id', None))
    handoff_book(event, context, result)  # ops 6726: the Institutional Book (a reader) follows every publication
    return result


def handoff_book(event, context, result):
    """After a native research publication, start justhodl-13f-book asynchronously through the trigger cap, so the
    Institutional Book follows a new filing within minutes instead of waiting for its daily slot (Khalid 2026-11-03).
    The book reads S3 only and invokes nothing (sec-13f -> 13f-positions -> 13f-book, hop 2 of 3). Never for read
    actions, never when nothing was published, never fatal: a refusal or an error leaves the research result untouched."""
    try:
        action = event.get("action") if isinstance(event, dict) else None
        if action == "holdings_research_read" or not isinstance(result, dict) or result.get("statusCode") != 200:
            return False
        body = json.loads(result.get("body") or "{}") if isinstance(result.get("body"), str) else (result.get("body") or {})
        if not body.get("published"):
            return False
        payload = {"trigger": "holdings_research_published",
                   "source_generated_at": body.get("source_generated_at") or body.get("generated_at"),
                   "canonical_replay": body.get("canonical_replay")}
        resp = chain_guard.lambda_client(event, context, soft=True).invoke(
            FunctionName="justhodl-13f-book", InvocationType="Event",
            Payload=json.dumps(payload, default=str).encode("utf-8"))
        if resp.get("TriggerRefused"):
            print(f"[13f] book hand-off refused by the trigger cap: {resp['TriggerRefused'].get('reason')}")
            return False
        print("[13f] book hand-off fired (justhodl-13f-book, async)")
        return True
    except Exception as exc:  # noqa: BLE001
        print(f"[13f] book hand-off FAILED (non-fatal): {exc}")
        return False


def legacy_lambda_handler(event, context):
    # Institutional source acceptance is isolated from legacy prices and alerts.
    if isinstance(event, dict) and event.get('action') in ('holdings_research_refresh', 'holdings_research_read', 'holdings_research_collect'):
        from holdings_store import handle
        return handle(event, s3, S3_BUCKET, user_agent=USER_AGENT)
    started = time.time()
    _ev = event if isinstance(event, dict) else {}
    if _ev.get("trigger"):
        print(f"[13f] invoked by trigger={_ev.get('trigger')} "
              f"changed={_ev.get('changed')}")

    # ops 4968: probe-verified CIK overrides — same key sec-13f reads.
    _cik_ovr = get_s3_json(CIK_OVR_KEY, {}) or {}
    _watch = dict(WATCHLIST)
    for _ok, _ov in _cik_ovr.items():
        if isinstance(_ov, dict) and _ov.get("cik") and _ok in _watch:
            _watch[_ok] = str(_ov["cik"])

    # Step 1: load filings index from sec-13f Lambda's output
    filings_index = get_s3_json(S3_FILINGS_KEY, {})
    by_fund_meta = filings_index.get("by_fund", {})
    if not by_fund_meta:
        return {"statusCode": 502,
                "body": json.dumps({"error": "no filings index — run sec-13f first"})}

    # Step 2: build prior-filing map. Two sources, in order of preference:
    #   1. The filings index now includes 'prior_filing' per fund (current quarter's
    #      previous quarter — Q4-vs-Q3, etc.) — most authoritative.
    #   2. Fallback: our own previous run's accession (only useful when
    #      moving between two consecutive 13f-positions runs).
    prior_run = get_s3_json(S3_KEY, {})
    prior_by_fund_from_self = {}
    for f in prior_run.get("by_fund", {}).values():
        if isinstance(f, dict):
            prior_by_fund_from_self[f.get("fund_key")] = {
                "accession": f.get("accession"),
                "filed_at": f.get("filed_at"),
                "period_of_report": f.get("period_of_report"),
            }

    # Step 3: parse each fund's latest filing in parallel
    fund_results = []
    fund_inputs = []
    for fund_key, cik in _watch.items():
        meta = by_fund_meta.get(fund_key, {})
        latest = meta.get("latest_filing")
        if not latest or not latest.get("accession"):
            # ops 4936: NEVER drop silently. A fund with no discoverable
            # 13F-HR is a FAILURE, not a non-event. Pre-4936 this `continue`
            # left the fund out of BOTH `successful` and `failed`, so
            # funds_total(18) != funds_parsed(17) + funds_failed(0) and the
            # roster gap was invisible on the page.
            print(f"  {fund_key}: NO 13F-HR FOUND — recording as failure")
            fund_results.append({
                "fund_key": fund_key, "cik": cik,
                "error": "no_13f_hr_filing_found",
                "diagnosis": ("CIK filed no 13F-HR — entity likely "
                              "deregistered or re-registered under a new "
                              "CIK. Verify against data.sec.gov submissions."),
            })
            continue

        # Pick prior filing — prefer the index's prior_filing (true prior quarter)
        # over our own previous run's accession (which may be the same quarter).
        prior = meta.get("prior_filing") or None
        if not prior:
            # Fallback to our own previous run, if accession differs from latest
            prior_self = prior_by_fund_from_self.get(fund_key)
            if prior_self and prior_self.get("accession") != latest["accession"]:
                prior = prior_self
        fund_inputs.append((fund_key, cik, latest, prior))

    print(f"Parsing {len(fund_inputs)} funds in parallel (max {MAX_PARALLEL})…")
    with ThreadPoolExecutor(max_workers=MAX_PARALLEL) as pool:
        futures = [pool.submit(parse_one_fund, *args) for args in fund_inputs]
        for fut in as_completed(futures):
            try:
                result = fut.result(timeout=120)
                fund_results.append(result)
            except Exception as e:
                fund_results.append({"error": str(e)})

    successful = [r for r in fund_results if not r.get("error")]
    failed = [r for r in fund_results if r.get("error")]

    # Step 3.5: async-resolve FMP CUSIPs for top positions per fund.
    # We deliberately skip CUSIP→ticker FMP lookups during parse (timeout
    # risk). Now resolve only the top 30 positions per fund (where it
    # matters for visualization). Caps the FMP calls at 30 × 18 = 540
    # max, with parallel workers, finishing in <30s.
    cusips_to_resolve = set()
    for fund in successful:
        for p in (fund.get("top_positions") or [])[:30]:
            if not p.get("ticker") and p.get("cusip"):
                cusips_to_resolve.add((p["cusip"], p.get("name", "")))

    print(f"Resolving {len(cusips_to_resolve)} unique top CUSIPs via FMP…")
    resolved_map = {}    # cusip → (ticker, name)
    if cusips_to_resolve and FMP_KEY:
        with ThreadPoolExecutor(max_workers=8) as pool:
            futs = {pool.submit(cusip_to_ticker_via_fmp, c, n): c
                    for c, n in cusips_to_resolve}
            for fut in as_completed(futs):
                cusip = futs[fut]
                try:
                    tk, nm = fut.result(timeout=10)
                    if tk:
                        resolved_map[cusip] = (tk, nm)
                except Exception:
                    pass

    print(f"  resolved {len(resolved_map)}/{len(cusips_to_resolve)} via FMP")

    # Apply resolved tickers back to all positions across all funds
    for fund in successful:
        for p in (fund.get("top_positions") or []):
            if not p.get("ticker") and p.get("cusip") in resolved_map:
                tk, nm = resolved_map[p["cusip"]]
                p["ticker"] = tk
                if nm:
                    p["resolved_name"] = nm
        for p in (fund.get("changes_summary", {}).get("new_positions") or []):
            if not p.get("ticker") and p.get("cusip") in resolved_map:
                p["ticker"], p["resolved_name"] = resolved_map[p["cusip"]]
        for p in (fund.get("changes_summary", {}).get("exited_positions") or []):
            if not p.get("ticker") and p.get("cusip") in resolved_map:
                p["ticker"], p["resolved_name"] = resolved_map[p["cusip"]]

    # Step 4: aggregate by ticker
    # ops 4968: deregistered / stale-entity status rides on the fund dict
    # so the page can label a FINAL filing instead of it looking broken.
    for _f in successful:
        _st = (_cik_ovr.get(_f.get("fund_key")) or {}).get("status")
        _per = str(_f.get("period_of_report") or "")[:10]
        if _st == "deregistered" and _per >= (datetime.now(timezone.utc) - timedelta(days=210)).strftime("%Y-%m-%d"):
            _st = None                 # the note was written about an older filer number; this one files
        if _st:
            _f["fund_status"] = _st
    successful = resolve_missing_tickers(successful)  # ops 3278b
    by_ticker = _scrub_sets(aggregate_by_ticker(successful))   # ops 4936

    # ops 3278: market-cap + tier enrichment for every resolved ticker
    def _enrich(tk):
        """ops 3280: profile-first — one call yields mcap AND sector."""
        for ep in ("profile", "market-capitalization"):
            try:
                u = (f"https://financialmodelingprep.com/stable/{ep}"
                     f"?symbol={tk}&apikey={FMP_KEY}")
                rq = urllib.request.Request(
                    u, headers={"User-Agent": USER_AGENT})
                with urllib.request.urlopen(rq, timeout=8) as r:
                    d = json.loads(r.read())
                row = d[0] if isinstance(d, list) and d else (d or {})
                mc = row.get("marketCap") or row.get("mktCap")
                if mc:
                    # ops 4968: same profile row carries industry — one
                    # call now yields mcap AND sector AND industry.
                    return (float(mc), row.get("sector") or None,
                            row.get("industry") or None)
            except Exception:
                continue
        return None, None, None

    enriched = 0
    _mc_cache = get_s3_json(ANCHORS_KEY) or {}
    if FMP_KEY:
        import time as _t2
        seen_t = [t for t in by_ticker
                  if t and t.isalpha() and len(t) <= 6][:600]
        # ops 4968: event-overridable budget so a backfill run can sweep
        # the whole book; cached entries WITHOUT an "industry" key are
        # treated as refreshable so industry coverage self-completes.
        mc_budget = int(_ev.get("industry_budget")
                        or _ev.get("mcap_budget") or 80)
        for tk in seen_t:
            sec = None               # ops 3282b: NameError killer — sec leaked
            ind = None               # ops 4968
            ce = (_mc_cache.get(tk) or {}).get("_mc") or {}
            _cached_ok = bool(ce.get("v")) and                 _t2.time() - float(ce.get("at") or 0) < 7 * 86400
            _need_ind = _cached_ok and ("industry" not in ce)
            if _cached_ok and not (_need_ind and mc_budget > 0):
                mc = float(ce["v"])
                sec = ce.get("sector")
                ind = ce.get("industry")
            else:
                if mc_budget <= 0:
                    continue
                mc_budget -= 1
                mc, sec, ind = _enrich(tk)
                time.sleep(0.12)
                if mc is not None:
                    _mc_cache.setdefault(tk, {})["_mc"] =                         {"v": mc, "at": _t2.time(), "sector": sec,
                         "industry": ind}
                elif _cached_ok:
                    # transient FMP miss on a backfill refresh — keep the
                    # cached mcap rather than dropping a real tier.
                    mc = float(ce["v"])
                    sec = ce.get("sector")
                    ind = ce.get("industry")
            if mc is None:
                continue
            if sec:
                by_ticker[tk]["sector"] = sec
            if ind:
                by_ticker[tk]["industry"] = ind   # live-delta ops4968
            tier = ("MICRO" if mc < 3e8 else "SMALL" if mc < 2e9
                    else "MID" if mc < 1e10 else "LARGE")
            by_ticker[tk]["market_cap"] = mc
            by_ticker[tk]["cap_tier"] = tier
            enriched += 1
    try:
        s3.put_object(Bucket=S3_BUCKET, Key=ANCHORS_KEY,
                      Body=json.dumps(_mc_cache),
                      ContentType="application/json")
    except Exception:
        pass
    print(f"[13f] mcap enriched: {enriched}")

    # ops 4942: REJECT an implausible market cap instead of publishing it.
    # 4937b flagged four rows in mcap_suspect but still let the bad value
    # drive market_cap and cap_tier, so Vossloh (a ~EUR1.5bn industrial
    # that FMP returned at $1.08M against $775M held) kept badging as
    # MICRO-CAP and kept ranking on the small/mid-cap board. A flag the
    # renderer ignores is not a fix.
    #
    # Three impossibility tests, in order of strength:
    #   1. 13F filers cannot hold more of a company than it is worth.
    #      total_value here EXCLUDES option rows, so this is a clean test.
    #   2. a sub-$3M cap against a nine-figure position is a stub value,
    #      typical of foreign ordinaries quoted on OTC.
    #   3. ETFs and trusts have no equity market cap at all.
    _ETF_WORDS = ("ISHARES", "SPDR", "VANGUARD", "INVESCO", "TRUST", " TR",
                  "ETF", "SELECT SECTOR", "PROSHARES", "SCHWAB", "FUND",
                  "SERIES", "PORTFOLIO")
    rejected = []
    for tk, a in by_ticker.items():
        mc = a.get("market_cap") or 0
        held = a.get("total_value") or 0
        if not mc or mc <= 0:
            continue
        nm = (a.get("name") or "").upper()
        why = None
        if held > mc * 1.5:
            why = "held_exceeds_market_cap"
        elif mc < 3e6 and held > 50e6:
            why = "stub_mcap_below_3m"
        elif any(w in nm for w in _ETF_WORDS):
            why = "etf_or_trust_has_no_equity_cap"
        if not why:
            continue
        rejected.append({"ticker": tk, "name": a.get("name"),
                         "rejected_market_cap": mc, "total_value": held,
                         "ratio": round(held / max(1.0, mc), 1),
                         "reason": why})
        # an unknown cap is honest; a wrong one ranks and badges.
        a["market_cap"] = None
        a["cap_tier"] = None
        a["mcap_rejected"] = why
    rejected.sort(key=lambda r: -r["ratio"])
    globals()["_MCAP_REJECTED"] = rejected[:60]
    if rejected:
        print(f"[13f] ops4942 rejected {len(rejected)} implausible mcaps: "
              f"{[r['ticker'] for r in rejected[:8]]}")

    # ops 3285: FLOW + RISK v2 — gross-normalized (kills the ±1
    # saturation: opposite-sign nets always pinned the old
    # (x−y)/(|x|+|y|)), dual-scope in one pass (ALL vs DIRECTIONAL
    # ex hedge-books), per-fund normalized by its own gross.
    CYC = {"Technology", "Consumer Cyclical", "Communication Services",
           "Industrials", "Financial Services", "Energy",
           "Basic Materials"}
    DEF = {"Consumer Defensive", "Utilities", "Healthcare",
           "Real Estate"}
    HEDGE_BOOKS = ("CITADEL", "MILLENNIUM")

    def is_hb(fd):
        key = (str(fd.get("fund_key") or "")
               + str(fd.get("fund_name") or "")).upper()
        return any(h in key for h in HEDGE_BOOKS)

    def blank():
        return {"buys": 0.0, "sells": 0.0, "smid": 0.0, "large": 0.0,
                "cyc": 0.0, "dfl": 0.0, "n_adds": 0, "n_new": 0,
                "n_trims": 0, "n_exits": 0, "fund_net": {}}

    # ── ops 3299: whale bucket (clone-alpha proven skill) + per-ticker
    # contributor ledger → feeds data/13f-flows-by-ticker.json for why.html ──
    _skill99 = {}
    try:
        _ca99 = get_s3_json("data/13f-clone-alpha.json") or {}
        _skill99 = {k: (m.get("skill_score") or 0)
                    for k, m in (_ca99.get("managers") or {}).items()}
    except Exception:
        pass
    WHALES99 = {k for k, sc in _skill99.items() if sc >= 55}
    if len(WHALES99) < 3:
        WHALES99 = {k for k, sc in sorted(
            _skill99.items(), key=lambda x: -x[1])[:3] if sc > 0}
    contrib99 = {}

    SC = {"all": blank(), "dir": blank()}
    for fd in successful:
        cs = fd.get("changes_summary") or {}
        b = s_ = f_smid = f_large = f_cyc = f_def = 0.0
        for lst, sign in ((cs.get("new") or [], 1),
                          (cs.get("adds") or [], 1),
                          (cs.get("exits") or [], -1),
                          (cs.get("trims") or [], -1)):
            for x in lst:
                if sign > 0:
                    dv = max(0, (x.get("value_usd") or 0)
                             - (x.get("prior_value") or 0)) \
                        if x.get("prior_value") else \
                        (x.get("value_usd") or 0)
                    b += dv
                else:
                    dv = -max(0, (x.get("prior_value") or 0)
                              - (x.get("value_usd") or 0)) \
                        if x.get("value_usd") else \
                        -(x.get("prior_value") or 0)
                    s_ += -dv
                _k95 = (x.get("ticker")
                        or (x.get("cusip") or "?")[:9])   # ops 3295b:
                a95 = by_ticker.get(_k95)  # cusip-keyed rows count too
                if a95 is not None:
                    if sign > 0:
                        a95["bought_usd"] = \
                            a95.get("bought_usd", 0) + dv
                    else:
                        a95["sold_usd"] = \
                            a95.get("sold_usd", 0) + (-dv)
                    if fd.get("fund_key") in WHALES99:   # ops 3299
                        if sign > 0:
                            a95["whale_bought_usd"] = \
                                a95.get("whale_bought_usd", 0) + dv
                        else:
                            a95["whale_sold_usd"] = \
                                a95.get("whale_sold_usd", 0) + (-dv)
                if dv:                                    # ops 3299
                    contrib99.setdefault(_k95, []).append(
                        (FUND_DISPLAY_NAMES.get(fd.get("fund_key"),
                                                fd.get("fund_key")),
                         dv))
                a2 = by_ticker.get(x.get("ticker")) or {}
                t2 = a2.get("cap_tier")
                if t2 in ("MICRO", "SMALL", "MID"):
                    f_smid += dv
                elif t2 == "LARGE":
                    f_large += dv
                s2_ = a2.get("sector")
                if s2_ in CYC:
                    f_cyc += dv
                elif s2_ in DEF:
                    f_def += dv
        f_put = sum(1 for x in fd.get("positions") or []
                    if x.get("put_call") == "PUT")
        f_call = sum(1 for x in fd.get("positions") or []
                     if x.get("put_call") == "CALL")
        f_gross = b + s_
        fnm = fd.get("fund_name") or fd.get("fund_key")
        fc = {
            "cap_flow": round((f_smid - f_large)
                              / max(f_gross, 1e6), 3),
            "sector_flow": round((f_cyc - f_def)
                                 / max(f_gross, 1e6), 3),
            "options_skew": round((f_call - f_put)
                                  / (f_call + f_put + 1), 3),
            "breadth": round(((cs.get("n_adds") or 0)
                              + (cs.get("n_new") or 0)
                              - (cs.get("n_trims") or 0)
                              - (cs.get("n_exits") or 0))
                             / max(1, (cs.get("n_adds") or 0)
                                   + (cs.get("n_new") or 0)
                                   + (cs.get("n_trims") or 0)
                                   + (cs.get("n_exits") or 0)), 3),
        }
        f_score = round(100 * (0.30 * fc["cap_flow"]
                               + 0.30 * fc["sector_flow"]
                               + 0.25 * fc["options_skew"]
                               + 0.15 * fc["breadth"]), 1)
        fd["flow"] = {"buy_usd": round(b), "sell_usd": round(s_),
                      "net_usd": round(b - s_),
                      "hedge_book": is_hb(fd)}
        fd["risk"] = {"score": f_score,
                      "verdict": ("RISK-ON" if f_score >= 15 else
                                  "RISK-OFF" if f_score <= -15
                                  else "NEUTRAL"),
                      "components": fc}
        scopes = ("all",) if is_hb(fd) else ("all", "dir")
        for sc_ in scopes:
            S_ = SC[sc_]
            S_["buys"] += b
            S_["sells"] += s_
            S_["smid"] += f_smid
            S_["large"] += f_large
            S_["cyc"] += f_cyc
            S_["dfl"] += f_def
            S_["n_adds"] += cs.get("n_adds") or 0
            S_["n_new"] += cs.get("n_new") or 0
            S_["n_trims"] += cs.get("n_trims") or 0
            S_["n_exits"] += cs.get("n_exits") or 0
            S_["fund_net"][fnm] = b - s_

    n_put = sum(len(a.get("put_funds") or [])
                for a in by_ticker.values())
    n_call = sum(len(a.get("call_funds") or [])
                 for a in by_ticker.values())

    def emit(S_):
        gross = max(S_["buys"] + S_["sells"], 1e6)
        comp = {
            "cap_flow": round((S_["smid"] - S_["large"]) / gross, 3),
            "sector_flow": round((S_["cyc"] - S_["dfl"]) / gross, 3),
            "options_skew": round((n_call - n_put)
                                  / (n_call + n_put + 1), 3),
            "breadth": round((S_["n_adds"] + S_["n_new"]
                              - S_["n_trims"] - S_["n_exits"])
                             / max(1, S_["n_adds"] + S_["n_new"]
                                   + S_["n_trims"]
                                   + S_["n_exits"]), 3),
        }
        score = round(100 * (0.30 * comp["cap_flow"]
                             + 0.30 * comp["sector_flow"]
                             + 0.25 * comp["options_skew"]
                             + 0.15 * comp["breadth"]), 1)
        verdict = ("RISK-ON" if score >= 15 else
                   "RISK-OFF" if score <= -15 else "NEUTRAL")
        srt = sorted(S_["fund_net"].items(), key=lambda kv: kv[1])
        flow = {
            "total_buy_usd": round(S_["buys"]),
            "total_sell_usd": round(S_["sells"]),
            "net_usd": round(S_["buys"] - S_["sells"]),
            "n_funds_net_buying": sum(1 for v in
                                      S_["fund_net"].values()
                                      if v > 0),
            "n_funds_net_selling": sum(1 for v in
                                       S_["fund_net"].values()
                                       if v < 0),
            "top_net_buyers": [[k, round(v)]
                               for k, v in srt[::-1][:3]],
            "top_net_sellers": [[k, round(v)] for k, v in srt[:3]],
        }
        risk = {"score": score, "verdict": verdict,
                "components": comp,
                "net_smallmid_usd": round(S_["smid"]),
                "net_large_usd": round(S_["large"]),
                "net_cyclical_usd": round(S_["cyc"]),
                "net_defensive_usd": round(S_["dfl"]),
                "n_put_rows": n_put, "n_call_rows": n_call}
        return flow, risk

    flow_summary, risk_appetite = emit(SC["all"])
    flow_summary_directional, risk_appetite_directional = \
        emit(SC["dir"])
    flow_summary_directional["excludes"] = list(HEDGE_BOOKS)
    print(f"[13f] flow ALL net=${flow_summary['net_usd']/1e9:.1f}B "
          f"{risk_appetite['verdict']} | DIR net="
          f"${flow_summary_directional['net_usd']/1e9:.1f}B "
          f"{risk_appetite_directional['verdict']}")
    print("[13f] phase mcap done")

    # Step 5: rankings — ops 3295 (Khalid): bought/sold ranked by
    # DOLLAR VALUE, not fund counts; counts stay as context fields.
    for agg in by_ticker.values():
        agg["bought_usd"] = round(agg.get("bought_usd") or 0)
        agg["sold_usd"] = round(agg.get("sold_usd") or 0)
        agg["net_flow_usd"] = agg["bought_usd"] - agg["sold_usd"]
        agg["net_flow_usd_m"] = round(agg["net_flow_usd"] / 1e6, 1)

    # ── ops 3299: FULL per-ticker $ ledger for why.html — institutions
    # trio (b/s/n), whale-subset trio (wb/ws/wn), top named buyers/sellers.
    # Never allowed to kill the main pipeline. ──
    try:
        tmap99 = {}
        for a in by_ticker.values():
            tk = a.get("ticker")
            if not tk:
                continue
            b9 = round(a.get("bought_usd") or 0)
            s9 = round(a.get("sold_usd") or 0)
            if not (b9 or s9 or (a.get("total_value") or 0) > 0):
                continue
            cl = sorted(contrib99.get(tk)
                        or contrib99.get((a.get("cusip") or "?")[:9])
                        or [], key=lambda c: -abs(c[1]))
            tmap99[tk] = {
                "b": b9, "s": s9, "n": b9 - s9,
                "wb": round(a.get("whale_bought_usd") or 0),
                "ws": round(a.get("whale_sold_usd") or 0),
                "wn": round((a.get("whale_bought_usd") or 0)
                            - (a.get("whale_sold_usd") or 0)),
                "nf": a.get("n_funds_holding") or 0,
                "na": a.get("net_action_score") or 0,
                "tv": round(a.get("total_value") or 0),
                "fb": [c[0] for c in cl if c[1] > 0][:3],
                "fs": [c[0] for c in cl if c[1] < 0][:3],
            }
        put_s3_json("data/13f-flows-by-ticker.json", {
            "as_of": datetime.now(timezone.utc).isoformat(),
            "whale_rule": ("clone-alpha skill_score>=55, else top-3 "
                           "positive-skill funds"),
            "whale_funds": sorted(
                [{"fund": k, "name": FUND_DISPLAY_NAMES.get(k, k),
                  "skill": _skill99.get(k)} for k in WHALES99],
                key=lambda w: -(w["skill"] or 0)),
            "n_tickers": len(tmap99),
            "t": tmap99,
        })
        print("[13f] ops3299 flows-by-ticker: %d tickers, whales=%s"
              % (len(tmap99), sorted(WHALES99)))
    except Exception as e:
        print("[13f] ops3299 flows-by-ticker FAILED: %r" % e)

    most_bought = sorted(
        by_ticker.values(),
        key=lambda x: -x["bought_usd"])[:25]
    most_sold = sorted(
        by_ticker.values(),
        key=lambda x: -x["sold_usd"])[:25]

    def _slim(a):
        if not (a.get("name") or "").strip():        # ops 3297
            a["name"] = "CUSIP " + (a.get("cusip") or "")[:9]
        return {k: a.get(k) for k in (
            "ticker", "name", "cap_tier", "market_cap", "sector",
            "bought_usd", "sold_usd", "net_flow_usd", "total_value",
            "n_funds_holding", "n_funds_adding",
            "n_funds_new_position", "n_funds_trimming",
            "n_funds_exiting")}

    top_owned = [_slim(a) for a in sorted(
        by_ticker.values(), key=lambda x: -x["total_value"])[:20]]
    accumulating = [_slim(a) for a in sorted(
        (a for a in by_ticker.values()
         if a["net_flow_usd"] > 0
         and (a["n_funds_adding"] + a["n_funds_new_position"]) >= 2),
        key=lambda x: -x["net_flow_usd"])[:15]]
    distributing = [_slim(a) for a in sorted(
        (a for a in by_ticker.values()
         if a["net_flow_usd"] < 0
         and (a["n_funds_trimming"] + a["n_funds_exiting"]) >= 2),
        key=lambda x: x["net_flow_usd"])[:15]]

    # conviction: % of book, skill-weighted via clone-alpha
    skill = {}
    try:
        ca = get_s3_json("data/13f-clone-alpha.json") or {}
        skill = {k: (m.get("skill_score") or 40)
                 for k, m in (ca.get("managers") or {}).items()}
    except Exception:
        pass
    conviction_top = []
    for a in by_ticker.values():
        if not a.get("ticker") or a["n_funds_holding"] < 1:
            continue
        conv = mx_w = 0.0
        mx_fund = None
        for fa in a.get("fund_actions") or []:
            w = fa.get("pct_of_portfolio") or 0
            if fa.get("change") == "EXIT" or w <= 0:
                continue
            conv += w * (skill.get(fa.get("fund"), 40) / 100.0)
            if w > mx_w:
                mx_w, mx_fund = w, fa.get("fund_name")
        if mx_w >= 2.0:
            r = _slim(a)
            r.update({"conviction_score": round(conv, 2),
                      "max_weight_pct": round(mx_w, 2),
                      "max_weight_fund": mx_fund})
            conviction_top.append(r)
    conviction_top.sort(key=lambda x: -x["conviction_score"])
    conviction_top = conviction_top[:15]

    # asset-class radar — 13F reality: US-listed longs only; cash is
    # proxied by T-bill ETFs, real estate by REITs/RE ETFs.
    AC_SETS = {
        "CASH_TBILLS": {"BIL", "SHV", "SGOV", "TBIL", "GBIL", "TFLO",
                        "USFR", "ICSH", "BOXX"},
        "BONDS": {"TLT", "IEF", "SHY", "IEI", "AGG", "BND", "LQD",
                  "HYG", "JNK", "TIP", "VTIP", "GOVT", "MUB", "EMB",
                  "VCIT", "VCSH", "MBB", "TMF"},
        "GOLD_PM": {"GLD", "IAU", "GLDM", "SGOL", "PHYS", "SLV",
                    "PSLV", "SIVR", "GDX", "GDXJ", "NEM", "GOLD",
                    "AEM", "WPM", "FNV", "KGC", "AU", "RGLD"},
        "CRYPTO": {"IBIT", "FBTC", "GBTC", "ARKB", "BITB", "HODL",
                   "BTCO", "EZBC", "BRRR", "ETHA", "ETHE", "ETHW",
                   "FETH", "COIN", "MSTR", "MARA", "RIOT", "CLSK",
                   "HUT", "BITF"},
        "COMMODITIES": {"DBC", "PDBC", "USO", "UNG", "DBA", "GSG",
                        "CPER", "UGA"},
        "REAL_ESTATE_ETF": {"VNQ", "IYR", "XLRE", "SCHH", "RWR",
                            "REZ", "REET"},
        "BROAD_EQUITY_ETF": {"SPY", "IVV", "VOO", "QQQ", "IWM",
                             "DIA", "VTI", "EFA", "EEM", "VEA",
                             "VWO", "ACWI", "IJH", "IJR", "MDY",
                             "RSP", "XLK", "XLF", "XLE", "XLV",
                             "XLY", "XLP", "XLI", "XLB", "XLU",
                             "SMH", "SOXX", "IBB", "XBI", "KRE",
                             "ARKK", "IVE", "IVW", "IWF", "IWD"},
    }
    import re as _re
    ETF_RX = _re.compile(r"\b(ETF|TRUST|FUND|ISHARES|SPDR|VANGUARD|"
                         r"INVESCO|PROSHARES|DIREXION)\b", _re.I)

    NM_RULES = (  # ops 3296: name-based fallback (order matters)
        (_re.compile(r"TREASUR.*BILL|T[- ]?BILL|MONEY MARKET|"
                     r"ULTRA ?SHORT", _re.I), "CASH_TBILLS"),
        (_re.compile(r"\bBOND\b|TREASUR|FLOATING RATE|"
                     r"CORPORATE DEBT|MUNI", _re.I), "BONDS"),
        (_re.compile(r"\bGOLD\b|\bSILVER\b|PRECIOUS MET", _re.I),
         "GOLD_PM"),
        (_re.compile(r"BITCOIN|ETHEREUM|\bCRYPTO", _re.I), "CRYPTO"),
        (_re.compile(r"\bREIT\b|REAL ESTATE", _re.I),
         "REAL_ESTATE_REITS"),
    )

    DEBT_RX = _re.compile(
        r"\bNOTE\b|DEBENTURE|\bBOND\b|% ?DUE|CONV\b|CVT\b",
        _re.I)

    def _classify(a):
        tk = (a.get("ticker") or "").upper()
        for cls, ss in AC_SETS.items():
            if tk in ss:
                return cls
        nm = a.get("name") or ""
        ti = a.get("title") or ""
        # ops 3297: principal-amount rows and note/debenture titles
        # are DEBT, not unresolved equities — name them as such.
        if (a.get("share_type") == "PRN" or DEBT_RX.search(ti)):
            return "DEBT_NOTES"
        for rx, cls in NM_RULES:            # ungated (3297): a bond
            if rx.search(nm):               # fund without 'ETF' in
                return cls                  # its name still classes
        if a.get("sector") == "Real Estate" or _re.search(
                r"\bREIT\b", nm, _re.I):
            return "REAL_ESTATE_REITS"
        if tk and ETF_RX.search(nm):
            return "OTHER_ETF"
        return "US_EQUITY" if tk else "UNRESOLVED"

    asset_classes = {}
    for a in by_ticker.values():
        cls = _classify(a)
        c = asset_classes.setdefault(cls, {
            "total_usd": 0, "bought_usd": 0, "sold_usd": 0,
            "net_flow_usd": 0, "n_names": 0, "top": []})
        c["total_usd"] += a.get("total_value") or 0
        c["bought_usd"] += a.get("bought_usd") or 0
        c["sold_usd"] += a.get("sold_usd") or 0
        c["net_flow_usd"] += a.get("net_flow_usd") or 0
        c["n_names"] += 1
        _dn = (a.get("name") or "").strip() \
            or ("CUSIP " + (a.get("cusip") or "")[:9])
        c["top"].append((a.get("ticker") or "?",
                         a.get("total_value") or 0,
                         a.get("net_flow_usd") or 0, _dn[:48]))
    for cls, c in asset_classes.items():
        c["top"] = [{"ticker": t, "total_usd": round(v),
                     "net_flow_usd": round(n), "name": nm}
                    for t, v, n, nm in sorted(c["top"],
                                              key=lambda x: -x[1])[:5]]
        for k in ("total_usd", "bought_usd", "sold_usd",
                  "net_flow_usd"):
            c[k] = round(c[k])
    _safe = ("CASH_TBILLS", "BONDS", "GOLD_PM")
    _tot_all = sum((asset_classes[k].get("total_usd") or 0)
                   for k in asset_classes) or 1
    safety_rotation = {
        "safe_usd": sum((asset_classes.get(k) or {}).get(
            "total_usd") or 0 for k in _safe),
        "safe_net_flow_usd": sum((asset_classes.get(k) or {}).get(
            "net_flow_usd") or 0 for k in _safe),
        "classes": list(_safe)}
    safety_rotation["safe_pct_of_book"] = round(
        100 * safety_rotation["safe_usd"] / _tot_all, 2)
    asset_classes["_note"] = (
        "13F scope: US-listed long book only. CASH = T-bill ETFs; "
        "real estate = REITs + RE ETFs; true cash/private assets are "
        "not reportable. Flows use the same value-delta basis as the "
        "NET FLOW headline.")
    # ── ops 4968 live-delta: INDUSTRY FLOWS ──────────────────────────
    # Same value-delta dollar basis as the headline, rolled up to the FMP
    # profile industry of every resolved ticker. Names without a resolved
    # industry are excluded and counted in the coverage number — an honest
    # gap, never a guess.
    ind_agg = {}
    _gross_all = 0.0
    _gross_cls = 0.0
    for a in by_ticker.values():
        _b = float(a.get("bought_usd") or 0)
        _s = float(a.get("sold_usd") or 0)
        _gross_all += _b + _s
        _ind = a.get("industry")
        if not _ind:
            continue
        _gross_cls += _b + _s
        c = ind_agg.setdefault(_ind, {
            "industry": _ind, "sector": a.get("sector"),
            "bought_usd": 0, "sold_usd": 0, "net_flow_usd": 0,
            "total_usd": 0, "new_usd": 0, "n_names": 0,
            "_add": set(), "_cut": set(), "_newf": set(), "top": []})
        c["bought_usd"] += _b
        c["sold_usd"] += _s
        c["net_flow_usd"] += _b - _s
        c["total_usd"] += float(a.get("total_value") or 0)
        c["n_names"] += 1
        for fa in a.get("fund_actions") or []:
            _ch = fa.get("change")
            if _ch in ("ADD", "NEW"):
                c["_add"].add(fa.get("fund"))
                if _ch == "NEW":
                    c["_newf"].add(fa.get("fund"))
                    c["new_usd"] += float(fa.get("value") or 0)
            elif _ch in ("TRIM", "EXIT"):
                c["_cut"].add(fa.get("fund"))
        c["top"].append((a.get("ticker") or "?", _b - _s,
                         float(a.get("total_value") or 0)))
    for c in ind_agg.values():
        c["funds_adding"] = len(c.pop("_add"))
        c["funds_cutting"] = len(c.pop("_cut"))
        c["funds_new"] = len(c.pop("_newf"))
        c["top"] = [{"ticker": t, "net_flow_usd": round(n),
                     "total_usd": round(v)}
                    for t, n, v in sorted(c["top"],
                                          key=lambda x: -abs(x[1]))[:5]]
        for k2 in ("bought_usd", "sold_usd", "net_flow_usd",
                   "total_usd", "new_usd"):
            c[k2] = round(c[k2])
    _rows = list(ind_agg.values())
    industry_flows = {
        "industries_resolved": len(_rows),
        "coverage_pct_of_gross": round(
            100 * _gross_cls / _gross_all, 1) if _gross_all else 0,
        "most_bought": sorted(
            [r for r in _rows if r["net_flow_usd"] > 0],
            key=lambda r: -r["net_flow_usd"])[:15],
        "most_sold": sorted(
            [r for r in _rows if r["net_flow_usd"] < 0],
            key=lambda r: r["net_flow_usd"])[:15],
        "fresh_money": sorted(
            [r for r in _rows if r["new_usd"] > 0],
            key=lambda r: -r["new_usd"])[:12],
        "by_industry": sorted(_rows, key=lambda r: -r["total_usd"]),
        "note": ("Industry = FMP company profile industry per resolved "
                 "ticker; unclassified names are excluded here and "
                 "reflected in coverage_pct_of_gross. Dollar basis "
                 "identical to the NET FLOW headline."),
    }

    # ── ops 4968 live-delta: NEW-SINCE + rolling first-seen ledger ──
    # The ledger is the single source of novelty truth across runs: an
    # EMPTY ledger seeds silently (nothing flashes on the deploy run);
    # after that, anything first seen within 72h drives the red flash.
    _now = datetime.now(timezone.utc)
    _now_iso = _now.isoformat(timespec="seconds")
    led = get_s3_json(LEDGER_KEY, {}) or {}
    for _cat in ("filings", "names", "smallmid", "industries"):
        led.setdefault(_cat, {})
    _seed_run = not any(led[_c] for _c in
                        ("filings", "names", "smallmid", "industries"))

    def _mark(cat, key):
        """Insert if unseen; True only for genuine (non-seed) novelty."""
        if key not in led[cat]:
            e = {"first_seen": _now_iso}
            if _seed_run:
                e["seed"] = True     # seed stock never flashes — ever
            led[cat][key] = e
            return not _seed_run
        return False

    def _age_h(e):
        if e.get("seed"):
            return 1e9               # seed entries are permanently stale
        try:
            return (_now - datetime.fromisoformat(
                e["first_seen"])).total_seconds() / 3600.0
        except Exception:
            return 1e9

    for f in successful:
        if f.get("fund_key") and f.get("accession"):
            _mark("filings", "%s:%s" % (f["fund_key"], f["accession"]))
    for tk, a in by_ticker.items():
        if not a.get("ticker"):
            continue
        _mark("names", a["ticker"])
        if (a.get("n_funds_new_position") or 0) >= 1 and                 a.get("cap_tier") in ("MICRO", "SMALL", "MID"):
            _mark("smallmid", a["ticker"])
    _ind_new = {a.get("industry") for a in by_ticker.values()
                if a.get("industry")
                and (a.get("n_funds_new_position") or 0) >= 1}
    for _ind in ind_agg:
        # truth-layer ops4969: an industry is "new" only via an actual
        # NEW position — never via the classifier cache catching up on
        # holdings that were always there.
        if _ind in _ind_new:
            _mark("industries", _ind)

    _W = 72.0
    _by_fund_now = {f.get("fund_key"): f for f in successful}
    nf_fresh = []
    for k, e in led["filings"].items():
        if _age_h(e) > _W:
            continue
        fk = k.split(":", 1)[0]
        f = _by_fund_now.get(fk) or {}
        nf_fresh.append({
            "fund_key": fk,
            "fund_name": FUND_DISPLAY_NAMES.get(fk, fk),
            "period_of_report": f.get("period_of_report"),
            "filed_at": f.get("filed_at"),
            "first_seen": e["first_seen"]})
    nf_fresh.sort(key=lambda x: x["first_seen"], reverse=True)

    smm = []
    for tk, a in by_ticker.items():
        if (a.get("n_funds_new_position") or 0) < 1 or                 a.get("cap_tier") not in ("MICRO", "SMALL", "MID"):
            continue
        _e = led["smallmid"].get(a.get("ticker") or "") or {}
        _newers = sorted({fa.get("fund_name") or fa.get("fund")
                          for fa in a.get("fund_actions") or []
                          if fa.get("change") == "NEW"})
        smm.append({
            "ticker": a.get("ticker"), "name": a.get("name"),
            "cap_tier": a.get("cap_tier"),
            "market_cap": a.get("market_cap"),
            "industry": a.get("industry"),
            "n_funds_new_position": a.get("n_funds_new_position"),
            "net_flow_usd": round(a.get("net_flow_usd") or 0),
            "funds": _newers[:4],
            "first_seen": _e.get("first_seen"),
            "fresh": _age_h(_e) <= _W if _e else False})
    smm.sort(key=lambda x: (-int(bool(x["fresh"])),
                            -(x["n_funds_new_position"] or 0),
                            -abs(x["net_flow_usd"] or 0)))
    smm = smm[:30]

    ni_fresh = []
    for _ind, e in led["industries"].items():
        if _age_h(e) > _W:
            continue
        if _ind not in _ind_new:     # ops4969b: NEW-backed only —
            continue                 # never a classifier-cache echo
        r = ind_agg.get(_ind) or {}
        ni_fresh.append({
            "industry": _ind, "sector": r.get("sector"),
            "net_flow_usd": r.get("net_flow_usd"),
            "n_names": r.get("n_names"),
            "first_seen": e["first_seen"]})
    ni_fresh.sort(key=lambda x: -abs(x.get("net_flow_usd") or 0))

    nn_fresh = []
    for tk2, e in led["names"].items():
        if _age_h(e) > _W:
            continue
        a = by_ticker.get(tk2) or {}
        nn_fresh.append({
            "ticker": tk2, "name": a.get("name"),
            "cap_tier": a.get("cap_tier"),
            "net_flow_usd": round(a.get("net_flow_usd") or 0),
            "first_seen": e["first_seen"]})
    nn_fresh.sort(key=lambda x: -abs(x.get("net_flow_usd") or 0))
    nn_fresh = nn_fresh[:40]

    _fresh_smm = sum(1 for x in smm if x.get("fresh"))
    _level = "red" if (nf_fresh or _fresh_smm or ni_fresh) else "none"
    new_since = {
        "generated_at": _now_iso, "window_h": 72,
        "seed_run": _seed_run,
        "alert": {"level": _level,
                  "fresh_counts": {"filings": len(nf_fresh),
                                   "smallmid": _fresh_smm,
                                   "industries": len(ni_fresh),
                                   "names": len(nn_fresh)}},
        "new_filings": nf_fresh,
        "new_small_mid_micro": smm,
        "new_industries": ni_fresh,
        "new_names": nn_fresh,
        "note": ("Novelty is ledger-measured: first_seen is when THIS "
                 "system first observed the item, red flash = first "
                 "seen within 72h. new_small_mid_micro always carries "
                 "this quarter's NEW small/mid/micro positions from the "
                 "filings themselves; 'fresh' marks the ones that just "
                 "surfaced. Seed run stamps the ledger without "
                 "flashing."),
    }
    # prune ledger (10d) and persist
    def _real_age_h(e):
        try:
            return (_now - datetime.fromisoformat(
                e["first_seen"])).total_seconds() / 3600.0
        except Exception:
            return 1e9
    for _cat in ("filings", "names", "smallmid", "industries"):
        led[_cat] = {k: v for k, v in led[_cat].items()
                     if _real_age_h(v) <= 240}
    try:
        put_s3_json(LEDGER_KEY, led)
    except Exception as _le:
        print(f"  ledger put FAILED (non-fatal): {_le}")

    consensus_holds = sorted(
        by_ticker.values(),
        key=lambda x: (-x["n_funds_holding"], -x["total_value"]),
    )[:30]

    rare_picks = [
        x for x in by_ticker.values()
        if x["n_funds_holding"] == 1 and x["total_value"] > 50_000_000
    ]
    rare_picks.sort(key=lambda x: -x["total_value"])
    rare_picks = rare_picks[:20]

    # Step 6: write output
    output = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        # ops 4936: successful[] is in as_completed() order (thread finish
        # order), so successful[0] made the headline quarter NON-DETERMINISTIC
        # — a stale filer finishing first would stamp the whole page with its
        # quarter. Take the MODE of the roster instead.
        "as_of_quarter": _headline_quarter(successful),
        "roster_periods": {f.get("fund_key"): f.get("period_of_report")
                           for f in successful},
        # ops 4937: measured invariant, not a claim. Empty == one ticker
        # is claimed by exactly one cusip across the whole map.
        "cusip_collisions": globals().get("_LAST_COLLISIONS") or {},
        # ops 4938c: tickers where two cusips both claim the name and SEC
        # cannot adjudicate. Kept BOTH rather than blanking a real
        # position -- named here so the ambiguity is visible, not silent.
        "cusip_unadjudicated": globals().get("_UNADJUDICATED") or [],
        # ops 4940: label-vs-filer disagreement, measured every run.
        "roster_label_mismatch": _verify_roster_labels(successful),
        # ops 4937b: mcap enrichment is unreliable for ETFs/trusts and for
        # foreign ordinaries on OTC (FMP returns local-currency or stub
        # values). Vossloh came back at $1.08M against $775M held. Publish
        # the suspects so cap_tier badges built on them are auditable
        # rather than silently wrong.
        # ops 4942: these are now REJECTED, not merely flagged — the
        # market_cap and cap_tier on each of these tickers is null in the
        # payload, so nothing downstream can badge or rank on them.
        "mcap_suspect": globals().get("_MCAP_REJECTED") or [],
        "stale_funds": [
            {"fund_key": f.get("fund_key"),
             "period_of_report": f.get("period_of_report")}
            for f in successful
            if f.get("period_of_report")
            and f.get("period_of_report") != _headline_quarter(successful)],
        "funds_total": len(WATCHLIST),
        "funds_parsed": len(successful),
        "funds_failed": len(failed),
        "fund_errors": [{"fund_key": f.get("fund_key"), "error": f.get("error")} for f in failed],
        "by_fund": {f["fund_key"]: f for f in successful},
        "aggregate_by_ticker": by_ticker,
        "dollar_flows": {"most_bought_usd": [_slim(a) for a in
                                             most_bought],
                         "most_sold_usd": [_slim(a) for a in
                                           most_sold],
                         "accumulating": accumulating,
                         "distributing": distributing},
        "top_owned": top_owned,
        "distributing": distributing,
        "conviction_top": conviction_top,
        "asset_classes": asset_classes,
        "safety_rotation": safety_rotation,
        "mcap_enriched": enriched,
        "flow_summary": flow_summary,
        "risk_appetite": risk_appetite,
        "flow_summary_directional": flow_summary_directional,
        "risk_appetite_directional": risk_appetite_directional,
        "industry_flows": industry_flows,          # ops 4968
        "new_since": new_since,                    # ops 4968
        "performance": compute_performance(successful, by_ticker),
        "most_bought": most_bought,
        "most_sold": most_sold,
        "consensus_holds": consensus_holds,
        "rare_picks": rare_picks,
        "fetch_duration_s": round(time.time() - started, 1),
    }

    put_s3_json(S3_KEY, output)
    compact = {}
    for tk, a in (by_ticker or {}).items():
        if not isinstance(a, dict):
            continue
        holding = a.get("n_funds_holding") or 0
        adding = a.get("n_funds_adding") or 0
        newp = a.get("n_funds_new_position") or 0
        if holding < 2 and adding < 1 and newp < 1:
            continue
        compact[str(tk).upper()] = {
            "ticker": str(tk).upper(),
            "name": a.get("name"),
            "n_funds_holding": holding,
            "n_funds_adding": adding,
            "n_funds_new_position": newp,
            "n_funds_trimming": a.get("n_funds_trimming"),
            "n_funds_exiting": a.get("n_funds_exiting"),
            "bought_usd": a.get("bought_usd"),
            "sold_usd": a.get("sold_usd"),
            "total_value": a.get("total_value"),
        }
    put_s3_json("data/13f-by-ticker.json", {
        "engine": "justhodl-13f-positions",
        "generated_at": output.get("generated_at"),
        "as_of_quarter": output.get("as_of_quarter"),
        "cadence": "quarterly_lagged",
        "note": "Compact ticker index for the overlay. Not live institutional activity. Full tape remains data/13f-positions.json (do not fetch in the browser).",
        "n": len(compact),
        "tickers": compact,
    })
    def _fund_slim(f):
        cs = f.get("changes_summary") or {}
        def _tk(arr):
            out = []
            for p in (arr or [])[:8]:
                if isinstance(p, dict):
                    out.append({"ticker": p.get("ticker"), "cusip": p.get("cusip"),
                                "name": p.get("name") or p.get("resolved_name")})
            return out
        return {
            "fund_key": f.get("fund_key"),
            "fund_name": f.get("fund_name"),
            "period_of_report": f.get("period_of_report"),
            "n_positions": f.get("n_positions"),
            "total_value_usd": f.get("total_value_usd"),
            "flow": f.get("flow"),
            "risk": f.get("risk"),
            "changes_summary": {
                "n_adds": cs.get("n_adds"), "n_new": cs.get("n_new"),
                "n_trims": cs.get("n_trims"), "n_exits": cs.get("n_exits"),
                "new": _tk(cs.get("new")), "exits": _tk(cs.get("exits")),
            },
        }
    put_s3_json("data/13f-desk.json", {
        "engine": "justhodl-13f-positions",
        "generated_at": output.get("generated_at"),
        "as_of_quarter": output.get("as_of_quarter"),
        "cadence": "quarterly_lagged",
        "note": "Bloomberg-style 13F board. Quarterly, lagged (~45d). Not live institutional prints. Full tape is data/13f-positions.json.",
        "funds_parsed": output.get("funds_parsed"),
        "funds_total": output.get("funds_total"),
        "n_tickers": len(by_ticker),
        "total_aum": sum((f.get("total_value_usd") or 0) for f in successful),
        "flow_summary": flow_summary,
        "flow_summary_directional": flow_summary_directional,
        "risk_appetite": risk_appetite,
        "risk_appetite_directional": risk_appetite_directional,
        "dollar_flows": output.get("dollar_flows"),
        "most_bought": (most_bought or [])[:25],
        "most_sold": (most_sold or [])[:25],
        "top_owned": top_owned,
        "accumulating": accumulating,
        "distributing": distributing,
        "conviction_top": conviction_top,
        "consensus_holds": output.get("consensus_holds"),
        "rare_picks": output.get("rare_picks"),
        "asset_classes": asset_classes,
        "safety_rotation": safety_rotation,
        "industry_flows": output.get("industry_flows"),
        "new_since": output.get("new_since"),
        "performance": output.get("performance"),
        "by_fund": {k: _fund_slim(f) for k, f in (output.get("by_fund") or {}).items()},
    })
    print(f"13F positions: {len(successful)} funds parsed | "
          f"{len(by_ticker)} unique tickers | "
          f"top buy: {most_bought[0]['ticker'] if most_bought else '?'}")

    # ops 4968: when a genuinely new filing just landed, refresh the AI
    # brief so the commentary tracks the data instead of trailing it by
    # a day. Best-effort — never blocks the publish.
    try:
        if any(x.get("first_seen") == new_since.get("generated_at")
               for x in (new_since.get("new_filings") or [])) and \
                not new_since.get("seed_run"):
            chain_guard.lambda_client().invoke(
                FunctionName="justhodl-page-ai-commentary",
                InvocationType="Event",
                Payload=json.dumps({"page": "13f"}).encode())
            print("  live-delta: ai-commentary(13f) refresh fired")
    except Exception as _ce:
        print(f"  ai-commentary refire FAILED (non-fatal): {_ce}")

    # ─── ALERTS ────────────────────────────────────────────────────────
    # Compare new output vs prior_run, fire Telegram on meaningful changes.
    try:
        prior_quarter = (prior_run or {}).get("as_of_quarter")
        new_quarter = output.get("as_of_quarter")
        alerts = []

        # 0. ops 4968: NEW FILING(S) LANDED — fires within minutes of
        # EDGAR, ledger-deduped so each accession alerts exactly once.
        _nf_now = [x for x in (new_since.get("new_filings") or [])
                   if x.get("first_seen") == new_since.get("generated_at")]
        if _nf_now and not new_since.get("seed_run"):
            _nf_lines = "\n".join(
                f"• <b>{x['fund_name']}</b> — {x.get('period_of_report')}"
                f" (filed {x.get('filed_at')})" for x in _nf_now[:6])
            alerts.append(
                f"🚨 <b>NEW 13F FILING{'S' if len(_nf_now) > 1 else ''}"
                f" ON EDGAR</b>\n{_nf_lines}\n\n"
                f"<a href='https://justhodl.ai/13f.html'>"
                f"justhodl.ai/13f</a>")

        # 1. QUARTER ADVANCE — biggest signal (only fires once per quarter)
        if prior_quarter and new_quarter and prior_quarter != new_quarter:
            top_buys_str = ", ".join(
                f"{x['ticker']}(score{x['net_action_score']:+d})"
                for x in most_bought[:5] if x.get("ticker")
            )
            top_sells_str = ", ".join(
                f"{x['ticker']}(score{x['net_action_score']:+d})"
                for x in most_sold[:5] if x.get("ticker")
            )
            alerts.append(
                f"🐋 <b>13F QUARTER ADVANCE</b>\n"
                f"<b>{prior_quarter} → {new_quarter}</b>\n"
                f"{len(successful)} of {len(WATCHLIST)} funds filed.\n\n"
                f"<b>TOP NEW CONSENSUS BUYS:</b>\n{top_buys_str}\n\n"
                f"<b>TOP CONSENSUS SELLS:</b>\n{top_sells_str}\n\n"
                f"<a href='https://justhodl.ai/smart-money/'>justhodl.ai/smart-money/</a>"
            )

        # 2. NEW STRONG-CONSENSUS BUYS — score >= +8 that wasn't strong-consensus last run
        prior_strong_buys = set()
        for x in (prior_run or {}).get("most_bought", []):
            if (x.get("net_action_score") or 0) >= 8 and x.get("ticker"):
                prior_strong_buys.add(x["ticker"])
        new_strong_buys = []
        for x in most_bought:
            if (x.get("net_action_score") or 0) >= 8 and x.get("ticker") and x["ticker"] not in prior_strong_buys:
                new_strong_buys.append(x)
        if new_strong_buys:
            buys_detail = "\n".join(
                f"• <b>{x['ticker']}</b> score {x['net_action_score']:+d} · "
                f"{x['n_funds_holding']} hold · +{x['n_funds_adding']} add · "
                f"{x['n_funds_new_position']} NEW · −{x['n_funds_trimming']} trim"
                for x in new_strong_buys[:4]
            )
            alerts.append(
                f"🐋 <b>NEW STRONG-CONSENSUS BUYS (score ≥ +8)</b>\n{buys_detail}\n\n"
                f"<a href='https://justhodl.ai/smart-money/'>justhodl.ai/smart-money/</a>"
            )

        # 3. NEW STRONG-CONSENSUS SELLS — score <= -8 that wasn't last run
        prior_strong_sells = set()
        for x in (prior_run or {}).get("most_sold", []):
            if (x.get("net_action_score") or 0) <= -8 and x.get("ticker"):
                prior_strong_sells.add(x["ticker"])
        new_strong_sells = []
        for x in most_sold:
            if (x.get("net_action_score") or 0) <= -8 and x.get("ticker") and x["ticker"] not in prior_strong_sells:
                new_strong_sells.append(x)
        if new_strong_sells:
            sells_detail = "\n".join(
                f"• <b>{x['ticker']}</b> score {x['net_action_score']:+d} · "
                f"{x['n_funds_holding']} hold · −{x['n_funds_trimming']} trim · "
                f"{x['n_funds_exiting']} EXIT"
                for x in new_strong_sells[:4]
            )
            alerts.append(
                f"🐋 <b>NEW STRONG-CONSENSUS SELLS (score ≤ −8)</b>\n{sells_detail}"
            )

        # 4. FAMOUS-FUND MOVES — Berkshire, Burry (Scion), Klarman (Baupost),
        #    Einhorn (Greenlight), Ackman (Pershing) — small fund books, every move matters
        FAMOUS = {"BERKSHIRE", "SCION", "BAUPOST", "GREENLIGHT", "PERSHING", "LONE_PINE"}
        prior_famous_actions = {}
        for fname, fdata in (prior_run or {}).get("by_fund", {}).items():
            if fname in FAMOUS and isinstance(fdata, dict):
                cs = fdata.get("changes_summary") or {}
                prior_famous_actions[fname] = {
                    "new": {p.get("ticker") for p in (cs.get("new") or []) if p.get("ticker")},
                    "exits": {p.get("ticker") for p in (cs.get("exits") or []) if p.get("ticker")},
                }
        famous_changes = []
        for fname, fdata in (output.get("by_fund") or {}).items():
            if fname not in FAMOUS or not isinstance(fdata, dict): continue
            cs = fdata.get("changes_summary") or {}
            cur_new = {p.get("ticker") for p in (cs.get("new") or []) if p.get("ticker")}
            cur_exits = {p.get("ticker") for p in (cs.get("exits") or []) if p.get("ticker")}
            prior = prior_famous_actions.get(fname, {"new": set(), "exits": set()})
            delta_new = cur_new - prior["new"]
            delta_exits = cur_exits - prior["exits"]
            if delta_new or delta_exits:
                fname_pretty = fdata.get("fund_name", fname)
                if delta_new:
                    famous_changes.append(
                        f"• <b>{fname_pretty}</b> NEW: {', '.join(sorted(delta_new))[:200]}"
                    )
                if delta_exits:
                    famous_changes.append(
                        f"• <b>{fname_pretty}</b> EXIT: {', '.join(sorted(delta_exits))[:200]}"
                    )
        if famous_changes:
            alerts.append(
                "🐋 <b>FAMOUS-FUND MOVES</b>\n" + "\n".join(famous_changes[:8])
            )

        # Send all alerts
        TG_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
        TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "")
        if alerts and TG_TOKEN and TG_CHAT:
            import urllib.request as _ur
            for msg in alerts:
                try:
                    body = json.dumps({
                        "chat_id": TG_CHAT, "text": msg,
                        "parse_mode": "HTML", "disable_web_page_preview": True,
                    }).encode("utf-8")
                    req = _ur.Request(
                        f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                        data=body, headers={"Content-Type": "application/json"})
                    _ur.urlopen(req, timeout=10).read()
                    print(f"[13f-alert] sent: {msg[:80]}")
                except Exception as e:
                    print(f"[13f-alert] err: {e}")
        elif alerts:
            print(f"[13f-alert] {len(alerts)} alerts but no Telegram creds — would have fired")
    except Exception as e:
        print(f"[13f-alert] exception in alert block: {e}")

    return {
        "statusCode": 200,
        "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*"},
        "body": json.dumps({
            "ok": True,
            "funds_parsed": len(successful),
            "funds_failed": len(failed),
            "tickers_aggregated": len(by_ticker),
        }),
    }
