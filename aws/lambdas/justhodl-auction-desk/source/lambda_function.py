"""justhodl-auction-desk -- the Treasury auctions desk engine (ops 5180, 2026-09-03).

Institutional measurement contract: preserve instrument and quote identity,
separate prior-close context from true WI tails, and do not infer monetary
easing or a trade from Treasury buyback fill.

Sources (all public, no keys):
  * TreasuryDirect TA_WS securities/auctioned  -- SAME-DAY results (minutes after
    the 1:00pm ET close): high yield/rate, bid-to-cover, dealer/direct/indirect
    takedown, allotted-at-high, SOMA add-on, offering size.
  * TreasuryDirect TA_WS securities/announced + upcoming -- the forward calendar.
  * FiscalData accounting/od/auctions_query -- deep history (bank backfill).
  * FiscalData accounting/od/buybacks_operations + buybacks_security_details --
    supplied Treasury buyback operations (max par, offered, accepted, bucket,
    type) and date-matched security samples; full coverage is unverified.
  * data/warm/treasury-par/curve.json.gz (the fleet's Treasury par-curve bank) --
    prior-close par yield of the matching tenor, for the tail proxy.

Analysis (deterministic, every number shown comes from the sources above):
  * per auction: participation z-scores against verified instrument, term and
    reopening cohorts. Prior-close nominal par gaps are context only, excluded
    from the score; TIPS, FRNs and unknown instruments have no nominal gap.
  * per buyback: fill vs maximum, offered/accepted coverage, size percentile
    against strictly earlier comparable operations; large high-fill labels describe
    par amounts only. Cash, reserve and duration effects remain unmeasured.
  * per day: descriptive headline and deterministic explanation from computed
    facts, with no paid AI and no inferred portfolio allocation.

Outputs:
  data/auction-desk.json                          latest (page feed)
  data/warm/treasury-auctions/history.json.gz     auction bank (3y+, keyed cusip|date)
  data/warm/treasury-auctions/buybacks.json       buyback bank
  data/warm/treasury-auctions/daily/{date}.json   day archive (incl. AI note)
"""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
import gzip
import io
import al_run
import auction_buybacks
import auction_delivery_store
import auction_interpretation
import auction_participation
import auction_reactions
from auction_weighting import weighted_summary
from auction_issuance import IssuanceLedger, apply_overlay, day as issuance_day
from auction_scoring import score_auction
import json
import math
import os
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

import bisect

import boto3
from treasury_instruments import instrument_fields, comparable_cohort, nominal_par_eligible

try:
    import crisis_scoring  # vendored justhodl-auction-crisis-detector scoring (same math for the 1996-> composite)
except Exception:  # pragma: no cover
    crisis_scoring = None

VERSION = "1.7.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = "data/auction-desk.json"
HIST_KEY = "data/warm/treasury-auctions/history.json.gz"
BUY_KEY = "data/warm/treasury-auctions/buybacks.json"
DAILY_PREFIX = "data/warm/treasury-auctions/daily/"
PAR_KEY = "data/warm/treasury-par/curve.json.gz"
FULL_KEY = "data/warm/treasury-auctions/history-full.json.gz"     # raw FiscalData rows since 1996 (composite history + reactions)
ASSETS_KEY = "data/warm/treasury-auctions/assets.json.gz"
COMPOSITE_KEY = "data/warm/treasury-auctions/composite-history.json"
REACT_KEY = "data/warm/treasury-auctions/reactions.json"
MAX_CACHE_BYTES = 128 * 1024 * 1024
MAX_HTTP_BYTES = 128 * 1024 * 1024
BANK_KEYS = frozenset((HIST_KEY, BUY_KEY, FULL_KEY, ASSETS_KEY))
_BANK_CONDITIONS = {}
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
FULL_FIELDS = ("cusip", "security_type", "security_term", "auction_date", "issue_date", "maturity_date", "high_rate", "high_yield",
               "high_discnt_rate", "high_investment_rate", "low_rate", "low_yield", "low_discnt_rate", "median_rate", "median_yield",
               "median_discnt_rate", "bid_to_cover_ratio", "primary_dealer_accepted", "direct_bidder_accepted", "indirect_bidder_accepted",
               "allocation_pctage", "total_accepted", "comp_accepted", "noncomp_accepted", "soma_accepted", "offering_amt", "reopening", "int_rate",
               "inflation_index_security", "floating_rate", "original_security_term", "high_discnt_margin")
ASSETS = [("SPY", "S&P 500", "stocks"), ("QQQ", "Nasdaq 100", "stocks"), ("IWM", "Small caps", "stocks"),
          ("TLT", "Long Treasuries", "bonds"), ("IEF", "7-10Y Treasuries", "bonds"), ("HYG", "High-yield credit", "credit"),
          ("BTC-USD", "Bitcoin", "crypto"), ("ETH-USD", "Ether", "crypto"), ("GLD", "Gold", "gold"), ("SLV", "Silver", "silver"),
          ("VNQ", "Real estate (REITs)", "real estate"), ("UUP", "US dollar", "fx"), ("USO", "Oil", "commodities"), ("EEM", "Emerging markets", "stocks")]
HORIZONS = (("same_day", 0), ("d1", 1), ("d5", 5), ("d20", 20))
TD = "https://www.treasurydirect.gov/TA_WS/securities/"
FD = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/"
UA = "justhodl-auction-desk/" + VERSION
s3 = boto3.client("s3", region_name="us-east-1")

TERM_TENOR = {"4-Week": "1M", "8-Week": "2M", "13-Week": "3M", "17-Week": "4M", "26-Week": "6M", "52-Week": "1Y",
              "2-Year": "2Y", "3-Year": "3Y", "5-Year": "5Y", "7-Year": "7Y", "10-Year": "10Y", "20-Year": "20Y", "30-Year": "30Y",
              "9-Year 10-Month": "10Y", "9-Year 11-Month": "10Y", "19-Year 10-Month": "20Y", "19-Year 11-Month": "20Y",
              "29-Year 10-Month": "30Y", "29-Year 11-Month": "30Y", "4-Year 10-Month": "5Y", "4-Year 11-Month": "5Y",
              "6-Year 10-Month": "7Y", "6-Year 11-Month": "7Y", "1-Year 11-Month": "2Y", "2-Year 11-Month": "3Y"}


# ─────────────────────────── io helpers ──────────────────────────────
def _now():
    return datetime.now(timezone.utc)


def _iso():
    return _now().isoformat(timespec="seconds")


def _get_json(url, timeout=30):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json", "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        if getattr(r, 'status', 200) != 200:
            raise ValueError('HTTP JSON request did not return status 200')
        headers = getattr(r, 'headers', None) or {}
        declared = headers.get('Content-Length')
        if declared is not None:
            lengths = headers.get_all('Content-Length') if hasattr(headers, 'get_all') else [declared]
            if len(lengths) != 1 or headers.get('Transfer-Encoding'):
                raise ValueError('HTTP response has ambiguous body length')
            declared = declared.strip() if isinstance(declared, str) else ''
            if not declared or not declared.isascii() or not declared.isdecimal():
                raise ValueError('HTTP response has invalid body length')
            declared = int(declared)
            if declared > MAX_HTTP_BYTES:
                raise ValueError('HTTP response exceeds its complete-byte limit')
        raw = _read_bytes(r, MAX_HTTP_BYTES, 'HTTP response')
        if declared is not None and len(raw) != declared:
            raise ValueError('HTTP response body length does not match received bytes')
        return json.loads(raw, object_pairs_hook=_cache_object,
                          parse_constant=_invalid_http_number, parse_float=_http_float)


def _invalid_http_number(value):
    raise ValueError('HTTP JSON contains a nonfinite number')


def _http_float(value):
    result = float(value)
    if not math.isfinite(result):
        return _invalid_http_number(value)
    return result


def _cache_bytes(stream):
    return _read_bytes(stream, MAX_CACHE_BYTES, 'Cached input')


def _read_bytes(stream, limit, label):
    """Consume the complete bounded response, including short-read streams."""
    chunks, length = [], 0
    try:
        while True:
            chunk = stream.read(min(65536, limit + 1 - length))
            if not chunk:
                return b''.join(chunks)
            length += len(chunk)
            if length > limit:
                raise ValueError(label + ' exceeds its complete-byte limit')
            chunks.append(chunk)
    finally:
        stream.close()


def _cache_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('Duplicate JSON field')
        result[key] = value
    return result


def _s3_json(key, default=None):
    _BANK_CONDITIONS.pop(key, None)
    try:
        response = s3.get_object(Bucket=BUCKET, Key=key)
    except Exception as exc:
        # A denied, interrupted or corrupt read is not an absent bank. Let the
        # caller fail or mark the dependent section unavailable, preserving the
        # unread bytes rather than overwriting retained history with defaults.
        failure = getattr(exc, 'response', None)
        error = failure.get('Error') if isinstance(failure, dict) else None
        code = str(error.get('Code', '')) if isinstance(error, dict) else ''
        if code in ('NoSuchKey', '404'):
            if key in BANK_KEYS:
                _BANK_CONDITIONS[key] = {'IfNoneMatch': '*'}
            return default
        raise
    raw = _cache_bytes(response['Body'])
    if key.endswith('.gz'):
        raw = _cache_bytes(gzip.GzipFile(fileobj=io.BytesIO(raw)))
    doc = json.loads(raw, object_pairs_hook=_cache_object)
    if not isinstance(doc, dict):
        raise ValueError('Cached input must be a complete JSON object')
    fields = {HIST_KEY:'records', BUY_KEY:'operations', FULL_KEY:'rows', ASSETS_KEY:'series', PAR_KEY:'rows'}
    field = fields.get(key)
    if field and not isinstance(doc.get(field), dict):
        raise ValueError('Cached bank is missing its record mapping: ' + field)
    if key in (HIST_KEY, BUY_KEY, FULL_KEY, ASSETS_KEY) and any(not isinstance(row, dict) for row in doc[field].values()):
        raise ValueError('Cached bank contains a malformed record')
    if key == BUY_KEY and 'superseded_operations' in doc and (not isinstance(doc['superseded_operations'], dict) or
            any(not isinstance(row, dict) for row in doc['superseded_operations'].values())):
        raise ValueError('Cached retired buyback evidence is malformed')
    if key in BANK_KEYS:
        etag = response.get('ETag')
        if not isinstance(etag, str) or len(etag) < 3 or not etag.startswith('"') or not etag.endswith('"'):
            raise ValueError('Owned bank read requires a version ETag')
        _BANK_CONDITIONS[key] = {'IfMatch': etag}
    return doc


def _put_json(key, obj, gz=False):
    condition = {}
    if key in BANK_KEYS:
        # Consume this read version even on a failed write. An ambiguous retry
        # must read and merge the current bank again, never blindly overwrite it.
        condition = _BANK_CONDITIONS.pop(key, None)
        if condition is None:
            raise ValueError('Owned bank write requires a complete versioned read')
    body = json.dumps(obj, separators=(",", ":"), default=str).encode()
    kw = {"Bucket": BUCKET, "Key": key, "ContentType": "application/json", "CacheControl": "no-cache"}
    if gz:
        body = gzip.compress(body)
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Body=body, **kw, **condition)


def _f(v):
    try:
        if v is None or v == "" or v == "null":
            return None
        value = float(str(v).replace(",", ""))
        return value if math.isfinite(value) else None
    except Exception:
        return None


def _d(v):
    return str(v or "")[:10] or None


def _first(*values):
    for value in values:
        if value is not None:
            return value
    return None


# ─────────────────────────── ingestion ───────────────────────────────
def td_legacy(r):
    """TreasuryDirect renamed its result fields in late 2026 (auctionDate -> competitiveAuctionCloseDate,
    totalAccepted -> grandTotalParAwarded, ...). Fill the old names from the new ones where the old are empty,
    so rows of either shape read the same. Investor-class accepted/tendered amounts stay competitive-only,
    as in Treasury's results release."""
    if not isinstance(r, dict):
        return r
    out = dict(r)
    pairs = (("auctionDate", ("competitiveAuctionCloseDate",)),
             ("totalAccepted", ("grandTotalParAwarded",)), ("totalTendered", ("grandTotalParRecognized",)),
             ("primaryDealerAccepted", ("primaryDealersCompetitiveParAwarded",)),
             ("directBidderAccepted", ("directBiddersCompetitiveParAwarded",)),
             ("indirectBidderAccepted", ("indirectBiddersCompetitiveParAwarded",)),
             ("primaryDealerTendered", ("primaryDealersCompetitiveParRecognized",)),
             ("directBidderTendered", ("directBiddersCompetitiveParRecognized",)),
             ("indirectBidderTendered", ("indirectBiddersCompetitiveParRecognized",)),
             ("competitiveAccepted", ("subtotalCompetitiveParAwardedInsideOfOfferingAmount",)),
             ("competitiveTendered", ("subtotalCompetitiveParRecognizedInsideOfOfferingAmount",)),
             ("somaAccepted", ("somaNoncompetitiveParAwarded",)),
             ("highInvestmentRate", ("investmentRate",)), ("highDiscountRate", ("highRate",)),
             ("averageMedianYield", ("medianYield",)), ("averageMedianDiscountRate", ("medianRate",)),
             ("averageMedianDiscountMargin", ("medianDiscountMargin",)), ("lowDiscountRate", ("lowRate",)),
             ("allocationPercentage", ("allottedAtHighYieldPercentage", "allottedAtHighRatePercentage",
                                       "allottedAtHighDiscountMarginPercentage")),
             ("tips", ("inflationProtected", "inflationIndexSecurity")),
             ("pdfFilenameCompetitiveResults", ("treasuryAuctionResultsPressReleaseFileName",)))
    for old, news in pairs:
        if out.get(old) in (None, ""):
            for new in news:
                if out.get(new) not in (None, ""):
                    out[old] = out[new]
                    break
    if out.get("noncompetitiveAccepted") in (None, "") and out.get("subtotalNoncompetitiveParAwardedInsideOfOfferingAmount") not in (None, ""):
        # the old figure left out FIMA's noncompetitive awards (checked against FiscalData, ops 7589)
        try:
            out["noncompetitiveAccepted"] = str(float(out["subtotalNoncompetitiveParAwardedInsideOfOfferingAmount"])
                                                - float(out.get("fimaNoncompetitiveParAwarded") or 0))
        except (TypeError, ValueError):
            pass
    return out


def norm_td(r):
    """TreasuryDirect auctioned/announced row -> canonical record."""
    r = td_legacy(r)
    ttype = str(r.get("securityType") or "")
    term = str(r.get("securityTerm") or "")
    hy = _f(r.get("highYield"))
    hir = _f(r.get("highInvestmentRate"))
    hdr = _f(r.get("highDiscountRate"))
    return {
        **instrument_fields(r, "treasurydirect"),
        "cusip": r.get("cusip"), "type": ttype, "term": term, "tenor": TERM_TENOR.get(term),
        "reopening": str(r.get("reopening") or "").lower() == "yes",
        "auction_date": _d(r.get("auctionDate")), "issue_date": _d(r.get("issueDate")), "maturity_date": _d(r.get("maturityDate")),
        "announcement_date": _d(r.get("announcementDate")),
        "high_yield": hy if hy is not None else hir,          # bond-equivalent for bills (investment rate)
        "high_discount_rate": hdr, "high_discount_margin": _f(r.get("highDiscountMargin")), "interest_rate": _f(r.get("interestRate")),
        "btc": _f(r.get("bidToCoverRatio")),
        "pd": _f(r.get("primaryDealerAccepted")), "direct": _f(r.get("directBidderAccepted")), "indirect": _f(r.get("indirectBidderAccepted")),
        "pd_tendered": _f(r.get("primaryDealerTendered")), "direct_tendered": _f(r.get("directBidderTendered")), "indirect_tendered": _f(r.get("indirectBidderTendered")),
        "total_accepted": _f(r.get("totalAccepted")), "total_tendered": _f(r.get("totalTendered")),
        "competitive_accepted": _f(r.get("competitiveAccepted")), "competitive_tendered": _f(r.get("competitiveTendered")), "noncompetitive_accepted": _f(r.get("noncompetitiveAccepted")),
        # median / low on the same basis as high_yield (bills: investment rate; FRN: discount margin)
        "median_yield": _first(_f(r.get("averageMedianYield")), _f(r.get("averageMedianDiscountMargin"))),
        "low_yield": _first(_f(r.get("lowYield")), _f(r.get("lowDiscountMargin"))),
        "median_discount_rate": _f(r.get("averageMedianDiscountRate")), "low_discount_rate": _f(r.get("lowDiscountRate")),
        "allocation_pct": _f(r.get("allocationPercentage")), "soma": _f(r.get("somaAccepted")),
        "offering": _f(r.get("offeringAmount")), "results_pdf": r.get("pdfFilenameCompetitiveResults") or None, "src": "treasurydirect",
    }


def norm_fd(r):
    """FiscalData auctions_query row -> canonical record."""
    term = str(r.get("security_term") or "")
    hy = _f(r.get("high_yield"))
    hir = _f(r.get("high_investment_rate"))
    return {
        **instrument_fields(r, "fiscaldata"),
        "cusip": r.get("cusip"), "type": str(r.get("security_type") or ""), "term": term, "tenor": TERM_TENOR.get(term),
        "reopening": str(r.get("reopening") or "").lower() == "yes",
        "auction_date": _d(r.get("auction_date")), "issue_date": _d(r.get("issue_date")), "maturity_date": _d(r.get("maturity_date")),
        "announcement_date": _d(r.get("announcemt_date") or r.get("announcement_date")),
        "high_yield": hy if hy is not None else hir, "high_discount_rate": _f(r.get("high_discnt_rate")), "high_discount_margin": _f(r.get("high_discnt_margin")),
        "interest_rate": _f(r.get("int_rate")), "btc": _f(r.get("bid_to_cover_ratio")),
        "pd": _f(r.get("primary_dealer_accepted")), "direct": _f(r.get("direct_bidder_accepted")), "indirect": _f(r.get("indirect_bidder_accepted")),
        "pd_tendered": _f(r.get("primary_dealer_tendered")), "direct_tendered": _f(r.get("direct_bidder_tendered")), "indirect_tendered": _f(r.get("indirect_bidder_tendered")),
        "total_accepted": _f(r.get("total_accepted")), "total_tendered": _f(r.get("total_tendered")),
        "competitive_accepted": _f(r.get("comp_accepted")), "competitive_tendered": _f(r.get("comp_tendered")), "noncompetitive_accepted": _f(r.get("noncomp_accepted")),
        "median_yield": _first(_f(r.get("avg_med_yield")), _f(r.get("avg_med_discnt_margin"))),
        "low_yield": _first(_f(r.get("low_yield")), _f(r.get("low_discnt_margin"))),
        "median_discount_rate": _f(r.get("avg_med_discnt_rate")), "low_discount_rate": _f(r.get("low_discnt_rate")),
        "allocation_pct": _f(r.get("allocation_pctage")), "soma": _f(r.get("soma_accepted")),
        "offering": _f(r.get("offering_amt")), "results_pdf": r.get("pdf_filenm_comp_results") or None, "src": "fiscaldata",
    }


def fetch_td(path, days=None):
    url = TD + path + "?format=json" + ("&days=%d" % days if days else "")
    rows = _get_json(url)
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError('TreasuryDirect response must be a complete row array')
    return rows


def fetch_td_span(days):
    """Every sale of the last `days` days. The plain "auctioned" list names a CUSIP once, with its newest sale, and drops bills
    already repaid, so a six-week bill sold again as a four-week one hides its earlier sale; asked by a span of days it does not."""
    day = lambda back: (_now() - timedelta(days=back)).strftime("%m/%d/%Y")
    rows = _get_json(TD + "search?format=json&dateFieldName=competitiveAuctionCloseDate&startDate=%s&endDate=%s" % (day(days), day(0)))
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError('TreasuryDirect response must be a complete row array')
    return rows


def fetch_fd(dataset, params, max_pages=40, proof_out=None):
    # Every caller must receive all declared pages. Optional proof collection is
    # not permission to silently accept an error response or a truncated set.
    if type(max_pages) is not int or max_pages < 1:
        raise ValueError('FiscalData page limit must be a positive integer')
    size = params.get('page[size]', 1000)
    if type(size) is not int or size < 1:
        raise ValueError('FiscalData page size must be a positive integer')
    out, page, expected = [], 1, None
    while page <= max_pages:
        q = dict(params)
        q['page[number]'] = page
        q.setdefault('page[size]', size)
        q.setdefault('format', 'json')
        url = FD + dataset + '?' + urllib.parse.urlencode(q, safe=':,-[]')
        body = _get_json(url)
        if not isinstance(body, dict) or not isinstance(body.get('data'), list) or not isinstance(body.get('meta'), dict):
            raise ValueError('FiscalData response is missing its row array or pagination metadata')
        data, meta = body['data'], body['meta']
        total, pages = meta.get('total-count'), meta.get('total-pages')
        if type(total) is not int or type(pages) is not int or total < 0 or not 1 <= pages <= max_pages:
            raise ValueError('FiscalData requires complete bounded pagination metadata')
        if pages != max(1, (total + size - 1) // size):
            raise ValueError('FiscalData page count does not match the requested page size')
        if expected is None:
            expected = (total, pages)
        if expected != (total, pages):
            raise ValueError('FiscalData pagination changed during acquisition')
        wanted = min(size, total - (page - 1) * size)
        if len(data) != wanted or any(not isinstance(row, dict) for row in data):
            raise ValueError('FiscalData page is incomplete or contains malformed rows')
        if 'count' in meta and (type(meta['count']) is not int or meta['count'] != len(data)):
            raise ValueError('FiscalData reported page count does not match received rows')
        out.extend(data)
        if page == pages:
            break
        page += 1
    if expected is None or len(out) != expected[0] or page != expected[1]:
        raise ValueError('FiscalData pagination incomplete')
    if proof_out is not None:
        proof_out.append({'rows': len(out), 'pages': expected[1], 'complete': True})
    return out


def rec_key(r):
    return "%s|%s" % (r.get("cusip"), r.get("auction_date"))


SUPPLEMENT_FIELDS = ("pd_tendered", "direct_tendered", "indirect_tendered", "competitive_tendered",
                     "median_yield", "low_yield", "median_discount_rate", "low_discount_rate", "results_pdf")


# ─────────────────────────── par curve (tail proxy) ──────────────────
_PAR_DATES = {}


def par_prev_close(par_rows, auction_date, tenor):
    """Par yield of `tenor` on the last curve date strictly before the auction date."""
    if not par_rows or not tenor or not auction_date:
        return None, None
    key = id(par_rows)
    if key not in _PAR_DATES or _PAR_DATES[key][0] is not par_rows:
        _PAR_DATES[key] = (par_rows, sorted(par_rows))
    dates = _PAR_DATES[key][1]
    i = bisect.bisect_left(dates, auction_date) - 1
    if i < 0:
        return None, None
    d = dates[i]
    try:
        if (datetime.fromisoformat(auction_date) - datetime.fromisoformat(d)).days > 7:
            return None, d
    except (TypeError, ValueError):
        return None, d
    v = (par_rows.get(d) or {}).get(tenor)
    return (_f(v), d) if v is not None else (None, d)


# ─────────────────────────── analysis ────────────────────────────────
def shares(r):
    return auction_participation.shares(r)


def z(value, hist):
    return auction_participation.standardize(value, hist)['z']


def analyze_bank(bank_sorted, par_rows, today):
    """Grade every settled auction in the bank (O(n): trailing-12 via per-tenor groups)."""
    groups, group_dates = {}, {}
    out = []
    for r in bank_sorted:
        if r["auction_date"] > today:
            continue
        cohort = auction_participation.cohort(r)
        g = groups.setdefault(cohort, []) if cohort is not None else []
        dates = group_dates.setdefault(cohort, []) if cohort is not None else []
        before = bisect.bisect_left(dates, r['auction_date'])
        out.append(analyze_auction(r, None, par_rows, prior=g[max(0, before-12):before]))
        if cohort is not None:
            g.append(r)
            dates.append(r['auction_date'])
    return out


def analyze_auction(r, bank_sorted, par_rows, prior=None):
    """Participation grade against comparable instruments; prior-close gap is context."""
    a = dict(r)
    if not r.get("instrument_contract"):
        # Legacy warehouse rows predate retained instrument flags. Keep their
        # observations, but never infer nominal/TIPS/FRN identity from size.
        a.update(instrument_kind="UNKNOWN", instrument_classification_status="unverified",
                 quote_basis=None, instrument_contract=None,
                 instrument_missing_reason="Legacy row lacks original security classification fields")
    a.update(shares(r))
    if prior is None:
        cohort = auction_participation.cohort(r)
        prior = [b for b in (bank_sorted or []) if cohort is not None and auction_participation.cohort(b) == cohort and b["auction_date"] < r["auction_date"]][-12:]
    else:
        prior = [b for b in prior if auction_participation.cohort(r) is not None and auction_participation.cohort(b) == auction_participation.cohort(r) and b["auction_date"] < r["auction_date"]][-12:]
    for b in prior:
        b.update(shares(b))
    par, par_date = par_prev_close(par_rows, r["auction_date"], r.get("tenor")) if nominal_par_eligible(r) else (None, None)
    a["par_prev_close"], a["par_prev_date"] = par, par_date
    a["tail_bp"] = round((r["high_yield"] - par) * 100, 1) if (r.get("high_yield") is not None and par is not None) else None
    a["prior_close_concession_bp"] = a["tail_bp"]
    a["wi_tail_bp"] = None
    a["tail_basis"] = "prior_close_nominal_par_context_only" if nominal_par_eligible(r) else "incomparable_or_unverified_instrument"
    a["tail_legacy_alias"] = "tail_bp aliases prior_close_concession_bp; it is not a when-issued tail and does not vote in the demand score"
    a["tail_missing_reason"] = None if a["tail_bp"] is not None else (
        "Auction yield or a dated nominal par curve within seven days is unavailable" if nominal_par_eligible(r)
        else "TIPS real yields, FRN margins and unknown instruments cannot use nominal par yields")
    tails = []
    for b in prior:
        bp, _ = par_prev_close(par_rows, b["auction_date"], b.get("tenor")) if nominal_par_eligible(b) else (None, None)
        tails.append(round((b["high_yield"] - bp) * 100, 1) if (b.get("high_yield") is not None and bp is not None) else None)
    a["z"] = {
        "btc": z(r.get("btc"), [b.get("btc") for b in prior]),
        "indirect": z(a.get("indirect_pct"), [b.get("indirect_pct") for b in prior]),
        "pd": z(a.get("pd_pct"), [b.get("pd_pct") for b in prior]),
        "allocation": z(r.get("allocation_pct"), [b.get("allocation_pct") for b in prior]),
        "tail": z(a["tail_bp"], tails),
        "size": z(r.get("total_accepted"), [b.get("total_accepted") for b in prior]),
    }
    a["trailing12"] = {
        "n": len(prior),
        "btc": round(statistics.fmean([b["btc"] for b in prior if b.get("btc") is not None]), 2) if any(b.get("btc") is not None for b in prior) else None,
        "indirect_pct": round(statistics.fmean([b["indirect_pct"] for b in prior if b.get("indirect_pct") is not None]), 1) if any(b.get("indirect_pct") is not None for b in prior) else None,
        "pd_pct": round(statistics.fmean([b["pd_pct"] for b in prior if b.get("pd_pct") is not None]), 1) if any(b.get("pd_pct") is not None for b in prior) else None,
        "tail_bp": round(statistics.fmean([t for t in tails if t is not None]), 1) if any(t is not None for t in tails) else None,
    }
    # Every required feature uses the same complete cohort population.
    grading = auction_participation.grade(r, prior)
    a['grading_inputs'] = grading
    zz = a['z']
    for key in auction_participation.WEIGHTS:
        zz[key] = grading['features'][key]['z']
    for key, metric in (('btc','btc'),('indirect_pct','indirect'),('pd_pct','pd')):
        a['trailing12'][key] = grading['features'][metric]['mean']
    score = grading['score']
    a['demand_score'], a['grade'] = score, grading['grade']
    a["score_parts"] = [
        {"metric": "Bid-to-cover", "z": zz["btc"], "weight": 1.0, "contribution": round(1.0 * zz["btc"], 2) if zz["btc"] is not None else None,
         "why": "more bids per dollar sold = more demand"},
        {"metric": "Indirect bidders", "z": zz["indirect"], "weight": 0.8, "contribution": round(0.8 * zz["indirect"], 2) if zz["indirect"] is not None else None,
         "why": "participation through an intermediary; bidder geography and ultimate ownership are not identified"},
        {"metric": "Dealers", "z": zz["pd"], "weight": -0.8, "contribution": round(-0.8 * zz["pd"], 2) if zz["pd"] is not None else None,
         "why": "higher dealer participation relative to the comparable cohort; this does not establish forced inventory"},
        {"metric": "Prior-close par gap", "z": zz["tail"], "weight": 0.0, "contribution": None,
         "why": "context only; not a when-issued tail and excluded from the participation score"},
    ]
    a["quality"] = {"status": "valid" if grading["status"] == "complete" else "partial", "grading_contract": grading["contract"], "missing_features": grading["missing_features"],
                    "observation_date": r.get("auction_date"), "scope": "historical_measurement_validity_not_current_freshness",
                    "cohort_size": len(prior), "cohort_basis": "instrument_kind + term bucket (bills: auctioned term; coupons/TIPS/FRN: original term) + reopening",
                    "cohort_term": auction_participation.cohort(r)[1] if auction_participation.cohort(r) else None,
                    "wi_quote_available": False, "call": None, "sizing_eligible": False}
    # Interpretation layer: hit ratios, dispersion, par-curve set-up / reaction (descriptive, outside the grade).
    a["behaviour"] = auction_interpretation.bidder_behaviour(a)
    a["setup"] = auction_interpretation.setup_and_reaction(par_rows, a) if nominal_par_eligible(r) else None
    a["pd_hit_pct"] = a["behaviour"]["hit_ratio_pct"]["pd"]
    a["indirect_hit_pct"] = a["behaviour"]["hit_ratio_pct"]["indirect"]
    a["high_minus_median_bp"] = a["behaviour"]["dispersion"]["high_minus_median_bp"]
    a["concession_5s_bp"] = (a["setup"] or {}).get("concession_bp")
    a["reaction_bp"] = (a["setup"] or {}).get("reaction_bp")
    invalid = {key: value for key, value in a.items() if isinstance(value, float) and not math.isfinite(value)}
    if invalid:
        a["invalid_numeric_inputs"] = auction_reactions.safe(invalid)
        a.update({key: None for key in invalid})
    a["explain"] = explain_auction(a)
    a["verdict"] = auction_verdict(a)
    a["read"] = auction_interpretation.auction_read(a, a["behaviour"], a["setup"])
    return a


def explain_auction(a):
    """Plain-English lines for people who do not read auction tapes. Every number is the auction's own."""
    t = a.get("trailing12") or {}
    is_bill = a["type"] == "Bill"
    unit = "bills" if is_bill else a["type"].lower() + "s"
    lines = []
    if a.get("btc") is not None:
        lines.append({"metric": "Bid-to-cover %.2f" % a["btc"],
                      "text": "Investors asked for $%.2f of %s for every $1 Treasury sold%s. Higher means more demand." % (
                          a["btc"], unit, (" (usual for this tenor lately: %.2f)" % t["btc"]) if t.get("btc") else "")})
    if a.get("indirect_pct") is not None:
        lines.append({"metric": "Indirect bidders %.0f%%" % a["indirect_pct"],
                      "text": "Share awarded to indirect bidders submitting through intermediaries. This category does not identify foreign ownership%s." % (
                          (" (usual: %.0f%%)" % t["indirect_pct"]) if t.get("indirect_pct") else "")})
    if a.get("pd_pct") is not None:
        lines.append({"metric": "Dealers %.0f%%" % a["pd_pct"],
                      "text": "Share awarded to primary dealers%s. Higher participation can indicate more dealer intermediation; it does not prove that these awards were forced." % (
                          (" (usual: %.0f%%)" % t["pd_pct"]) if t.get("pd_pct") else "")})
    if a.get("direct_pct") is not None:
        lines.append({"metric": "Direct bidders %.0f%%" % a["direct_pct"], "text": "Institutions (banks, funds, insurers) bidding for their own account, not via a dealer."})
    if a.get("tail_bp") is not None:
        tb = a["tail_bp"]
        if tb < -0.3:
            txt = "The auction yield was %.1f basis points below the prior-close nominal par curve. Market movement and security differences are included; this is not a when-issued stop-through." % -tb
        elif tb > 0.3:
            txt = "The auction yield was %.1f basis points above the prior-close nominal par curve. Market movement and security differences are included; this is not a when-issued tail." % tb
        else:
            txt = "The auction yield was close to the prior-close nominal par curve. A when-issued quote is unavailable."
        lines.append({"metric": "Prior-close gap %+.1fbp" % tb, "text": txt + (" (recent comparable average: %+.1fbp)" % t["tail_bp"] if t.get("tail_bp") is not None else "")})
    elif a.get("tail_missing_reason"):
        lines.append({"metric": "Yield comparison unavailable", "text": a["tail_missing_reason"]})
    beh = a.get("behaviour") or {}
    hit = (beh.get("hit_ratio_pct") or {}).get("pd")
    if hit is not None:
        lines.append({"metric": "Dealer hit ratio %.0f%%" % hit,
                      "text": "Dealers were awarded %.0f%% of what they bid for (%s bid, %s awarded). A low fill means end investors outbid the dealers; a high fill means the dealers had to absorb the paper." % (
                          hit, fmt_bn(a.get("pd_tendered")), fmt_bn(a.get("pd")))})
    disp = (beh.get("dispersion") or {}).get("high_minus_median_bp")
    if disp is not None:
        lines.append({"metric": "Stop vs median %+.1fbp" % disp,
                      "text": "The stop (high accepted) cleared %.1fbp above the median accepted bid. A wide gap means the last bids Treasury needed were far from the centre of demand; a narrow gap means bids were tightly clustered." % disp})
    setup = a.get("setup") or {}
    if setup.get("concession_bp") is not None:
        lines.append({"metric": "Set-up %+.1fbp over 5 sessions" % setup["concession_bp"], "text": (setup.get("reading") or {}).get("concession") or ""})
    if setup.get("reaction_bp") is not None:
        lines.append({"metric": "Auction-day move %+.1fbp" % setup["reaction_bp"], "text": ((setup.get("reading") or {}).get("reaction") or "") + " Constant-maturity par yield, not the auctioned CUSIP."})
    if a.get("allocation_pct") is not None:
        ap = a["allocation_pct"]
        lines.append({"metric": "Allotted at high %.0f%%" % ap,
                      "text": ("Of the bids placed at the stop yield or rate, %.0f%% were filled. This is marginal-bid proration, not a yield tail, dealer share or standalone auction-failure measure." % ap)})
    if a.get("high_yield") is not None:
        lines.append({"metric": ("High investment rate %.3f%%" % a["high_yield"]) if is_bill else ("High yield %.3f%%" % a["high_yield"]),
                      "text": ("The annualised yield the last accepted bidder got%s." % ((" (discount rate %.3f%%)" % a["high_discount_rate"]) if a.get("high_discount_rate") is not None else "")) if is_bill else
                              "The yield the last accepted bidder got -- everyone is filled at this single yield."})
    if a.get("soma"):
        lines.append({"metric": "SOMA %s" % fmt_bn(a["soma"]), "text": "The Federal Reserve rolled over maturing holdings by this amount -- an add-on outside the competitive bidding, not a sign of demand."})
    z_txt = ", ".join("%s %s" % (p["metric"].lower(), ("%+.1f" % p["z"]) + "σ") for p in a.get("score_parts", []) if p.get("z") is not None)
    if a.get("demand_score") is not None:
        lines.append({"metric": "Grade %s (score %+.2f)" % (a["grade"], a["demand_score"]),
                      "text": "Compare the last 12 auctions of the same verified instrument kind, term bucket (coupons by original term, bills by auctioned term) and reopening status. Every current and historical participation input is required. The three weighted standardized contributions use one fixed denominator of three; a missing input or zero-variance baseline withholds the grade. Prior-close gaps are excluded (%s). A ≥ +1.0, B ≥ +0.4, C ≥ -0.4, D ≥ -1.0, else F. This descriptive grade is not a calibrated forecast." % z_txt})
    return lines


def ttm_label(years):
    """Time to maturity as people say it: '3m', '1y 2m', '8y'."""
    if years is None:
        return None
    months = int(round(years * 12))
    y, m = divmod(months, 12)
    if y == 0:
        return "%dm" % max(m, 1)
    return "%dy" % y if m == 0 else "%dy %dm" % (y, m)


def fmt_bn(x):
    return "$%.1fB" % (x / 1e9) if x is not None else "n/a"


def auction_verdict(a):
    zz = a["z"]
    bits = []
    if a.get("btc") is not None:
        bits.append("bid-to-cover %.2f%s" % (a["btc"], (" (z %+.1f vs trailing 12)" % zz["btc"]) if zz.get("btc") is not None else ""))
    if a.get("indirect_pct") is not None:
        bits.append("indirects %.0f%%%s" % (a["indirect_pct"], (" (z %+.1f)" % zz["indirect"]) if zz.get("indirect") is not None else ""))
    if a.get("pd_pct") is not None:
        bits.append("dealers %.0f%%" % a["pd_pct"])
    if a.get("tail_bp") is not None:
        bits.append("prior-close nominal par gap %+.1fbp (not a WI tail)" % a["tail_bp"])
    label = {"A": "STRONG demand", "B": "solid demand", "C": "average demand", "D": "soft demand", "F": "WEAK demand"}.get(a["grade"], "demand")
    return "%s %s %s -- %s: %s." % (a["term"], a["type"].lower(), fmt_bn(a.get("total_accepted")), label, ", ".join(bits) or "no takedown detail yet")


def implication_for_auction(a):
    g = a["grade"]
    description = "stronger participation" if g in ("A", "B") else "weaker participation" if g in ("D", "F") else "average or insufficient participation evidence"
    return {"rates": description + "; subsequent rates require separate observation",
            "risk": "not inferred from the participation grade", "tone": "neutral",
            "call": None, "sizing_eligible": False}


def analyze_buyback(op, program, as_of=None):
    b = auction_buybacks.analyze(op, program, as_of or _now().date().isoformat())
    complete = auction_buybacks.measurement_complete(b)
    b["verdict"] = (
        "Reported accepted par is %s of a %s maximum (%s%% fill). " % (fmt_bn(b['accepted']), fmt_bn(b['max_par']), b['fill_pct'])
        if complete else "Buyback measurements are unavailable: %s. " % ", ".join(b['measurement_inputs']['problems']))
    b["verdict"] += "Accepted par is not cash settlement. Net reserve, duration and risk-asset effects require prices, settlement timing and offsetting issuance/funding."
    b["implication"] = {"liquidity": "Cash settlement and financing offsets are unmeasured",
                        "rates": "Net duration effect requires security detail and offsetting issuance",
                        "risk": "not inferred from buyback fill", "tone": "neutral"}
    return b


def norm_buyback(r):
    return auction_buybacks.normalize(r)


def day_verdict(date, auctions, buybacks):
    classification = auction_participation.classify(auctions, buybacks)
    classes = classification['cohort_classes']
    known = [(a, auction_participation.cohort(a)) for a in auctions]
    bills = [a for a, identity in known if identity and identity[0] == 'BILL']
    coupons = [a for a, identity in known if identity and identity[0] != 'BILL']
    unknown = len(auctions) - len(bills) - len(coupons)
    def total(rows, key):
        values = [auction_participation.number(row.get(key)) for row in rows]
        if any(value is None or value < 0 for value in values):
            return None
        try:
            value = math.fsum(values)
            return value if math.isfinite(value) else None
        except (ValueError, OverflowError):
            return None
    known_bills, known_coupons = total(bills, 'total_accepted'), total(coupons, 'total_accepted')
    tot_bills, tot_coupons = (None, None) if unknown else (known_bills, known_coupons)
    buy_total = auction_buybacks.accepted_total(buybacks)
    tags, bullets, headline_parts = [], [], []
    if buybacks:
        tags.append('BUYBACK')
        if 'buyback_strong' in classification['classes']:
            tags.append('LARGE HIGH-FILL BUYBACK')
        bullets.append('Buyback: %s accepted par. Cash settlement, financing offsets and net market effects are separate measurements.' % fmt_bn(buy_total))
        headline_parts.append('%s buyback accepted par' % fmt_bn(buy_total))
    participation = ('stronger participation' if 'coupon_strong' in classes else
                     'weaker participation' if 'coupon_weak' in classes else
                     'mixed participation' if 'coupon_mixed' in classes else 'participation unavailable')
    if classification['status'] != 'complete':
        tags.append('PARTICIPATION UNAVAILABLE')
        bullets.append('The operation group has incomplete grades, unverified instruments or missing fill inputs; no complete-day demand classification is available.')
    elif coupons:
        tags.append('DEMAND STRONG' if 'coupon_strong' in classes else 'DEMAND WEAK' if 'coupon_weak' in classes else 'DEMAND MIXED')
    if coupons:
        headline_parts.append('%s non-bills: %s' % (fmt_bn(tot_coupons), participation))
        for a in coupons:
            bullets.append('%s (%s): %s' % (a.get('term') or 'unknown term', a.get('grade') or 'n/a', a.get('verdict') or 'Participation inputs unavailable'))
    if bills:
        incomplete = any((a.get('grading_inputs') or {}).get('status') != 'complete' for a in bills)
        grade_note = 'insufficient complete participation inputs' if incomplete else 'complete descriptive participation grades'
        bullets.append('Bills: %s across %d retained auctions; %s.' % (fmt_bn(tot_bills), len(bills), grade_note))
        headline_parts.append('%s bills' % fmt_bn(tot_bills))
    if unknown:
        headline_parts.append('%d unverified instruments' % unknown)
    headline = ' · '.join(headline_parts) or 'No operations'
    return {'date': date, 'headline': headline, 'tags': tags or ['QUIET'], 'risk_assets': 'neutral',
            'liquidity': 'cash_management_context' if buybacks else 'not_inferred',
            'rates': participation if coupons or unknown else 'dated bill observations' if bills else 'not inferred',
            'call': None, 'sizing_eligible': False, 'risk_inference': 'not_established_by_auction_or_buyback_metrics',
            'bullets': bullets, 'n_auctions': len(auctions), 'n_buybacks': len(buybacks),
            'buyback_accepted': buy_total, 'bills_accepted': tot_bills, 'coupons_accepted': tot_coupons,
            'known_bills_accepted': known_bills, 'known_coupons_accepted': known_coupons,
            'unknown_instrument_count': unknown, 'classification_inputs': classification}


# ─────────────────────────── deterministic note (no paid AI) ────────
def ai_note(facts):
    """Compatibility name; the desk explanation requires no paid model/provider."""
    verdict = facts.get("verdict") or {}
    read = facts.get("read") or {}
    return {
        "headline": str(read.get("headline") or verdict.get("headline") or "No verified operation summary available."),
        "what_happened": str(read.get("what_happened") or verdict.get("headline") or "No verified operation summary available."),
        "what_it_means": str(read.get("what_it_means") or "Participation grades compare matched auction cohorts. Prior-close par gaps are context, not when-issued tails. Buyback accepted par does not establish cash settlement, net duration removal or monetary easing."),
        "watch_next": str(read.get("watch_next") or "Verify subsequent market prices, settlement dates and offsetting issuance. Historical conditional returns do not authorize portfolio sizing."),
        "model": None, "generation_method": "deterministic_treasury_v1",
        "paid_api_calls": 0, "generated_at": _iso(),
        "evidence_date": facts.get("date"), "call": None, "sizing_eligible": False,
    }


# ─────────────────────────── full history (1996->) ───────────────────
def load_full_bank(force=False):
    doc = _s3_json(FULL_KEY) or {}
    rows = doc.get("rows") or {}
    if rows and not force and doc.get("last_capture") and "original_security_term" not in (rows.get(min(rows)) or {}):
        # Legacy slim engine capture (field-restricted). Re-acquire the complete rows once so
        # instrument identity, tendered amounts and median yields exist for every year.
        force = True
    if rows and not force:
        # incremental: everything since the newest banked auction minus 10 days
        start = (datetime.fromisoformat(max(rows)[:10]) - timedelta(days=10)).date().isoformat()
    else:
        rows, start = {}, "1996-01-01"
    try:
        proof = []
        acquired = fetch_fd("auctions_query", {"filter": "auction_date:gte:%s" % start, "sort": "-auction_date"}, max_pages=60, proof_out=proof)
        finish = _now().date().isoformat()
        updates = {}
        skipped_future = 0
        for r in acquired:
            observed = issuance_day(r.get('auction_date')) if isinstance(r, dict) else None
            cusip = r.get('cusip') if isinstance(r, dict) else None
            if observed is not None and observed.isoformat() > finish:
                # FiscalData lists announced auctions before they are held; they
                # carry no results yet and must not fail the whole capture.
                skipped_future += 1
                continue
            if observed is None or observed.isoformat() < start or type(cusip) is not str or not cusip.strip():
                raise ValueError('Full auction capture has invalid identity or date')
            key = '%s|%s' % (observed.isoformat(), cusip)
            if key in updates:
                raise ValueError('Full auction capture has duplicate identity')
            updates[key] = dict(r)  # retain missing BTC/amount and every supplied field
        if len(proof) != 1 or proof[0].get('complete') is not True:
            raise ValueError('Full auction capture completion proof unavailable')
        missing_previous = [key for key, value in rows.items()
                            if start <= str(value.get('auction_date') or '') <= finish and key not in updates]
        if missing_previous:
            raise ValueError('Complete capture omitted previously banked identities; preserve prior bank for review')
        rows = {**rows, **updates}
        coverage = list(doc.get('population_coverage') or []) if not force else []
        coverage.append({'start': start, 'end': finish})
        # Merge adjacent ranges to bound growth without claiming anything about
        # the older, historically BTC-filtered part of the existing bank.
        merged = []
        for span in sorted(coverage, key=lambda value: value['start']):
            if not issuance_day(span.get('start')) or not issuance_day(span.get('end')) or span['start'] > span['end']:
                raise ValueError('Invalid retained population coverage')
            if merged and issuance_day(span['start']) <= issuance_day(merged[-1]['end']) + timedelta(days=1):
                merged[-1]['end'] = max(merged[-1]['end'], span['end'])
            else:
                merged.append(dict(span))
        doc = {**doc, "version": VERSION, "rows": rows, "as_of": _iso(), "n": len(rows),
               "first": min(rows)[:10] if rows else None, "last": max(rows)[:10] if rows else None,
               "population_coverage": merged, "last_capture": dict(proof[0], skipped_announced_future_rows=skipped_future),
               "coverage_note": "Only listed date ranges have complete pagination and no BTC filter. Older bank coverage is unverified; current vintage, not historical point-in-time evidence."}
        doc.pop('error', None)
        _put_json(FULL_KEY, doc, gz=True)
    except Exception as e:
        doc.setdefault("rows", rows)
        doc["error"] = str(e)[:160]
    return doc


def fetch_fred_daily(series, obs=12000):
    try:
        body = _get_json("%s/fred?series=%s&obs=%d" % (PROXY, series, obs), timeout=40)
        out = {}
        for b in body.get("bars") or []:
            d = b.get("date") or (datetime.fromtimestamp(int(b["time"]), tz=timezone.utc).date().isoformat() if b.get("time") else None)
            if d and _f(b.get("value")) is not None:
                out[d[:10]] = _f(b.get("value"))
        return out
    except Exception:
        return {}


SMALL_SALE = 1e9   # contingency-test reopenings sell about $25 million to dealers alone; an ordinary note or bond sale is in the billions


def comparison_rows(full_norm, records, today):
    """Rows for the since-1996 comparisons: the FiscalData bank, completed by the desk's own bank where FiscalData has
    not published yet (it stood at 22 October while sales ran to 22 December), without test-size coupon sales."""
    merged = {rec_key(r): r for r in full_norm}
    for r in records:
        if not r.get("auction_date") or r["auction_date"] > today or r.get("btc") is None:
            continue
        old = merged.get(rec_key(r))
        if old is None or old.get("btc") is None:
            merged[rec_key(r)] = r
    return [r for r in merged.values()
            if r.get("instrument_kind") != "NOMINAL_COUPON" or r.get("total_accepted") is None or r["total_accepted"] >= SMALL_SALE]


def term_key(a):
    """A term's own list: inflation-linked and floating-rate sales are quoted on another basis and stand apart."""
    kind = {"TIPS": " (inflation-linked)", "FRN": " (floating rate)"}.get(a.get("instrument_kind"), "")
    return "%s %s%s" % (a["type"], a["term"], kind)


def build_composite_history(full_rows, ff_by_date, live_point=None, population_coverage=()):
    """Detector-faithful composite (0.7*max + 0.3*avg per auction, size-weighted over a 14-day window,
    + up to 13.5 points of complete dated bill-issuance overlay), sampled weekly from 1996 and daily for the last 60 days."""
    if not crisis_scoring or not full_rows:
        return {"series": [], "note": "scoring module unavailable"}
    ledger = IssuanceLedger([full_rows[key] for key in sorted(full_rows)], _now().date().isoformat(), population_coverage)
    scored = []
    ff_dates = sorted(ff_by_date)
    for key in sorted(full_rows):
        r = full_rows[key]
        d = r.get("auction_date", "")[:10]
        # A malformed original may not silently shrink the historical population.
        m = crisis_scoring.compute_record_metrics(r)
        i = bisect.bisect_right(ff_dates, d) - 1
        ff_date = ff_dates[i] if i >= 0 else None
        ff = ff_by_date[ff_date] if ff_date and 0 <= (datetime.fromisoformat(d).date() - datetime.fromisoformat(ff_date).date()).days <= 5 else None
        scored_row = score_auction(m, crisis_scoring.score_indicators(m, ff), ff)
        scored.append((d, scored_row['composite_score'], m.get("accepted_billions")))
    scored.sort(key=lambda row: row[0])
    dates = [x[0] for x in scored]
    today = _now().date()
    first = datetime.fromisoformat(min(dates)).date() if dates else today
    samples = []
    d = first
    while d <= today - timedelta(days=60):
        samples.append(d)
        d += timedelta(days=7)
    d = max(d, today - timedelta(days=60))
    while d <= today:
        samples.append(d)
        d += timedelta(days=1)
    series = []
    for D in samples:
        lo, hi = (D - timedelta(days=14)).isoformat(), D.isoformat()
        a, b = bisect.bisect_left(dates, lo), bisect.bisect_right(dates, hi)
        win = scored[a:b]
        if not win:
            continue
        weighting = weighted_summary([{'composite_score':w[1],'accepted_billions':w[2]} for w in win])
        comparison = ledger.calculate(hi)
        calculation = apply_overlay(weighting['composite'], comparison)
        series.append({"date": hi, "composite": calculation['composite'], "n": len(win), "weighting_quality": weighting,
                       "base_composite": weighting['composite'], "issuance": comparison, "composite_calculation": calculation})
    return {"series": series, "sampled": "weekly to T-60d, daily after", "first": series[0]["date"] if series else None,
            "last": series[-1]["date"] if series else None, "n_auctions_scored": sum(row[1] is not None for row in scored),
            "n_auctions_retained": len(scored), "score_contract": "auction-score-inputs.v1",
            "issuance_ledger": ledger.document, "issuance_contract": "auction-issuance-inputs.v1",
            "detector_context": live_point, "detector_context_used_in_history": False,
            "method": "complete applicable features per auction; rounded detector score, all retained accepted-size weights over 14d, +0-13.5 complete dated legacy issuance overlay",
            "history_basis": "current source vintage; not a point-in-time backtest; missing or unsupported positive-weight observations withhold a window",
            "calls_eligible": False, "sizing_eligible": False}



# ─────────────────────────── cross-asset reactions ───────────────────
def load_assets(force=False):
    doc = _s3_json(ASSETS_KEY) or {}
    fresh = doc.get("as_of") and (_now() - timedelta(hours=3) < Date_parse(doc["as_of"]) <= _now())   # the 16:35 ET run must see the day's closes
    if fresh and not force and doc.get("series"):
        return doc
    series = dict(doc.get("series") or {})
    attempts = {}
    for sym, name, cls in ASSETS:
        try:
            body = _get_json("%s/yf-ohlc?symbol=%s&range=max&interval=1d" % (PROXY, urllib.parse.quote(sym)), timeout=40)
            bars = body.get("bars")
            retained = auction_reactions.retain_bars(bars)
            attempts[sym] = {"attempted_at": _iso(), "status": "received" if isinstance(bars,list) and bars else "empty_or_invalid_response",
                             "received_rows": len(bars) if isinstance(bars,list) else None,
                             "retained_previous_frame": not (isinstance(bars,list) and bars)}
            if isinstance(bars, list) and bars:
                series[sym] = {"name": name, "class": cls, **retained,
                               "reaction_input_contract": auction_reactions.CONTRACT,
                               "acquired_at": _iso(), "requested_symbol": sym,
                               "response_symbol": body.get("symbol"), "response_count": body.get("count"),
                               "response_source": body.get("source"),
                               "requested_range": "max", "requested_interval": "1d",
                               "date_basis": "UTC date of observed epoch seconds or timezone-aware timestamp; literal dates preserved",
                               "original_source_verified": False, "price_definition_verified": False,
                               "source": "existing fleet proxy response; upstream original and adjustments unverified"}
        except Exception as e:
            attempts[sym] = {"attempted_at": _iso(), "status": "request_failed", "retained_previous_frame": sym in series}
            print("[auction-desk] asset %s failed: %s" % (sym, str(e)[:80]))
        if sym in series:
            series[sym] = {**series[sym], "latest_acquisition_attempt": attempts[sym]}
    doc = {"version": VERSION, "as_of": _iso(), "series": series, "acquisition_attempts": attempts}
    _put_json(ASSETS_KEY, doc, gz=True)
    return doc


def Date_parse(iso):
    try:
        parsed = datetime.fromisoformat(iso.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo is not None else _now() - timedelta(days=9)
    except Exception:
        return _now() - timedelta(days=9)


def fwd_returns(ser, day, as_of=None):
    """Strict supplied-frame arithmetic; same-day and observed-bar endpoints retained."""
    frame = ser if isinstance(ser, auction_reactions.PriceFrame) else auction_reactions.PriceFrame(ser, as_of or _now().date().isoformat())
    return frame.returns(day)


def day_class(auctions, buybacks):
    return auction_participation.classify(auctions, buybacks)['cohort_classes']


CLASS_LABEL = {"buyback_strong": "large high-fill buyback day", "coupon_strong": "non-bill participation grade A/B",
               "coupon_weak": "non-bill participation grade D/F", "coupon_mixed": "mixed non-bill participation grades", "bills_only": "bills only", "none": "no operations", "unclassified": "incomplete or unverified operation group", "buyback_other": "other measured buyback day"}


def build_reactions(day_ops, assets, today_key, as_of=None):
    """Every supplied event group and complete price frame is retained for replay."""
    events = []
    for d, ops in sorted(day_ops.items()):
        classification = auction_participation.classify(ops["auctions"], ops["buybacks"])
        events.append({"date": d, "classes": classification["cohort_classes"], "classification_inputs": classification})
    return auction_reactions.compile_reactions(events, assets, today_key, as_of or _now().date().isoformat(), CLASS_LABEL)


def _dist(xs):
    return auction_reactions.distribution(xs)


def predict_today(classes, reactions, assets):
    """Per asset: the conditional distribution for today's class (prefer the rarest informative class), the call, and the edge vs baseline."""
    order = ["buyback_strong", "coupon_weak", "coupon_strong", "coupon_mixed", "bills_only"]
    use = [c for c in order if c in classes and c in reactions["stats"]]
    rows = []
    for sym, name, cls_name in ASSETS:
        if sym not in assets:
            continue
        chosen, st = None, None
        for c in use:
            cand = reactions["stats"].get(c, {}).get(sym)
            if cand and (cand.get("d1", {}).get("n") or 0) >= 8:
                chosen, st = c, cand
                break
        if not st:
            continue
        b = reactions["baseline"].get(sym, {})
        h1, h5, h20 = st.get("d1", {}), st.get("d5", {}), st.get("d20", {})
        med1, hit1 = h1.get("median"), h1.get("hit")
        call = "→"
        if med1 is not None and hit1 is not None:
            if med1 >= 0.15 and hit1 >= 58:
                call = "↑"
            elif med1 <= -0.15 and hit1 <= 42:
                call = "↓"
        conf = "high" if (hit1 is not None and abs(hit1 - 50) >= 15 and h1.get("n", 0) >= 30) else "medium" if (hit1 is not None and abs(hit1 - 50) >= 10 and h1.get("n", 0) >= 15) else "low"
        rows.append({"symbol": sym, "name": name, "asset_class": cls_name, "basis": chosen, "basis_label": CLASS_LABEL.get(chosen, chosen), "n": h1.get("n"),
                     "same_day": st.get("same_day"), "d1": h1, "d5": h5, "d20": h20, "baseline_d1": b.get("d1"),
                     "call": None, "confidence": "unvalidated", "legacy_direction_hint":call, "legacy_confidence_hint":conf,
                     "decision_eligible":False,"sizing_eligible":False,"validation_scope":"DESCRIPTIVE_HISTORY_UNVERIFIED_PRICE_LINEAGE",
                     "edge_d1": round(med1-b['d1']['median'],2) if med1 is not None and (b.get('d1') or {}).get('median') is not None else None})
    return rows


def chart_cohorts(auctions):
    """Chart only the same declared security kind, term bucket and reopening."""
    groups={}
    for a in auctions:
        cohort=auction_participation.cohort(a)
        if cohort is None:continue
        kind,term,reopening=cohort
        label='%s · %s · %s'%(kind,term,'reopening' if reopening else 'new issue')
        groups.setdefault(label,[]).append({'d':a['auction_date'],'btc':a.get('btc'),'grade':a.get('grade'),
                                           'instrument_kind':kind,'quote_basis':a.get('quote_basis'),
                                           'reopening':reopening,'prior_close_concession_bp':a.get('tail_bp'),
                                           'grading_contract':(a.get('grading_inputs') or {}).get('contract'),
                                           'grading_status':(a.get('grading_inputs') or {}).get('status')})
    return groups


def realised_scoreboard(day_ops, assets, day_list, verdicts, n=6, as_of=None):
    board = []
    frames = {sym: auction_reactions.PriceFrame(ser, as_of or _now().date().isoformat(), sym) for sym, ser in assets.items()}
    for d in day_list[:n + 1]:
        ops = day_ops.get(d) or {"auctions": [], "buybacks": []}
        cls = day_class(ops["auctions"], ops["buybacks"])
        moves = {}
        for sym in ("SPY", "QQQ", "TLT", "HYG", "BTC-USD", "GLD", "SLV", "VNQ"):
            ser = frames.get(sym)
            if not ser:
                continue
            r = fwd_returns(ser, d)
            if r:
                moves[sym] = {"same_day": round(r["same_day"] * 100, 2) if r.get("same_day") is not None else None, "d1": round(r["d1"] * 100, 2) if r.get("d1") is not None else None,
                              "partial": r.get("partial") or [], "calculation_inputs": r["calculation_inputs"]}
            else:
                moves[sym] = {"same_day": None, "d1": None, "partial": [], "pending": True}
        v = verdicts.get(d) or {}
        board.append({"date": d, "classes": cls, "labels": [CLASS_LABEL.get(c, c) for c in cls], "headline": v.get("headline"), "risk_assets": v.get("risk_assets"),
                      "grades": [a["grade"] for a in ops["auctions"]], "buyback_accepted": auction_buybacks.accepted_total(ops["buybacks"]), "moves": moves})
    return board


# ─────────────────────────── main ────────────────────────────────────
def lambda_handler(event, ctx):
    _BANK_CONDITIONS.clear()
    t0 = time.time()
    event = event or {}
    _PAR_DATES.clear()
    notes = []
    today = _now().date().isoformat()

    # 1) history bank (backfill 3y from FiscalData once; TD refreshes the tail)
    hist = _s3_json(HIST_KEY) or {"version": VERSION, "records": {}}
    records = hist.get("records") or {}
    if not records or event.get("backfill"):
        start = (_now() - timedelta(days=int(event.get("backfill_days") or 1100))).date().isoformat()
        try:
            for r in fetch_fd("auctions_query", {"filter": "auction_date:gte:%s" % start, "sort": "-auction_date"}):
                rec = norm_fd(r)
                # Retain incomplete source rows; future-dated rows do not enter grading.
                if rec["cusip"] and rec["auction_date"]:
                    old = records.get(rec_key(rec))
                    if not old:
                        records[rec_key(rec)] = rec
                    else:
                        if comparable_cohort(old) is None or old.get("original_term") is None:
                            # Repair identity only; retain the bank's original measurements.
                            old.update(instrument_fields(r, "fiscaldata"))
                        for key in SUPPLEMENT_FIELDS:
                            # Fields first captured in 1.6.0 (tendered amounts, median/low, results PDF):
                            # fill only where the bank has nothing; never overwrite a retained value.
                            if old.get(key) is None and rec.get(key) is not None:
                                old[key] = rec[key]
            notes.append("backfill %d records since %s" % (len(records), start))
        except Exception as e:
            notes.append("backfill failed: %s" % str(e)[:120])
    td_rows = []
    try:
        td_rows = fetch_td("auctioned", days=int(event.get("days") or 120))
        for r in td_rows:
            rec = norm_td(r)
            if rec["cusip"] and rec["auction_date"]:
                records[rec_key(rec)] = rec           # same-day TD row wins over the FiscalData copy
    except Exception as e:
        notes.append("treasurydirect auctioned failed: %s" % str(e)[:120])
    try:
        found = 0
        for r in fetch_td_span(75):
            rec = norm_td(r)
            if rec["cusip"] and rec["auction_date"] and rec["auction_date"] <= today and rec.get("btc") is not None and (records.get(rec_key(rec)) or {}).get("btc") is None:
                records[rec_key(rec)], found = rec, found + 1   # a sale the list above hides or no earlier run caught
                td_rows = td_rows + [r]
        if found:
            notes.append("%d earlier sales added that the plain list hides" % found)
    except Exception as e:
        notes.append("treasurydirect span failed: %s" % str(e)[:120])
    hist.update({"version": VERSION, "records": records, "as_of": _iso(), "n": len(records)})
    _put_json(HIST_KEY, hist, gz=True)

    # 2) buybacks
    buy = _s3_json(BUY_KEY) or {"operations": {}}
    ops = buy.get("operations") or {}
    retired = buy.get("superseded_operations") or {}
    try:
        acquired = fetch_fd("buybacks_operations", {"sort": "-operation_date"})
        ops, retired = auction_buybacks.merge_operations(ops, acquired, retired)
        notes.append("buybacks %d retained operations; source population coverage unverified" % len(ops))
    except Exception as e:
        notes.append("buybacks failed: %s" % str(e)[:120])
    details = []
    try:
        since = (_now() - timedelta(days=45)).date().isoformat()
        details = fetch_fd("buybacks_security_details", {"filter": "operation_date:gte:%s" % since, "sort": "-operation_date", "page[size]": 500}, max_pages=3)
    except Exception as e:
        notes.append("buyback details failed: %s" % str(e)[:120])
    buy.update({"version": VERSION, "operations": ops, "superseded_operations": retired, "as_of": _iso(), "n": len(ops),
                "normalization_contract": auction_buybacks.CONTRACT, "population_coverage_verified": False})
    _put_json(BUY_KEY, buy)

    # 3) calendar
    calendar_auctions, calendar_note = [], ""
    try:
        seen = set()
        for path, days in (("upcoming", None), ("announced", 21)):
            for r in fetch_td(path, days=days):
                rec = norm_td(r)
                if rec["cusip"] and rec["auction_date"] and rec["auction_date"] >= today and rec_key(rec) not in seen:
                    seen.add(rec_key(rec))
                    calendar_auctions.append({k: rec[k] for k in ("cusip", "type", "term", "tenor", "auction_date", "issue_date", "maturity_date", "offering", "reopening", "announcement_date", "instrument_kind", "instrument_contract", "quote_basis", "tips", "floating_rate")})
        calendar_auctions.sort(key=lambda x: (x["auction_date"], x["term"]))
    except Exception as e:
        calendar_note = "calendar failed: %s" % str(e)[:120]

    # 4) analysis
    par_rows = (_s3_json(PAR_KEY) or {}).get("rows") or {}
    bank_sorted = sorted(records.values(), key=lambda r: r["auction_date"])
    analyzed_all = analyze_bank(bank_sorted, par_rows, today)
    cutoff = (_now() - timedelta(days=400)).date().isoformat()
    analyzed = [a for a in analyzed_all if a["auction_date"] >= cutoff]
    analyzed.sort(key=lambda a: (a["auction_date"], a["term"]), reverse=True)
    program = list(ops.values())
    program.sort(key=lambda o: o.get("operation_date") or "")
    bb_analyzed = [analyze_buyback(op, program, today) for op in program]
    bb_analyzed.sort(key=lambda b: b.get("operation_date") or "", reverse=True)
    term_by_cusip = {}
    for r in records.values():
        if r.get("cusip") and r.get("term"):
            term_by_cusip.setdefault(r["cusip"], "%s %s" % (r["term"], r["type"]))
    detail_candidates = [b for b in bb_analyzed if auction_reactions.day(b.get("operation_date")) and b["operation_date"] <= today]
    for b in detail_candidates[:12]:
        secs = []
        for d in details:
            if _d(d.get("operation_date")) != b["operation_date"]:
                continue
            mat = _d(d.get("maturity_date"))
            ttm = None
            try:
                ttm = (datetime.fromisoformat(mat) - datetime.fromisoformat(b["operation_date"])).days / 365.25
            except Exception:
                pass
            secs.append({"cusip": d.get("cusip_nbr"), "coupon": _f(d.get("coupon_rate_pct")), "maturity": mat,
                         "par_accepted": _f(d.get("par_amt_accepted")), "price": _f(d.get("weighted_avg_accepted_price")),
                         "ttm_years": round(ttm, 2) if ttm is not None else None, "ttm_label": ttm_label(ttm),
                         "orig_term": term_by_cusip.get(d.get("cusip_nbr"))})
        secs.sort(key=lambda x: x.get("ttm_years") or 0)
        b["securities"] = secs[:80]
        b["securities_sample"] = {"matched_date_rows": len(secs), "published_rows": len(secs[:80]), "operation_limit": 12, "row_limit": 80,
                                  "join_basis": "operation date only; same-day operation identity not verified", "operation_join_verified": False,
                                  "acquisition_window_days": 45, "max_pages": 3, "page_size": 500, "source_population_complete": False}

    # day buckets: the full analysed history feeds the reaction model; the desk shows the last 30 operation days
    days_all = {}
    for a in analyzed_all:
        days_all.setdefault(a["auction_date"], {"auctions": [], "buybacks": []})["auctions"].append(a)
    for b in bb_analyzed:
        if auction_reactions.day(b.get("operation_date")) and b["operation_date"] <= today:
            days_all.setdefault(b["operation_date"], {"auctions": [], "buybacks": []})["buybacks"].append(b)
    days = {d: v for d, v in days_all.items() if d >= cutoff}
    day_list = sorted(days, reverse=True)[:30]
    verdicts = {d: day_verdict(d, days[d]["auctions"], days[d]["buybacks"]) for d in day_list}
    latest_day = day_list[0] if day_list else None

    # interpretation layer: curve demand map, alert flags, percentile context (descriptive; outside the grade)
    demand_map, alert_flags, population, interpretation_note = {"rows": []}, {"items": []}, None, ""
    try:
        population = auction_interpretation.build_population(bank_sorted)
        demand_map = auction_interpretation.curve_map(analyzed_all, today, population=population, par_rows=par_rows)
        alert_flags = auction_interpretation.alerts(analyzed_all, today, demand_map=demand_map)
        for a in analyzed:
            a["percentiles"] = auction_interpretation.percentile_context(a, population)
            a["read"] = auction_interpretation.auction_read(a, a.get("behaviour"), a.get("setup"), a["percentiles"])
        for d in day_list:
            verdicts[d]["read"] = auction_interpretation.day_read(verdicts[d], days[d]["auctions"], days[d]["buybacks"], demand_map if d == latest_day else None,
                                                                  alert_flags["items"] if d == latest_day else None)
            verdicts[d]["headline_short"] = verdicts[d]["read"]["headline"]
    except Exception as e:
        interpretation_note = "interpretation failed: %s" % str(e)[:140]
        notes.append(interpretation_note)

    # cross-asset reactions (history from the same graded bank; prices via the fleet proxy, cached ~daily)
    reactions, prediction, scoreboard, assets_note = None, [], [], ""
    try:
        assets = (load_assets(force=bool(event.get("assets"))) or {}).get("series") or {}
        reactions = build_reactions(days_all, assets, latest_day or today, as_of=today)
        today_classes = day_class(days[latest_day]["auctions"], days[latest_day]["buybacks"]) if latest_day else ["none"]
        prediction = predict_today(today_classes, reactions, assets)
        scoreboard = realised_scoreboard(days_all, assets, day_list, verdicts, as_of=today)
        assets_note = "%d assets, %d graded auction days" % (len(assets), len([d for d in days_all if d < (latest_day or today)]))
    except Exception as e:
        assets_note = "reactions failed: %s" % str(e)[:140]
        today_classes = ["none"]

    # composite history 1996-> (weekly; daily last 60d) with the detector's own live point appended
    every_sale = {}                                             # all sales since 1996, whole: the auctions page's own documents need them
    composite, fingerprints = None, {"status": "unavailable", "episodes": [], "timeline": []}
    try:
        full = load_full_bank(force=bool(event.get("history")))
        live = None
        try:
            ac = _s3_json("data/auction-crisis.json") or {}
            live = {"date": today, "composite": ac.get("composite_score"), "n": ac.get("n_recent_auctions_14d")}
        except Exception:
            pass
        composite = build_composite_history(full.get("rows") or {}, fetch_fred_daily("DFF"), live, population_coverage=full.get("population_coverage") or [])
        try:
            full_norm = [norm_fd(r) for r in (full.get("rows") or {}).values() if isinstance(r, dict)]
            every_sale = {rec_key(r): r for r in full_norm}
            full_norm = comparison_rows(full_norm, records.values(), today)
            fingerprints = auction_interpretation.crisis_fingerprints(full_norm, today)
            # percentile context from the complete 1996-> bank beats the 3-year desk bank
            population = auction_interpretation.build_population(full_norm)
            demand_map = auction_interpretation.curve_map(analyzed_all, today, population=population, par_rows=par_rows)
            for a in analyzed:
                a["percentiles"] = auction_interpretation.percentile_context(a, population)
                a["read"] = auction_interpretation.auction_read(a, a.get("behaviour"), a.get("setup"), a["percentiles"])
        except Exception as e:
            fingerprints = {"status": "unavailable", "error": str(e)[:160], "episodes": [], "timeline": []}
        composite["bank"] = {"as_of": full.get("as_of"), "population_coverage": full.get("population_coverage") or [], "coverage_note": full.get("coverage_note"), "first": full.get("first"), "last": full.get("last"), "n": full.get("n"), "error": full.get("error")}
        _put_json(COMPOSITE_KEY, composite)
    except Exception as e:
        composite = {"series": [], "error": str(e)[:160]}

    # program stats
    fy_start = ("%d-10-01" % (_now().year - 1)) if _now().month < 10 else ("%d-10-01" % _now().year)
    last4w = (_now() - timedelta(days=28)).date().isoformat()
    program_stats = auction_buybacks.program_summary(bb_analyzed, today, fy_start, last4w)

    # per-term trailing stats (for charts)
    by_term = {}
    for a in analyzed:
        k = term_key(a)
        by_term.setdefault(k, []).append({"d": a["auction_date"], "btc": a.get("btc"), "indirect": a.get("indirect_pct"), "pd": a.get("pd_pct"),
                                          "tail": a.get("tail_bp"), "hy": a.get("high_yield"), "size": a.get("total_accepted"), "grade": a["grade"]})

    # 5) AI note for the latest day (cached in the archive)
    ai = None
    if latest_day:
        arch_key = DAILY_PREFIX + latest_day + ".json"
        prev = _s3_json(arch_key) or {}
        fingerprint = json.dumps([(a["cusip"], a.get("btc"), a["grade"]) for a in days[latest_day]["auctions"]] +
                                 [(b["operation_date"], b.get("accepted")) for b in days[latest_day]["buybacks"]], sort_keys=True)
        if prev.get("version") == VERSION and prev.get("fingerprint") == fingerprint and (prev.get("ai_note") or {}).get("generation_method") == "deterministic_treasury_v1" and (prev.get("ai_note") or {}).get("headline"):
            ai = prev["ai_note"]
        elif not event.get("no_ai"):
            ai = ai_note({"date": latest_day, "verdict": verdicts[latest_day], "read": verdicts[latest_day].get("read"),
                          "auctions": [{k: a.get(k) for k in ("term", "type", "total_accepted", "btc", "indirect_pct", "pd_pct", "tail_bp", "grade", "z", "trailing12")} for a in days[latest_day]["auctions"]],
                          "buybacks": [{k: b.get(k) for k in ("operation_date", "maturity_bucket", "operation_type", "max_par", "offered", "accepted", "fill_pct", "coverage", "tags")} for b in days[latest_day]["buybacks"]],
                          "program": program_stats})
        if ai and ai.get("error"):
            notes.append("ai note: " + ai["error"])
            ai = None
        _put_json(arch_key, {"version": VERSION, "date": latest_day, "fingerprint": fingerprint, "verdict": verdicts[latest_day],
                             "auctions": days[latest_day]["auctions"], "buybacks": days[latest_day]["buybacks"], "ai_note": ai, "written_at": _iso()})

    out = {
        "engine": "justhodl-auction-desk", "version": VERSION, "participation_contract": auction_participation.CONTRACT, "generated_at": _iso(), "elapsed_s": round(time.time() - t0, 1), "notes": notes + ([calendar_note] if calendar_note else []),
        "sources": {"same_day": "treasurydirect.gov TA_WS securities/auctioned", "history": "api.fiscaldata.treasury.gov auctions_query",
                    "buybacks": "api.fiscaldata.treasury.gov buybacks_operations + buybacks_security_details",
                    "calendar": "treasurydirect.gov TA_WS securities/upcoming + announced", "par_curve": "home.treasury.gov daily par yield curve (fleet bank)"},
        "freshness": {"newest_auction": analyzed[0]["auction_date"] if analyzed else None, "newest_buyback": max((b["operation_date"] for b in bb_analyzed if auction_reactions.day(b.get("operation_date")) and b["operation_date"] <= today), default=None),
                      "par_curve_last": max(par_rows) if par_rows else None, "td_rows": len(td_rows), "bank_records": len(records)},
        "today": {"date": latest_day, "verdict": verdicts.get(latest_day), "auctions": days[latest_day]["auctions"] if latest_day else [],
                  "buybacks": days[latest_day]["buybacks"] if latest_day else [], "ai_note": ai,
                  "implications": {a["cusip"]: implication_for_auction(a) for a in (days[latest_day]["auctions"] if latest_day else [])}},
        "recent_days": [verdicts[d] for d in day_list],
        "auctions": analyzed[:200],
        "auction_population": {"bank_rows": len(records), "analyzed_settled_rows": len(analyzed_all),
                               "recent_400d_rows": len(analyzed), "page_sample_rows": len(analyzed[:200]),
                               "page_sample_rule": "latest 200 rows of the last 400 days; full historical inputs remain in the source bank",
                               "btc_filter_applied": False, "historical_population_coverage_verified": False},
        "buybacks": {"operations": bb_analyzed, "program": program_stats, "contract": auction_buybacks.CONTRACT,
                     "population_coverage_verified": False, "superseded_rows_retained_in_bank": len(retired),
                     "securities_sample": {"operation_limit": 12, "row_limit_per_operation": 80, "source_population_complete": False}},
        "calendar": {"auctions": calendar_auctions[:40], "buybacks": [dict(b, securities=None) for b in bb_analyzed if auction_reactions.day(b.get("operation_date")) and b["operation_date"] > today][:10]},
        "by_term": by_term,
        "chart_cohort_contract":"treasury-comparable-chart.v1","chart_cohorts":chart_cohorts(analyzed),
        "interpretation_contract": auction_interpretation.CONTRACT,
        "curve_map": demand_map, "alerts": alert_flags, "crisis_fingerprints": fingerprints,
        "wi_tail": {"status": "feed_unavailable", "reason": "No when-issued quote feed is retained. Prior-close par gaps and auction-day par moves are shown instead and are labelled as such."},
        "composite_history": composite,
        "reactions": {"prediction": prediction, "today_classes": today_classes, "class_labels": CLASS_LABEL, "scoreboard": scoreboard,
                      "stats": (reactions or {}).get("stats"), "baseline": (reactions or {}).get("baseline"), "n_events": (reactions or {}).get("n_events"),
                      "classification_contract": auction_participation.CONTRACT,
                      "comparison_inputs": (reactions or {}).get("comparison_inputs"),
                      "return_input_contract": auction_reactions.CONTRACT,
                      "classification_inputs": {d: auction_participation.classify(v["auctions"],v["buybacks"]) for d,v in days_all.items()},
                      "note": assets_note, "horizons": "same_day = prior close to auction-day close, not an auction-release response; d1/d5/d20 = observed bars after the auction day in each asset series; crypto trades 7 days",
                      "contract":"treasury-reaction-research.v1","partial_windows_excluded_from_distributions":True,
                      "price_lineage_verified":False,"original_response_replay_available":False,
                      "supplied_input_replay_available": reactions is not None,
                      "same_day_clock":"PRIOR_CLOSE_TO_AUCTION_DAY_CLOSE",
                      "validation_scope":"DESCRIPTIVE_HISTORY_UNVERIFIED_PRICE_LINEAGE","decision_eligible":False,"sizing_eligible":False},
        "decision": {"role": "measurement", "call": None, "sizing_eligible": False,
                     "reason": "Participation grades and historical conditional returns are descriptive, not a validated action model"},
        "methodology": {
            "tail_proxy": "legacy tail_bp aliases prior_close_concession_bp for verified nominal coupons/bills only. TIPS/FRN/unknown comparisons are null. This context is excluded from demand scoring; wi_tail_bp is unavailable",
            "z_scores": "vs the trailing 4-12 auctions of the same verified instrument kind, term bucket (coupons, TIPS and FRNs by original term; bills by auctioned term) and reopening status",
            "interpretation": "hit ratio = accepted / tendered per bidder class; stop vs median = high accepted yield minus median accepted yield; set-up = par-curve change over the five sessions before the auction; auction-day move = par-curve change from the prior close to the auction-day close (constant-maturity tenor, not the CUSIP, not a when-issued tail); percentiles rank the auction among retained same-bucket auctions since 2010; crisis fingerprints compare mean cohort z-scores, dealer fills and dispersion in documented episode windows with the last 90 days -- descriptive similarity only", "grade": "complete three-feature mean: z(bid-to-cover), 0.8 z(indirect), -0.8 z(dealer); same full supplied 4-to-12-row comparable cohort, positive variance required, no partial-feature renormalization. Prior-close gaps excluded; A >= 1.0, B >= 0.4, C >= -0.4, D >= -1.0, else F; descriptive only",
            "buyback_signal": "Par-dollar fields are separate from issue counts; missing or conflicting fields remain unavailable. Strong requires complete supplied mapping, accepted >= 90% of maximum and maximum >= $5B. Size percentile is a descriptive midrank against strictly earlier operations of the same type, security and bucket; whole program coverage is unverified. This is not monetary easing. Accepted par differs from cash settlement; financing offsets and net effects are unmeasured",
            "reactions": "for every graded auction day since the bank starts, forward returns of each asset are bucketed by the day's class (buyback_strong, coupon_weak, coupon_strong, coupon_mixed, bills_only); today's prediction shows the median and hit-rate of those buckets -- conditional history, not a forecast model"},
    }
    _put_json(OUT_KEY, out)
    # Keep the complete existing packet. Retain and read back all immutable
    # delivery evidence before conditionally replacing the smaller page pointer.
    # Failure leaves its previous dated view intact and fails this publication.
    delivery = auction_delivery_store.publish(s3, BUCKET, out)
    # The Treasury auctions page's own documents (tops, crashes, every maturity). They come after the desk is out and can't fail it.
    try:
        every_sale.update({k: r for k, r in records.items() if (every_sale.get(k) or {}).get("btc") is None})   # the desk's own bank only fills gaps: its older rows lack some fields
        lab = al_run.run(s3, BUCKET, today, every_sale.values(), td_rows, calendar_auctions, analyzed_all, bb_analyzed, par_rows, lambda sid: fetch_fred_daily(sid, 5000), td_legacy)
    except Exception as e:
        lab = {"error": "%s: %s" % (type(e).__name__, str(e)[:200])}
    print("[auction-lab] %s" % json.dumps(lab, default=str)[:1500])
    return {"ok": True, "elapsed_s": out["elapsed_s"], "newest_auction": out["freshness"]["newest_auction"], "newest_buyback": out["freshness"]["newest_buyback"],
            "today": latest_day, "headline": (verdicts.get(latest_day) or {}).get("headline"), "notes": out["notes"], "ai": bool(ai), "delivery": delivery, "lab": lab}
