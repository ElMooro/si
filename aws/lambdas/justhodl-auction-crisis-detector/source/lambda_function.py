"""
justhodl-auction-crisis-detector — phase 10.

Treasury Auction Crisis Detection. Reads every settled US Treasury auction from
the fiscaldata.treasury.gov API and scores it against the historical-crisis
signature patterns extracted from 9 PDFs covering:

  - GFC peak (Sep 17, 18, 23 + Oct 8, 2008)
  - COVID crash (Mar 11, 19, 26 — pre/during/post Fed bazooka, 2020)
  - 2021 crypto-top bill auction (calm complacency benchmark)
  - 2024 normal-market notes (healthy benchmark)

The 6 quantified crisis patterns:

  1. ZERO-RATE BILL FLOOR
       low_rate <= 0.001% on tenor < 90d AND policy rate > 0%
       (money parking at any cost while Fed has room — only happens in crisis)

  2. BID-TO-COVER EXTREMES
       BTC > 3.5 on bills = stampede flight to safety
       BTC < 2.0 on coupons = weak bid-to-cover observation

  3. ALLOTTED-AT-HIGH (TAIL) STRESS
       AAH = proration percentage for competitive bids at the high rate/yield
       AAH < 20% on bills during otherwise-stressed period =
         panic clustering at the low end

  4. PRIMARY DEALER SHARE
       PD share > 35% of accepted competitive = dealers stuck with paper
       PD share < 15% = strong indirect bid (healthy)

  5. INDIRECT BIDDER PARTICIPATION
       Indirect share < 50% on coupons = reduced indirect participation
       Especially diagnostic during USD-stress events

  6. BILL ISSUANCE SIZE EXPLOSION
       Trailing 4-week issuance > +30% above 1Y average
       = Treasury liquidity injection, fiscal panic, or both

Composite crisis score 0-100. Aggregates each indicator's signal:
  0-25     CALM          (2024-style normal)
  25-50    WATCH         (one indicator stressed)
  50-75    ELEVATED      (multiple indicators stressed, COVID-Q1-style early)
  75-100   ACUTE_STRESS  (GFC Lehman-week / COVID-Mar-19 pattern)

Output: s3://justhodl-dashboard-live/data/auction-crisis.json
Schedule: hourly (auctions settle daily but ratings can update intraday)

Front-end: treasury-auctions.html (existing) and a new auction-crisis section
on bonds.html.
"""
import json
from auction_quality import stamp_quality
from auction_weighting import weighted_summary
from auction_issuance import IssuanceLedger, apply_overlay
from auction_scoring import score_auction, aggregate_indicators
from auction_original_store import retain as retain_auction_originals
from auction_calendar_store import retain as retain_calendar_originals
from auction_fred_store import retain as retain_fred_originals
from auction_calendar import unavailable as calendar_unavailable
from auction_originals import assert_native as verify_auction_measurements
from pd_fails_context import load as load_pd_fails
from td_supplement import supplement as supplement_from_treasurydirect
import math
import os
import time
import urllib.request
import urllib.parse
from datetime import datetime, timezone, timedelta
import boto3
from concurrent.futures import ThreadPoolExecutor
try:
    import _fred_shim  # noqa: F401
except Exception:
    pass

# v2 expansion module — tenor decomp, forward calendar, analog matching,
# cross-signals, composite history, tail risk, triggers. Each function is
# includes source acquisition. See auction_crisis_v2.py for its precise scope.
from auction_crisis_v2 import (
    compute_tenor_decomposition,
    fetch_upcoming_auctions,
    build_forward_calendar,
    find_historical_analogs,
    compute_cross_signals,
    build_composite_history,
    compute_tail_risk,
    build_triggers,
    compute_preauction_concession,
    compute_postissue_performance,
    reset_yield_cache,
    reset_fred_sources,
    fetch_fed_funds_rate,
    retained_fred_inputs,
)
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

S3_BUCKET = "justhodl-dashboard-live"
S3_KEY = "data/auction-crisis.json"
FISCAL_BASE = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query"

s3 = boto3.client("s3", region_name="us-east-1")


# ─────────────────────────────────────────────────────────────────────
# Historical baselines (computed from the PDFs you uploaded)
# These are the "normal market" benchmarks used as null-hypothesis anchors.
# ─────────────────────────────────────────────────────────────────────
NORMAL_2024_BASELINE = {
    "bills_lt_90d": {
        "btc_mean": 2.85,         # bills BTC normal range
        "btc_std": 0.6,
        "low_rate_floor_pct": 4.0, # 4-5% = current Fed-on-hold
        "indirect_share_pct": 35,  # avg indirect on bills
        "pd_share_pct": 50,        # higher PD% normal on bills
        "aah_mean": 50,
    },
    "coupons_gt_3y": {
        "btc_mean": 2.45,
        "btc_std": 0.25,
        "indirect_share_pct": 70,  # foreign CBs heavy in coupons
        "pd_share_pct": 18,        # very low PD share is healthy
        "aah_mean": 75,            # aah varies widely on coupons; high but well-bid
    },
    "tips": {
        "btc_mean": 2.40,
        "btc_std": 0.35,
        "indirect_share_pct": 65,
        "pd_share_pct": 20,
    },
}


# Reference crisis points for triangulation
CRISIS_REFERENCE = [
    {"date": "2008-09-17", "regime": "GFC_PEAK",  "btc": 2.45, "low_rate": 0.000, "aah": 83.72,  "pd_share_pct": 46.7,  "indirect_share_pct": 51.1},
    {"date": "2008-09-18", "regime": "GFC_PEAK",  "btc": 2.16, "low_rate": 0.000, "aah": 76.68,  "pd_share_pct": 69.0,  "indirect_share_pct": 29.3},
    {"date": "2008-09-23", "regime": "GFC_PEAK",  "btc": 2.86, "low_rate": 0.000, "aah":  6.92,  "pd_share_pct": 52.1,  "indirect_share_pct": 47.1},
    {"date": "2008-10-08", "regime": "GFC_PEAK",  "btc": 2.22, "low_rate": 2.359, "aah": 73.90,  "pd_share_pct": 52.4,  "indirect_share_pct": 47.5},  # TIPS
    {"date": "2020-03-11", "regime": "COVID_CRASH","btc": 2.36, "low_rate": 0.080, "aah": 74.94, "pd_share_pct": 29.8,  "indirect_share_pct": 61.0},
    {"date": "2020-03-19", "regime": "COVID_CRASH","btc": 2.91, "low_rate": 0.000, "aah": 53.83, "pd_share_pct": 41.8,  "indirect_share_pct": 46.4},
    {"date": "2020-03-26", "regime": "COVID_BAZOOKA","btc": 4.74, "low_rate": 0.000, "aah": 28.74, "pd_share_pct": 44.3,  "indirect_share_pct": 51.3},
    {"date": "2021-10-21", "regime": "COMPLACENCY","btc": 3.52, "low_rate": 0.020, "aah": 79.47, "pd_share_pct": 42.1,  "indirect_share_pct": 53.0},
    {"date": "2024-04-10", "regime": "NORMAL",    "btc": 2.34, "low_rate": 4.400, "aah": 54.10,  "pd_share_pct": 24.0,  "indirect_share_pct": 61.8},
    {"date": "2024-10-09", "regime": "NORMAL",    "btc": 2.48, "low_rate": 2.880, "aah": 99.31,  "pd_share_pct": 13.9,  "indirect_share_pct": 77.6},
]


def fetch_fiscal_auctions(start_date, end_date, page_size=200, pages_out=None):
    """Require a complete, consistent bounded page set before returning any rows.

    A transport/schema/pagination failure raises before the handler can publish.
    Exact successful response bytes/clocks are returned for immutable capture.
    The journal is exposed only after the complete page set passes every gate.
    """
    from datetime import date, datetime, timezone
    from auction_originals import strict_json
    if type(page_size) is not int or not 1 <= page_size <= 200:
        raise ValueError('Invalid auction page size')
    start, end = date.fromisoformat(start_date), date.fromisoformat(end_date)
    if end < start or (end-start).days > 400:
        raise ValueError('Invalid auction acquisition window')
    all_records, seen, original_pages = [], set(), []
    expected_pages = expected_count = None
    for page in range(1,31):
        params={'filter':f'auction_date:gte:{start_date},auction_date:lte:{end_date}',
                'sort':'-auction_date,cusip','format':'json','page[size]':page_size,'page[number]':page}
        req=urllib.request.Request(FISCAL_BASE+'?'+urllib.parse.urlencode(params,safe=':,'),headers={
            'Accept':'application/json','User-Agent':'justhodl-auction-crisis-detector/2.2',
            'Cache-Control':'no-cache, no-store, must-revalidate','Pragma':'no-cache'})
        try:
            with urllib.request.urlopen(req,timeout=20) as response:
                status=response.status
                raw=response.read(4*1024*1024+1)
                acquired_at=datetime.now(timezone.utc).isoformat()
            if status != 200:
                raise ValueError("Successful HTTP response required")
            if len(raw)>4*1024*1024:
                raise ValueError('Page exceeds byte bound')
            body=strict_json(raw)
            original_pages.append({"request_url":req.full_url,"http_status":status,"acquired_at":acquired_at,"raw":raw})
            if not isinstance(body,dict) or not isinstance(body.get('data'),list) or not isinstance(body.get('meta'),dict):
                raise ValueError('Page schema missing')
            counts=[]
            for name in ('total-pages','total-count'):
                value=body['meta'].get(name)
                if type(value) is str and value.isascii() and value.isdigit() and len(value)<10:
                    value=int(value)
                if type(value) is not int or value<0:
                    raise ValueError('Pagination count invalid: '+name)
                counts.append(value)
            pages,count=counts
            if pages>30 or count>page_size*30 or pages!=max(1,(count+page_size-1)//page_size):
                raise ValueError('Pagination totals inconsistent or outside bound')
            if expected_pages is None:
                expected_pages,expected_count=pages,count
            if (pages,count)!=(expected_pages,expected_count):
                raise ValueError('Pagination totals changed during acquisition')
            records=body['data'];expected_size=min(page_size,count-(page-1)*page_size)
            if len(records)!=expected_size:
                raise ValueError('Page count differs from declared complete window')
            for row in records:
                if not isinstance(row,dict) or not isinstance(row.get('cusip'),str) or not row['cusip'].strip():
                    raise ValueError('Auction identity missing')
                day=row.get('auction_date')
                if not isinstance(day,str) or date.fromisoformat(day).isoformat()!=day or not start_date<=day<=end_date:
                    raise ValueError('Auction date outside requested window')
                identity=(day,row['cusip'])
                if identity in seen:
                    raise ValueError('Repeated auction identity within page set')
                seen.add(identity)
            all_records.extend(records)
            if page==pages:
                if len(all_records)!=count:
                    raise ValueError('Incomplete auction record set')
                if pages_out is not None:
                    if not isinstance(pages_out,list) or pages_out:
                        raise ValueError("Empty acquisition journal required")
                    pages_out.extend(original_pages)
                return all_records
        except Exception as exc:
            raise RuntimeError(f'Auction acquisition incomplete at page {page}; previous publication preserved ({type(exc).__name__})') from exc
    raise RuntimeError('Auction acquisition exceeded page bound; previous publication preserved')




def parse_float(v, default=None):
    """Finite JSON measurement; a boolean, blank or nonfinite value is unknown."""
    import math
    import re
    if type(v) not in (int, float, str) or isinstance(v, str) and (not v.strip() or len(v)>128):
        return default
    if isinstance(v, str) and not re.fullmatch(r'[-+]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][-+]?[0-9]+)?', v.strip()):
        return default
    try:
        value = float(v)
        return value if math.isfinite(value) else default
    except (TypeError, ValueError, OverflowError):
        return default


def classify_tenor_bucket(record):
    """Legacy bucket keys with explicit economic identity; 3y belongs to 2y-3y."""
    from treasury_instruments import instrument_fields
    kind = instrument_fields(record, 'fiscaldata')['instrument_kind']
    if kind == 'TIPS':
        return 'tips'
    if kind == 'FRN':
        return 'frn'
    days = parse_term_to_days(record.get('security_term'))
    if days is None:
        return 'unknown'
    if kind == 'BILL':
        return 'bills_lt_90d' if days < 90 else 'bills_gte_90d'
    if kind == 'NOMINAL_COUPON':
        return 'coupons_lt_3y' if days <= 365*3 else 'coupons_gt_3y'
    return 'unknown'


def parse_term_to_days(term):
    """Full term approximation for legacy display buckets, not a maturity date."""
    import re
    if not isinstance(term, str) or len(term)>80 or term.lstrip().startswith(('-', '+')):
        return None
    text = term.upper().replace('-', ' ').strip()
    matches = list(re.finditer(r'(\d+)\s+(DAY|WEEK|MONTH|YEAR)S?\b', text))
    if not matches or re.sub(r'(\d+)\s+(DAY|WEEK|MONTH|YEAR)S?\b', '', text).strip():
        return None
    units = [m.group(2) for m in matches]
    if len(units)!=len(set(units)):
        return None
    days = sum(int(m.group(1))*{'DAY':1,'WEEK':7,'MONTH':30,'YEAR':365}[m.group(2)] for m in matches)
    return days if 0 < days <= 50*365 else None


def compute_record_metrics(record):
    """Descriptive auction observations. Never impute missing bidders or a WI quote."""
    from treasury_instruments import instrument_fields
    fields = instrument_fields(record, 'fiscaldata')
    kind = fields['instrument_kind']
    bucket = classify_tenor_bucket(record)
    rates = {'BILL':('high_discnt_rate','low_discnt_rate','median_discnt_rate','discount_rate_pct'),
             'NOMINAL_COUPON':('high_yield','low_yield','median_yield','nominal_yield_pct'),
             'TIPS':('high_yield','low_yield','median_yield','real_yield_pct'),
             'FRN':('high_discount_margin','low_discount_margin','median_discount_margin','discount_margin_pct')}
    names = rates.get(kind)
    high_rate, low_rate, median_rate = [parse_float(record.get(k)) for k in names[:3]] if names else (None,None,None)
    btc = parse_float(record.get('bid_to_cover_ratio'))
    if btc is not None and btc < 0:
        btc = None
    aah = parse_float(record.get('allocation_pctage'))
    if aah is not None and not 0 <= aah <= 100:
        aah = None
    bidder_fields = ('primary_dealer_accepted','direct_bidder_accepted','indirect_bidder_accepted')
    amounts = [parse_float(record.get(k)) for k in bidder_fields]
    missing = [k for k,v in zip(bidder_fields,amounts) if v is None or v < 0]
    total = parse_float(sum(amounts)) if not missing else None
    if total is not None and total < 0:
        total = None
    shares = [value/total*100 for value in amounts] if total is not None and total > 0 else [None,None,None]
    accepted = parse_float(record.get('total_accepted'))
    if accepted is not None and accepted < 0:
        accepted = None
    spread = parse_float((high_rate-median_rate)*100) if high_rate is not None and median_rate is not None else None
    return {
        'auction_date':record.get('auction_date'), 'issue_date':record.get('issue_date'),
        'security_type':record.get('security_type'), 'security_term':record.get('security_term'), 'cusip':record.get('cusip'),
        **fields, 'quote_basis':names[3] if names else None, 'tenor_bucket':bucket,
        'tenor_bucket_basis':'Complete remaining term approximation; legacy coupons_lt_3y includes exactly 3 years.',
        'high_rate':high_rate,'low_rate':low_rate,'median_rate':median_rate,'allocated_at_high_pct':aah,'btc':btc,
        'primary_dealer_pct':shares[0],'direct_pct':shares[1],'indirect_pct':shares[2],
        'bidder_denominator_usd':total,'bidder_denominator_scope':'sum of primary dealer, direct and indirect accepted amounts',
        'bidder_share_status':'complete' if total is not None and total>0 else 'missing_or_invalid' if missing or total is None else 'zero_denominator',
        'bidder_missing_fields':missing,
        'accepted_billions':accepted/1e9 if accepted is not None else None,
        'high_minus_median_bp':spread,
        'tail_bp':None,'wi_tail_bp':None,
        'tail_missing_reason':'No timestamped, same-security when-issued quote is acquired; high-minus-median is within-auction dispersion.',
        'measurement_contract':'auction-observations.v1',
        'calls_eligible':False,'sizing_eligible':False,
    }




def score_indicators(metrics, fed_funds_rate):
    """Run each metric through the historical-pattern crisis test.

    Returns dict of {indicator_name: score 0-100}.
    """
    bucket = metrics["tenor_bucket"]
    if bucket in ("unknown", "frn"):
        return {}  # no comparable reviewed baseline for these observations
    scores = {}

    # ── 1. ZERO-RATE BILL FLOOR ──
    # only diagnostic when Fed has positive policy rate (else it's just at the lower bound)
    if bucket == "bills_lt_90d" and metrics["low_rate"] is not None:
        if fed_funds_rate is not None and fed_funds_rate > 1.0:
            # In a normal-rate environment, floor at 0% = panic
            if metrics["low_rate"] <= 0.001:
                scores["zero_rate_floor"] = 100  # 2008 / 2020 GFC pattern
            elif metrics["low_rate"] < fed_funds_rate * 0.3:
                scores["zero_rate_floor"] = 70   # severe undercut
            elif metrics["low_rate"] < fed_funds_rate * 0.6:
                scores["zero_rate_floor"] = 40
            else:
                scores["zero_rate_floor"] = 0    # normal
        else:
            # Fed already at zero-bound — signal undefined
            scores["zero_rate_floor"] = None

    # ── 2. BID-TO-COVER EXTREMES ──
    if metrics["btc"] is not None:
        if bucket.startswith("bills_"):
            # On bills, EXTREMELY HIGH BTC = panic (2020-Mar-26 had 4.74)
            base = NORMAL_2024_BASELINE["bills_lt_90d"]
            z = (metrics["btc"] - base["btc_mean"]) / base["btc_std"]
            if z >= 3.0:
                scores["btc_extreme"] = 100
            elif z >= 2.0:
                scores["btc_extreme"] = 70
            elif z >= 1.5:
                scores["btc_extreme"] = 45
            elif z <= -2.0:
                scores["btc_extreme"] = 80  # severe weak-demand heuristic; not an auction failure
            elif z <= -1.5:
                scores["btc_extreme"] = 50
            else:
                scores["btc_extreme"] = 0
        elif bucket in ("coupons_lt_3y", "coupons_gt_3y", "tips"):
            # On coupons, LOW BTC = weak bid-to-cover observation
            base = NORMAL_2024_BASELINE.get("coupons_gt_3y" if bucket == "coupons_gt_3y" else "tips" if bucket == "tips" else "coupons_gt_3y")
            z = (metrics["btc"] - base["btc_mean"]) / base["btc_std"]
            if z <= -2.5:
                scores["btc_extreme"] = 100  # near-failure
            elif z <= -1.5:
                scores["btc_extreme"] = 70
            elif z <= -1.0:
                scores["btc_extreme"] = 40
            else:
                scores["btc_extreme"] = 0

    # ── 3. ALLOTTED-AT-HIGH (TAIL SEVERITY) ──
    if metrics["allocated_at_high_pct"] is not None:
        aah = metrics["allocated_at_high_pct"]
        if bucket.startswith("bills_"):
            # On bills during stress, LOW AAH = panic clustering at the low end
            # Only diagnostic when paired with other stress indicators
            if aah < 15:
                scores["tail_stress"] = 60  # extreme clustering — wait for confirmation
            elif aah > 90:
                scores["tail_stress"] = 50  # weak last leg
            else:
                scores["tail_stress"] = 0
        elif bucket in ("coupons_lt_3y", "coupons_gt_3y", "tips"):
            if aah > 95:
                scores["tail_stress"] = 75  # high marginal-bid proration; not a dealer-share measure
            elif aah > 90:
                scores["tail_stress"] = 50
            elif aah < 30:
                scores["tail_stress"] = 70  # below-norm = investors stepped back
            else:
                scores["tail_stress"] = 0

    # ── 4. PRIMARY DEALER SHARE ──
    if metrics["primary_dealer_pct"] is not None:
        pd_pct = metrics["primary_dealer_pct"]
        if bucket in ("coupons_lt_3y", "coupons_gt_3y", "tips"):
            # PD > 35% on coupons = dealer absorption (2008 had 46-70%)
            if pd_pct > 50:
                scores["pd_absorption"] = 100  # GFC-extreme
            elif pd_pct > 35:
                scores["pd_absorption"] = 70
            elif pd_pct > 25:
                scores["pd_absorption"] = 35
            else:
                scores["pd_absorption"] = 0   # healthy
        else:
            # Bills naturally have higher PD shares; only flag if MUCH higher than baseline
            base = NORMAL_2024_BASELINE["bills_lt_90d"]["pd_share_pct"]
            if pd_pct > base + 25:
                scores["pd_absorption"] = 70
            elif pd_pct > base + 15:
                scores["pd_absorption"] = 35
            else:
                scores["pd_absorption"] = 0

    # ── 5. INDIRECT BIDDER PARTICIPATION ──
    if metrics["indirect_pct"] is not None:
        ind_pct = metrics["indirect_pct"]
        if bucket in ("coupons_lt_3y", "coupons_gt_3y", "tips"):
            # Indirect bidder participation on coupons; domestic and foreign investors. <50% = exodus pattern (2008-09-18 had 29.3%)
            if ind_pct < 30:
                scores["indirect_collapse"] = 100
            elif ind_pct < 50:
                scores["indirect_collapse"] = 65
            elif ind_pct < 60:
                scores["indirect_collapse"] = 30
            else:
                scores["indirect_collapse"] = 0
        # Bills indirect varies more; not as diagnostic

    return {k: v for k, v in scores.items() if v is not None}


def get_fed_funds_rate():
    """Latest dated DFF observation; missing/latest invalid does not become zero."""
    return fetch_fed_funds_rate()


def detect_issuance_explosion(records, ledger=None):
    """Compatibility adapter; exact dated comparison, no additional acquisition."""
    today = datetime.now(timezone.utc).date().isoformat()
    ledger = ledger or IssuanceLedger(records, today)
    return ledger.calculate(today, include_ledger=True)


def lambda_handler(event, context):
    t0 = time.time()
    reset_yield_cache()
    reset_fred_sources()
    print(f"[auction-crisis] start {datetime.now(timezone.utc).isoformat()}")

    # Existing complete 400-day acquisition covers the overlapping issuance windows
    end = datetime.now(timezone.utc).date()
    start = end - timedelta(days=400)  # +1y for issuance baseline

    original_pages = []
    raw = fetch_fiscal_auctions(start.isoformat(), end.isoformat(), pages_out=original_pages)
    # All rows, including unscored/unknown instruments, get independent Decimal checks.
    verify_auction_measurements(raw, compute_record_metrics)
    auction_originals = retain_auction_originals(s3, S3_BUCKET, original_pages, start.isoformat(), end.isoformat())
    print(f"[auction-crisis] fetched {len(raw)} auction records")
    # fiscaldata stopped after 2026-10-22; newer results come from TreasuryDirect (td_supplement.py)
    raw, td_info = supplement_from_treasurydirect(raw, end.isoformat())
    print(f"[auction-crisis] treasurydirect supplement {td_info}")

    issuance_ledger = IssuanceLedger(raw, end.isoformat(), [{'start': start.isoformat(), 'end': end.isoformat()}])

    if not raw:
        try:
            body = json.loads(s3.get_object(Bucket=S3_BUCKET,Key=S3_KEY)['Body'].read())
        except Exception:
            body = {}
        body.update({
            "engine": "justhodl-auction-crisis-detector",
            "schema_version": "2.1",
            "generated_at": datetime.fromtimestamp(time.time(), timezone.utc).isoformat(),
            "status": "no_data",
            "message": "No auction records returned from fiscaldata API",
            "recent_auctions": [],
            "auction_observations": [],
            "auction_population": {"supplied": 0, "retained": 0, "complete_scores": 0, "row_omissions": 0, "contract": "auction-score-inputs.v1"},
        })
        for key,default in {'freshness':{},'tail_risk':{},'tenor_decomposition':{},'composite_history':{},'forward_calendar':[]}.items():
            body.setdefault(key,default)
        body["historical_analog"] = find_historical_analogs([], CRISIS_REFERENCE, issuance_score=None, top_n=3)
        body["issuance_anomaly"] = issuance_ledger.calculate(end.isoformat(), include_ledger=True)
        body["base_composite_score"] = None
        body["weighting_quality"] = weighted_summary([])
        body["triggers"] = []
        body["composite_calculation"] = apply_overlay(None, body["issuance_anomaly"])
        body["composite_history"] = {"series": [], "current": None, "change_points": []}
        body["auction_originals"] = auction_originals
        stamp_quality(body)
        body["pd_settlement_fails"] = load_pd_fails(s3, S3_BUCKET)
        s3.put_object(Bucket=S3_BUCKET, Key=S3_KEY, Body=json.dumps(body, indent=2),
                      ContentType="application/json", CacheControl="max-age=600")
        return {"statusCode": 200, "body": json.dumps({"status": "no_data"})}

    fed_rate = get_fed_funds_rate()
    print(f"[auction-crisis] Fed funds rate: {fed_rate}")

    # Compute metrics + scores for each auction
    scored_auctions = []
    measured_auctions = []
    for r in raw:
        m = compute_record_metrics(r)
        measured_auctions.append(m)  # Size context must retain unscored/missing-BTC observations.
        scored_auctions.append(score_auction(m, score_indicators(m, fed_rate), fed_rate))

    # Sort by date descending
    scored_auctions.sort(key=lambda x: x.get("auction_date") or "", reverse=True)

    # Most-recent auctions (last 14d)
    today = datetime.now(timezone.utc).date()
    recent_cutoff = today - timedelta(days=14)
    recent = [a for a in scored_auctions
              if a.get("auction_date") and
              recent_cutoff <= datetime.strptime(a["auction_date"][:10], "%Y-%m-%d").date() <= today]

    # Composite system-wide score: 14d average of per-auction composites,
    # weighted by accepted size. Then add the issuance-explosion overlay.
    weighting = weighted_summary(recent)
    recent_composite = weighting['composite']

    issuance = detect_issuance_explosion(raw, issuance_ledger)
    composite_calculation = apply_overlay(recent_composite, issuance)
    recent_composite = composite_calculation['composite']

    # Regime classification
    if recent_composite is None:
        regime = "UNAVAILABLE"
        interp = "Size-weighted auction heuristic unavailable: complete applicable features, accepted-size weights and dated supply comparison are required; incomplete and unsupported observations remain in the window."
    elif recent_composite >= 75:
        regime = "ACUTE_STRESS"
        interp = "Several auction observations exceed fixed historical heuristic thresholds. This uncalibrated score does not establish a crisis or an investment action."
    elif recent_composite >= 50:
        regime = "ELEVATED"
        interp = "The legacy auction heuristic is elevated against its fixed reference thresholds. Predictive validation is unavailable."
    elif recent_composite >= 25:
        regime = "WATCH"
        interp = "Some auction observations exceed fixed reference thresholds. Review the underlying observations and missing inputs; no trade is implied."
    else:
        regime = "CALM"
        interp = "The legacy heuristic is below its first threshold. A low score does not establish market safety or predict returns."

    # Build report
    # Freshness tracking: detect the most-recent auction in the data and
    # how stale it is. If Treasury hasn't published a new auction in >36h
    # AND it's a weekday business window, that itself is a red flag
    # (publication delay during stress).
    latest_auction_date = None
    latest_cusip = None
    latest_auction_iso = None
    if scored_auctions:
        # scored_auctions is sorted desc by auction_date already
        latest = scored_auctions[0]
        latest_auction_date = latest.get("auction_date")
        latest_cusip = latest.get("cusip")
        if latest_auction_date:
            latest_auction_iso = latest_auction_date

    # How fresh? Compute hours since latest auction settlement.
    hours_since_latest = None
    if latest_auction_date:
        try:
            la = datetime.strptime(latest_auction_date[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
            hours_since_latest = round((datetime.now(timezone.utc) - la).total_seconds() / 3600, 1)
        except Exception:
            pass

    # Compare against PREVIOUS run's latest_cusip to detect if THIS run
    # picked up a brand-new auction (used for change-detection / alerts).
    is_new_auction_this_run = False
    previous_latest_cusip = None
    try:
        prev_body = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY)["Body"].read()
        prev = json.loads(prev_body)
        previous_latest_cusip = prev.get("freshness", {}).get("latest_cusip")
        if previous_latest_cusip and latest_cusip and previous_latest_cusip != latest_cusip:
            is_new_auction_this_run = True
    except Exception:
        # First run, or no prior file
        pass

    # ═══════════════════════════════════════════════════════════════════
    # V2 EXPANSION (ops/1089) — institutional-grade analytical layers
    # Each computation is fail-soft: errors degrade the corresponding
    # section to {} or [] rather than crashing the whole Lambda.
    # ═══════════════════════════════════════════════════════════════════
    v2_start = time.time()
    print(f"[auction-crisis] v2: building expansion layers…")

    # 1. Tenor decomposition
    try:
        tenor_decomp = compute_tenor_decomposition(scored_auctions, window_days=14)
    except Exception as e:
        print(f"[v2] tenor_decomp error: {e}")
        tenor_decomp = {}

    # 2. Forward calendar: complete source replay precedes any heuristic.
    calendar_source = calendar_unavailable('acquisition_failed')
    forward_calendar_status = {'status':'unavailable', 'reason':'acquisition_failed'}
    calendar_stage = 'acquisition_failed'
    try:
        calendar_frames = []
        upcoming_raw = fetch_upcoming_auctions(days_ahead=30, source_out=calendar_frames)
        if len(calendar_frames) != 1:
            raise ValueError('One complete calendar response is required')
        calendar_stage = 'retention_or_replay_failed'
        calendar_source, retained_upcoming = retain_calendar_originals(s3, S3_BUCKET, calendar_frames[0])
        if upcoming_raw != retained_upcoming:
            raise ValueError('Native calendar selection differs from retained replay')
        calendar_stage = 'heuristic_calculation_failed'
        forward_calendar = build_forward_calendar(retained_upcoming, tenor_decomp, measured_auctions)
        forward_calendar_status = {'status':calendar_source['status'], 'reason':None}
    except Exception:
        print('[v2] forward_calendar unavailable:', calendar_stage)
        if calendar_stage != 'heuristic_calculation_failed':
            calendar_source = calendar_unavailable(calendar_stage)
        forward_calendar_status = {'status':'unavailable', 'reason':calendar_stage}
        forward_calendar = []

    # 3. Historical analog matching
    try:
        issuance_score_for_analog = issuance.get("score") if issuance else None
        historical_analog = find_historical_analogs(
            scored_auctions, CRISIS_REFERENCE,
            issuance_score=issuance_score_for_analog, top_n=3,
        )
    except Exception as e:
        print(f"[v2] historical_analog error: {e}")
        historical_analog = {}

    # 4. Cross-signals from FRED
    try:
        cross_signals = compute_cross_signals()
    except Exception as e:
        print(f"[v2] cross_signals error: {e}")
        cross_signals = {}

    # 5. Composite history (30-day trend)
    try:
        composite_history = build_composite_history(scored_auctions, days=30, issuance_ledger=issuance_ledger)
    except Exception as e:
        print(f"[v2] composite_history error: {e}")
        composite_history = {"series": [], "change_points": [], "current": None}

    # Need indicator_aggregate before triggers
    indicator_aggregate = _aggregate_indicators(recent)

    # 6. Tail risk probabilities
    try:
        tail_risk = compute_tail_risk(
            scored_auctions, composite_history, tenor_decomp,
            historical_analog, cross_signals,
        )
    except Exception as e:
        print(f"[v2] tail_risk error: {e}")
        tail_risk = {}

    # 7. Triggers
    try:
        triggers = build_triggers(scored_auctions, indicator_aggregate, composite_history)
    except Exception as e:
        print(f"[v2] triggers error: {e}")
        triggers = []

    # 8. Pre-auction concession (yield moves BEFORE upcoming auctions)
    try:
        forward_calendar = compute_preauction_concession(forward_calendar)
    except Exception as e:
        print(f"[v2] concession error: {e}")

    # 9. Post-issue performance (yield moves AFTER recent auctions)
    try:
        scored_auctions = compute_postissue_performance(scored_auctions, max_lookback_days=60)
    except Exception as e:
        print(f"[v2] postissue error: {e}")

    v2_elapsed = round(time.time() - v2_start, 2)
    print(f"[auction-crisis] v2 elapsed: {v2_elapsed}s")

    # Build report
    report = {
        "engine": "justhodl-auction-crisis-detector",
        "schema_version": "2.1",  # v2.1: + pre-auction concession + post-issue performance (ops/1100)
        "generated_at": datetime.fromtimestamp(time.time(), timezone.utc).isoformat(),
        "elapsed_sec": round(time.time() - t0, 2),
        "elapsed_v2_sec": v2_elapsed,
        "regime": regime,
        "composite_score": round(recent_composite, 1) if recent_composite is not None else None,
        "weighting_quality": weighting,
        "base_composite_score": weighting["composite"],
        "composite_calculation": composite_calculation,
        "interpretation": interp,
        "n_recent_auctions_14d": len(recent),
        "issuance_anomaly": issuance,
        "fed_funds_rate": fed_rate,

        # Freshness tracking — confirms wiring is pulling latest data
        "freshness": {
            "latest_auction_date": latest_auction_iso,
            "latest_cusip": latest_cusip,
            "hours_since_latest_auction": hours_since_latest,
            "previous_latest_cusip": previous_latest_cusip,
            "is_new_auction_this_run": is_new_auction_this_run,
            "n_total_auctions_pulled": len(raw),
            "data_window_start": start.strftime("%Y-%m-%d"),
            "data_window_end": end.strftime("%Y-%m-%d"),
            "fetched_via": "https://api.fiscaldata.treasury.gov (no-cache headers, format=json)",
            "treasurydirect_supplement": td_info,
        },

        # Last 10 auctions with scores
        "recent_auctions": scored_auctions[:10],
        "auction_observations": scored_auctions,
        "auction_population": {"supplied": len(raw), "retained": len(scored_auctions),
            "complete_scores": sum(a["score_quality"]["status"] == "complete" for a in scored_auctions),
            "contract": "auction-score-inputs.v1", "row_omissions": 0,
            "note": "Full acquired population; the legacy recent_auctions field remains the ten most recent rows. Unsupported or incomplete positive-weight observations withhold the weighted score."},

        # Aggregate indicator counts: how many of last 14d auctions fired each pattern
        "indicator_aggregate_14d": indicator_aggregate,

        # Historical reference: where do current readings sit vs. crisis benchmarks?
        "historical_reference": CRISIS_REFERENCE,

        # ════════════ V2 EXPANSION (ops/1089) ════════════
        # Per-tenor stress breakdown — shows WHERE in the curve stress concentrates.
        "tenor_decomposition": tenor_decomp,

        # Next 30 days of upcoming Treasury auctions with per-auction
        # forward stress forecasts (offering size, tenor stress, contagion).
        "forward_calendar": forward_calendar,

        # Cosine-similarity match of current crisis vector to 9 historical
        # anchor auctions, with "what happened next" forward implications.
        "historical_analog": historical_analog,

        # FRED-sourced corroborating signals: repo stress (SOFR-IORB), USD
        # strength (DTWEXBGS), curve slope (T10Y2Y), and forward inflation.
        "cross_signals": cross_signals,

        # 30-day rolling composite score time series + detected regime
        # changeover points.
        "composite_history": composite_history,

        # Forward-looking probability estimates: failed-auction risk,
        # regime escalation risk, supply-driven volatility risk.
        "tail_risk": tail_risk,

        # Specific, named conditions that would flip the regime, with
        # current value, threshold, and recommended action.
        "triggers": triggers,
        # ════════════════════════════════════════════════════

        "data_source": "https://api.fiscaldata.treasury.gov (auctions_query) + treasurydirect.gov + FRED",
        "methodology": (
            "Crisis pattern signatures extracted from 9 historical auction PDFs "
            "covering 2008-09-17 through 2024-10-09. Each live auction scored 0-100 "
            "against 6 patterns. v2 adds: tenor-level decomposition, 30-day forward "
            "calendar with unvalidated per-auction heuristics, cosine-similarity matching "
            "vs 9 historical crisis anchors, dated FRED context (repo, USD, "
            "curve, inflation), 30-day composite history, 3 forward-looking tail risk "
            "concern scores (uncalibrated, not event probabilities), and named thresholds. v2.1 adds pre-auction "
            "nominal benchmark changes (five/one observation intervals leading up to "
            "upcoming auctions) and dated benchmark changes after issue (1d/5d/30d targets) "
            "with explicit dates and gaps. These are not same-security returns or validated portfolio instructions."
        ),
    }

    report["metric_definitions"] = {
        "allocated_at_high_pct": "Percentage of bids at the high rate/yield that were awarded; marginal-bid proration, not dealer absorption or a when-issued tail.",
        "indirect_pct": "Accepted bids submitted through intermediaries; includes domestic and foreign investors. Not foreign demand.",
        "primary_dealer_pct": "Primary dealer accepted share, separate from allotted-at-high.",
        "tail_risk": "Uncalibrated 0-100 heuristic concern scores. Probability fields are null; no validated forecast horizon.",
    }
    report["methodology_version"] = "auction-observations.v1"
    report["measurement_contract"] = "auction-observations.v1"
    report["metric_definitions"].update({
        "tail_bp": "Unavailable without a timestamped same-security when-issued quote. This legacy key is retained as null.",
        "wi_tail_bp": "Unavailable: no when-issued quote acquired.",
        "high_minus_median_bp": "Within-auction high-minus-median quote dispersion in basis points on one explicitly named quote basis; not a WI tail.",
        "bidder_denominator_usd": "Sum of all three accepted bidder amounts only when each is present, finite and nonnegative. Zero denominators have no shares.",
    })
    report["field_units"] = {"composite_score": "score_0_100", "tail_risk.*.heuristic_score": "score_0_100",
                              "recent_auctions.*.metrics.allocated_at_high_pct": "pct",
                              "recent_auctions.*.allocated_at_high_pct": "pct",
                              "recent_auctions.*.high_minus_median_bp": "bp",
                              "recent_auctions.*.bidder_denominator_usd": "usd",
                              "recent_auctions.*.accepted_billions": "usd_bn"}
    report["auction_originals"] = auction_originals
    report["calendar_source"] = calendar_source
    # All seventeen existing effective FRED requests; no additional network calls.
    try:
        fred_records, fred_day, native_fred = retained_fred_inputs(fed_rate, cross_signals)
        report['fred_source'] = retain_fred_originals(s3, S3_BUCKET, fred_records, fred_day,
                                                     report['generated_at'], native_fred)
    except Exception:
        report['fred_source'] = {'contract': 'auction-fred-originals.v1', 'status': 'unavailable',
            'reason': 'complete_original_retention_or_native_replay_failed',
            'original_bytes_replayed': False, 'native_input_selection_replayed': False,
            'whole_auction_model_replayed': False, 'historical_point_in_time_verified': False,
            'source_definition_verified': False, 'forecast_eligible': False, 'calls_eligible': False,
            'sizing_eligible': False, 'execution_eligible': False}
    report["forward_calendar_status"] = forward_calendar_status
    stamp_quality(report)
    # chatgpt-pd-context-v1: settlement context never changes auction scores.
    report["pd_settlement_fails"] = load_pd_fails(s3, S3_BUCKET)
    body = json.dumps(report, default=str, indent=2)
    s3.put_object(
        Bucket=S3_BUCKET, Key=S3_KEY, Body=body,
        ContentType="application/json", CacheControl="max-age=600",
    )
    archive_key = f"data/archive/auction-crisis/{datetime.now(timezone.utc).strftime('%Y%m%d')}.json"
    s3.put_object(Bucket=S3_BUCKET, Key=archive_key, Body=body, ContentType="application/json")

    summary = {
        "status": "ok",
        "elapsed_sec": report["elapsed_sec"],
        "regime": regime,
        "composite_score": report["composite_score"],
        "n_recent": len(recent),
        "issuance_anomaly_pct": issuance.get("pct_above_baseline") if issuance else None,
        "latest_auction_date": latest_auction_iso,
        "latest_cusip": latest_cusip,
        "hours_since_latest_auction": hours_since_latest,
        "is_new_auction_this_run": is_new_auction_this_run,
    }
    print(f"[auction-crisis] done: {summary}")
    return {"statusCode": 200, "body": json.dumps(summary)}


def _aggregate_indicators(recent):
    """Complete feature coverage with distinct 50- and 70-point counts."""
    return aggregate_indicators(recent)
