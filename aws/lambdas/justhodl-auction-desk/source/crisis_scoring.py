"""Pure detector-compatible observations and unqualified legacy heuristics.

No network, credential or storage side effects. The parity regression compares
these complete functions with the detector; economic identity uses the shared
reviewed Treasury instrument contract.
"""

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
