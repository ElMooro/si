try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # the day Massive refuses, the warehouse answers in its place (aws/shared/polygon_bankfirst + massive_standin)
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json, os, sys, boto3, urllib.request, time, concurrent.futures
from datetime import datetime, timezone
try:
    import _fred_shim  # noqa: F401
except Exception:
    pass

# Bundle api_auth.py alongside lambda_function.py
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from api_auth import authorize
from _sentry_lite import track_errors
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

# Allowed origins — edge.html on justhodl.ai calls this Lambda
ALLOWED_ORIGINS = [
    "https://justhodl.ai",
    "https://www.justhodl.ai",
]


# Calibration helper — Loop 1 (light-touch: edge-engine sub-engines
# aren't currently tracked signal types, so weights = 1.0 today;
# infrastructure ready for future calibration)
try:
    from calibration import blend_score, get_calibration
    _CALIBRATION_AVAILABLE = True
except Exception as _e:
    print('WARN: calibration module unavailable: ' + str(_e))
    _CALIBRATION_AVAILABLE = False
    def blend_score(scores, default_weight=1.0):
        if not scores: return {'value': 0.0, 'raw_value': 0.0, 'contributions': [],
                                'total_weight': 0.0, 'is_calibrated': False, 'n_calibrated': 0}
        n = len(scores)
        avg = sum(float(v) for v in scores.values() if v is not None) / n if n else 0.0
        return {'value': avg, 'raw_value': avg, 'contributions': [],
                'total_weight': float(n), 'is_calibrated': False, 'n_calibrated': 0}
    def get_calibration():
        class _C:
            is_meaningful = False; weights = {}; accuracy = {}
            def weight(self, _): return 1.0
            def is_signal_calibrated(self, _): return False
        return _C()

FRED_KEY = managed_secret(('FRED_KEY', 'FRED_API_KEY'), ("/justhodl/fred/api-key",))
POLYGON_KEY = managed_secret(('POLYGON_KEY', 'POLYGON_API_KEY', 'POLY_KEY'), ("/justhodl/polygon/api-key",))
S3_BUCKET   = 'justhodl-dashboard-live'

def hget(url, timeout=10):
    try:
        req = urllib.request.Request(url, headers={'User-Agent': 'JustHodl/2.0'})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode('utf-8'))
    except Exception as e:
        print('hget error ' + url[:50] + ': ' + str(e))
        return None

def fred(sid):
    d = hget('https://api.stlouisfed.org/fred/series/observations?series_id='
             + sid + '&api_key=' + FRED_KEY + '&file_type=json&sort_order=desc&limit=3')
    if d and d.get('observations'):
        obs = [o for o in d['observations'] if o.get('value') not in ['.','',None]]
        return float(obs[0]['value']) if obs else None
    return None

def poly(ticker):
    d = hget('https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers/'
             + ticker + '?apiKey=' + POLYGON_KEY)
    return d.get('ticker') if d else None

def chg(snap):
    if not snap: return 0
    day  = snap.get('day', {})
    prev = snap.get('prevDay', {})
    p    = day.get('c') or prev.get('c', 0)
    pp   = prev.get('c', 1)
    return round(((p - pp) / pp * 100), 2) if pp else 0

# A part whose inputs did not arrive has no score: it is left out of the average, never counted as a calm 50.
NO_READING = 'NO_READING'

def engine_options():
    vix   = fred('VIXCLS')
    vix3m = fred('VXVCLS')
    term  = round(vix3m - vix, 2) if vix and vix3m else None
    score = 50
    if vix:
        if vix > 30: score -= 20
        elif vix > 20: score -= 10
        elif vix < 15: score += 15
    if term and term < -2: score -= 10
    return {'vix': vix, 'vix_3m': vix3m, 'term_structure': term,
            'regime': None if term is None else ('BACKWARDATION' if term < 0 else 'CONTANGO'),
            'score': None if vix is None else max(0, min(100, score)),
            'signal': NO_READING if vix is None else 'BEARISH' if score < 40 else ('BULLISH' if score > 60 else 'NEUTRAL')}

def engine_sentiment():
    hy  = fred('BAMLH0A0HYM2')
    ig  = fred('BAMLC0A0CM')
    score = 50
    if hy:
        if hy > 6: score -= 20
        elif hy > 4: score -= 10
        elif hy < 3: score += 10
    # ted_spread: FRED ended the series in January 2022, so there is no current figure.
    # fear_greed: the only free index this engine could reach (alternative.me) measures crypto, not stocks.
    return {'hy_spread': hy, 'ig_spread': ig, 'ted_spread': None,
            'fear_greed': None, 'fear_greed_label': None,
            'measures': 'Junk bond spread only. No stock fear and greed index is connected.',
            'score': None if hy is None else max(0, min(100, score)),
            'signal': NO_READING if hy is None else 'RISK_OFF' if score < 40 else ('RISK_ON' if score > 60 else 'NEUTRAL')}

def engine_earnings():
    t10 = fred('GS10')
    t2  = fred('GS2')
    yc  = round(t10 - t2, 3) if t10 and t2 else None
    bells = {}
    for tk in ['AAPL', 'MSFT', 'NVDA', 'GOOGL', 'META']:
        snap = poly(tk)
        if snap: bells[tk] = {'price': snap.get('day',{}).get('c'), 'change_pct': chg(snap)}
    avg = sum(v['change_pct'] for v in bells.values()) / len(bells) if bells else None
    has = avg is not None or yc is not None
    score = 50
    if avg is None: pass
    elif avg > 1: score += 15
    elif avg < -1: score -= 15
    if yc and yc > 0: score += 5
    elif yc and yc < -0.5: score -= 10
    return {'yield_curve': yc, 't10y': t10, 't2y': t2, 'bellwethers': bells,
            'avg_change': None if avg is None else round(avg, 2),
            'measures': 'Yield curve and the day change of five large stocks. It holds no earnings data.',
            'score': max(0, min(100, score)) if has else None,
            'signal': NO_READING if not has else 'IMPROVING' if score > 60 else ('DETERIORATING' if score < 40 else 'STABLE')}

def engine_liquidity():
    fed  = fred('WALCL')
    m2   = fred('M2SL')
    rrp  = fred('RRPONTSYD')
    sofr = fred('SOFR')
    ff   = fred('FEDFUNDS')
    tga  = fred('WTREGEN')  # Treasury's cash at the Fed, $ millions (the leg liquidity-flow uses too)
    # Net liquidity = Fed assets - Treasury's cash - overnight reverse repos. A missing leg means no figure.
    net  = round(fed / 1000 - tga / 1000 - rrp, 1) if None not in (fed, tga, rrp) else None
    score = 50
    if net:
        if net > 6000: score += 15
        elif net < 4000: score -= 15
    return {'fed_assets_b': round(fed/1000, 1) if fed else None, 'm2_b': m2,
            'rrp_b': rrp, 'tga_b': round(tga/1000, 1) if tga is not None else None,
            'net_liquidity_b': net, 'sofr': sofr, 'ff_rate': ff,
            'score': None if net is None else max(0, min(100, score)),
            'signal': NO_READING if net is None else 'EXPANSIVE' if score > 60 else ('CONTRACTING' if score < 40 else 'NEUTRAL')}

def engine_correlation():
    tickers = {'SPY': None, 'TLT': None, 'GLD': None, 'UUP': None, 'USO': None}
    for t in list(tickers.keys()):
        snap = poly(t)
        if snap: tickers[t] = chg(snap)
    spy = tickers.get('SPY') or 0
    tlt = tickers.get('TLT') or 0
    gld = tickers.get('GLD') or 0
    uup = tickers.get('UUP') or 0
    alerts = []
    if (spy > 0.5 and tlt > 0.5) or (spy < -0.5 and tlt < -0.5):
        alerts.append('BREAKDOWN: Stocks+Bonds correlated (SPY{:+.1f}%/TLT{:+.1f}%)'.format(spy, tlt))
    if gld > 0.5 and uup > 0.5:
        alerts.append('SIGNAL: Gold+Dollar both rising - safe-haven demand')
    if spy < -1 and gld > 0.5:
        alerts.append('RISK-OFF: Equity selloff + Gold bid')
    score = max(0, min(100, 50 - len(alerts)*10 + (5 if spy > 0.5 else -5 if spy < -0.5 else 0)))
    return {'changes': {k: v for k, v in tickers.items() if v is not None},
            'alerts': alerts, 'score': score if tickers.get('SPY') is not None else None,
            'signal': NO_READING if tickers.get('SPY') is None else 'BREAKDOWN' if alerts else 'NORMAL'}

@track_errors
# The address pages call names the site itself; naming it here too made browsers refuse the answer.
@__import__("url_cors").once
def lambda_handler(event, context):
    cors = {
        'Access-Control-Allow-Origin': '*',
        'Access-Control-Allow-Headers': 'Content-Type',
        'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
        'Content-Type': 'application/json'
    }
    if event.get('requestContext', {}).get('http', {}).get('method') == 'OPTIONS':
        return {'statusCode': 200, 'headers': cors, 'body': ''}

    # Auth gate — Origin-bypass mode for justhodl.ai frontend
    # Internal invocation bypass (ops/1082) — EventBridge cron and
    # boto3 direct invokes lack requestContext.http. Skip auth.
    if not event.get("requestContext", {}).get("http"):
        key_meta = {"auth_mode": "internal", "tier": "ENTERPRISE",
                    "tier_label": "Internal cron/direct",
                    "owner_email": "", "label": "internal-bypass",
                    "created_at": ""}
        err = None
    else:
        key_meta, err = authorize(event, allowed_origins=ALLOWED_ORIGINS)
        if err:
            return err

    try:
        t0 = time.time()
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
            f1 = ex.submit(engine_options)
            f2 = ex.submit(engine_sentiment)
            f3 = ex.submit(engine_earnings)
            f4 = ex.submit(engine_liquidity)
            f5 = ex.submit(engine_correlation)
            e1 = f1.result(timeout=25)
            e2 = f2.result(timeout=25)
            e3 = f3.result(timeout=25)
            e4 = f4.result(timeout=25)
            e5 = f5.result(timeout=25)
        scores = [e.get('score') for e in [e1, e2, e3, e4, e5]]
        read = [x for x in scores if x is not None]
        composite = round(sum(read) / len(read)) if len(read) >= 3 else None  # fewer than three parts is no composite
        regime = NO_READING if composite is None else 'RISK_ON' if composite >= 65 else ('RISK_OFF' if composite <= 35 else 'NEUTRAL')

        # ─── Loop 1: calibration-weighted composite ─────────────────────
        # Sub-engine score names aren't currently tracked signal types,
        # so weights are 1.0 today. Will start mattering only if/when
        # we begin scoring outcomes for these specific signals.
        _loop1_blend = blend_score({
            'engine_options_flow': scores[0],
            'engine_fund_sentiment': scores[1],
            'engine_earnings': scores[2],
            'engine_liquidity': scores[3],
            'engine_correlation': scores[4],
        })
        _loop1_meta = {
            'is_meaningful': _loop1_blend['is_calibrated'],
            'n_calibrated': _loop1_blend['n_calibrated'],
            'n_signals': len(read),
            'contributions': _loop1_blend['contributions'],
        }
        alerts = list(e5.get('alerts', []))
        if e1.get('vix') and e1['vix'] > 25:
            alerts.append('VIX elevated: ' + str(e1['vix']))
        if e4.get('signal') == 'CONTRACTING':
            alerts.append('Liquidity contracting: $' + str(e4.get('net_liquidity_b')) + 'B')
        output = {
            'generated_at': datetime.now(timezone.utc).isoformat(),
            'composite_score': composite,
            'calibrated_composite': round(_loop1_blend['value'], 2) if composite is not None else None,
            'raw_composite': round(_loop1_blend['raw_value'], 2) if composite is not None else None,
            'calibration': _loop1_meta,
            'regime': regime,
            'engine_scores': {
                'options_flow': e1.get('score'),
                'fund_sentiment': e2.get('score'),
                'earnings': e3.get('score'),
                'liquidity': e4.get('score'),
                'correlation': e5.get('score')
            },
            'options_flow': e1,
            'fund_flow': e2,
            'earnings_momentum': e3,
            'global_liquidity': e4,
            'correlation': e5,
            'alerts': alerts,
            'fetch_time_s': round(time.time() - t0, 1)
        }
        s3 = boto3.client('s3', region_name='us-east-1')
        s3.put_object(Bucket=S3_BUCKET, Key='edge-data.json',
                      Body=json.dumps(output).encode('utf-8'),
                      ContentType='application/json', CacheControl='no-cache')
        print('Done score=' + str(composite) + ' time=' + str(output['fetch_time_s']) + 's')
        return {'statusCode': 200, 'headers': cors, 'body': json.dumps(output)}
    except Exception as e:
        import traceback
        err = traceback.format_exc()
        print('ERROR: ' + str(e))
        return {'statusCode': 500, 'headers': cors,
                'body': json.dumps({'error': str(e), 'detail': err[:500]})}
