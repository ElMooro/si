try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # bank-first Polygon (aws/shared/polygon_bankfirst): /v2/aggs daily bars answered from the warehouse when complete, else live
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
from managed_secret import managed_secret
import json
import os
import sys
try:
    import _fred_shim  # noqa: F401
except Exception:
    pass

# Bundle api_auth.py alongside lambda_function.py
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from api_auth import authorize

# Allowed origins — flow.html on justhodl.ai calls this Lambda
ALLOWED_ORIGINS = [
    "https://justhodl.ai",
    "https://www.justhodl.ai",
]









import urllib.request









import urllib.error









from datetime import datetime, timedelta









import math









import os









import concurrent.futures
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials



















FRED_KEY = managed_secret(('FRED_KEY', 'FRED_API_KEY'), ("/justhodl/fred/api-key",))









POLYGON_KEY = managed_secret(('POLYGON_KEY', 'POLYGON_API_KEY', 'POLY_KEY'), ("/justhodl/polygon/api-key",))









AV_KEY = managed_secret(("AV_KEY", "ALPHAVANTAGE_KEY", "ALPHA_VANTAGE_API_KEY", "ALPHAVANTAGE_API_KEY"), ("/justhodl/alphavantage/api-key",))









NEWS_KEY = managed_secret(('NEWS_KEY', 'NEWSAPI_KEY', 'NEWS_API_KEY'), ("/justhodl/newsapi/api-key",))



















HEADERS = {









    'Content-Type': 'application/json',









    'Access-Control-Allow-Origin': '*',









    'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',









    'Access-Control-Allow-Headers': 'Content-Type'









}



















def safe_fetch(url, timeout=8):









    try:









        req = urllib.request.Request(url, headers={'User-Agent': 'JustHodl/2.0'})









        with urllib.request.urlopen(req, timeout=timeout) as resp:









            return json.loads(resp.read().decode())









    except:









        return {}



















def fetch_all(urls, timeout=8):









    results = {}









    def _fetch(item):









        key, url = item









        return key, safe_fetch(url, timeout)









    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:









        for key, data in ex.map(_fetch, urls.items()):









            results[key] = data









    return results



















def get_fred_series(series_id, limit=252):









    url = f"https://api.stlouisfed.org/fred/series/observations?series_id={series_id}&api_key={FRED_KEY}&file_type=json&sort_order=desc&limit={limit}"









    data = safe_fetch(url)









    vals = []









    for obs in data.get('observations', []):









        if obs['value'] != '.':









            try: vals.append({'date': obs['date'], 'value': float(obs['value'])})









            except: pass









    return vals



















def get_fred_latest(series_id):









    vals = get_fred_series(series_id, 5)









    return vals[0] if vals else None



















def calc_percentile(cur, hist):









    if not hist or cur is None: return None









    return round(sum(1 for v in hist if v < cur) / len(hist) * 100, 1)



















def calc_zscore(cur, hist):









    if not hist or len(hist) < 2: return None









    m = sum(hist)/len(hist); v = sum((x-m)**2 for x in hist)/len(hist); s = math.sqrt(v) if v > 0 else 1









    return round((cur-m)/s, 2)



















def calc_sma(vals, p):









    return round(sum(vals[:p])/p, 4) if len(vals) >= p else None



















#        PARALLEL FRED FETCH       









def get_all_fred():









    series = {'VIXCLS':252,'VXVCLS':60,'SKEW':252,'FEDFUNDS':5,'DGS10':5,'DGS2':5,









              'DCPF3M':10,'DTB3':10,'BAMLH0A0HYM2':5,'BAMLC0A0CM':5,'T10Y2Y':5,'T10Y3M':5,'T5YIE':5,'T10YIE':5}









    urls = {sid: f"https://api.stlouisfed.org/fred/series/observations?series_id={sid}&api_key={FRED_KEY}&file_type=json&sort_order=desc&limit={lim}" for sid, lim in series.items()}









    raw = fetch_all(urls)









    result = {}









    for sid, data in raw.items():









        vals = []









        for obs in data.get('observations', []):









            if obs['value'] != '.':









                try: vals.append({'date': obs['date'], 'value': float(obs['value'])})









                except: pass









        result[sid] = vals
    # FRED stopped the TED spread (TEDRATE) in January 2022. Its stand-in is
    # the 3-month AA financial commercial paper rate minus the 3-month
    # T-bill rate, the same bank-funding-vs-Treasury gap, still published daily.
    result['TEDRATE'] = cp_bill_spread(result.get('DCPF3M', []), result.get('DTB3', []))
    return result


def cp_bill_spread(cp, tb):
    """Newest-first [{'date','value'}] of CP minus T-bill on shared dates."""
    tbm = {o['date']: o['value'] for o in tb}
    return [{'date': o['date'], 'value': round(o['value'] - tbm[o['date']], 3)}
            for o in cp if o['date'] in tbm]



















#        VIX COMPLEX       









def build_vix(fred):









    result = {}









    vix_data = fred.get('VIXCLS', [])









    if vix_data:









        c = vix_data[0]['value']; h = [v['value'] for v in vix_data]









        result['vix'] = {









            'current': c, 'date': vix_data[0]['date'],









            'prev_close': vix_data[1]['value'] if len(vix_data)>1 else c,









            'change': round(c - (vix_data[1]['value'] if len(vix_data)>1 else c), 2),









            'change_pct': round(((c - vix_data[1]['value'])/vix_data[1]['value'])*100, 2) if len(vix_data)>1 and vix_data[1]['value'] else 0,









            'sma_10': calc_sma(h,10), 'sma_20': calc_sma(h,20), 'sma_50': calc_sma(h,50),









            'percentile_1y': calc_percentile(c, h), 'zscore': calc_zscore(c, h),









            'high_52w': max(h), 'low_52w': min(h), 'history_30d': vix_data[:30],









        }









        if c > 35: result['vix']['regime']='EXTREME_FEAR'; result['vix']['regime_color']='#ef4444'









        elif c > 25: result['vix']['regime']='HIGH_VOLATILITY'; result['vix']['regime_color']='#f97316'









        elif c > 20: result['vix']['regime']='ELEVATED'; result['vix']['regime_color']='#f59e0b'









        elif c > 15: result['vix']['regime']='NORMAL'; result['vix']['regime_color']='#3b82f6'









        else: result['vix']['regime']='COMPLACENCY'; result['vix']['regime_color']='#22c55e'









    v3m = fred.get('VXVCLS', [])









    if v3m: result['vix3m'] = {'current': v3m[0]['value'], 'date': v3m[0]['date'], 'history_30d': v3m[:30]}









    if 'vix' in result and 'vix3m' in result:









        vv = result['vix']['current']; vm = result['vix3m']['current']









        r = round(vv/vm, 4) if vm else 1









        result['term_structure'] = {'vix_vix3m_ratio': r, 'spread': round(vm-vv, 2),









            'state': 'CONTANGO' if r < 1 else 'BACKWARDATION',









            'signal': 'BULLISH' if r < 0.9 else ('BEARISH' if r > 1.05 else 'NEUTRAL'),









            'description': 'Contango - short-term vol below long-term' if r < 1 else 'Backwardation - short-term vol exceeds long-term'}









    return result



















def build_skew(fred):









    sk = fred.get('SKEW', [])









    if not sk: return {}









    c = sk[0]['value']; h = [v['value'] for v in sk]









    result = {'current': c, 'date': sk[0]['date'], 'sma_20': calc_sma(h, 20),









        'percentile_1y': calc_percentile(c, h), 'zscore': calc_zscore(c, h),









        'high_52w': max(h), 'low_52w': min(h), 'history_30d': sk[:30]}









    if c > 150: result['signal']='EXTREME_TAIL_RISK'; result['description']='Institutions aggressively hedging'; result['color']='#ef4444'









    elif c > 135: result['signal']='ELEVATED_TAIL_RISK'; result['description']='Above-average tail protection'; result['color']='#f97316'









    elif c > 120: result['signal']='NORMAL'; result['description']='Normal tail risk'; result['color']='#3b82f6'









    else: result['signal']='LOW_TAIL_RISK'; result['description']='Low crash protection demand'; result['color']='#22c55e'









    return result



















#        OPTIONS: BATCH CONTRACTS + PARALLEL AGG FETCH       









def get_options_data():









    tickers = ['SPY','QQQ','IWM','AAPL','TSLA','NVDA','AMD','MSFT']









    today = datetime.utcnow().strftime('%Y-%m-%d')









    exp_max = (datetime.utcnow() + timedelta(days=30)).strftime('%Y-%m-%d')



















    # Step 1: Get all stock prices in parallel









    price_urls = {t: f"https://api.polygon.io/v2/aggs/ticker/{t}/prev?adjusted=true&apiKey={POLYGON_KEY}" for t in tickers}









    prices = fetch_all(price_urls, 6)









    stock_prices = {}









    for t in tickers:









        r = prices.get(t, {}).get('results', [])









        stock_prices[t] = r[0].get('c', 100) if r else 100



















    # Step 2: Get contracts for each ticker in parallel









    contract_urls = {}









    for t in tickers:









        sp = stock_prices[t]









        lo, hi = round(sp*0.95, 0), round(sp*1.05, 0)









        contract_urls[t] = (f"https://api.polygon.io/v3/reference/options/contracts?"









            f"underlying_ticker={t}&expiration_date.gte={today}&expiration_date.lte={exp_max}"









            f"&strike_price.gte={lo}&strike_price.lte={hi}&limit=40&apiKey={POLYGON_KEY}")









    contracts_data = fetch_all(contract_urls, 10)



















    # Step 3: Collect all option tickers, fetch aggs in parallel (limit to top 15 per ticker = 120 total max)









    agg_urls = {}









    contract_meta = {}









    for t in tickers:









        clist = contracts_data.get(t, {}).get('results', [])[:15]









        for c in clist:









            ot = c.get('ticker', '')









            agg_urls[ot] = f"https://api.polygon.io/v2/aggs/ticker/{ot}/prev?apiKey={POLYGON_KEY}"









            contract_meta[ot] = {'type': c.get('contract_type',''), 'strike': c.get('strike_price',0), 'underlying': t}



















    agg_data = fetch_all(agg_urls, 6)



















    # Step 4: Aggregate









    total_cv = 0; total_pv = 0; total_cp = 0; total_pp = 0









    ticker_stats = {t: {'cv':0,'pv':0,'cp':0,'pp':0,'n':0} for t in tickers}



















    for ot, meta in contract_meta.items():









        r = agg_data.get(ot, {}).get('results', [])









        if not r: continue









        bar = r[0]; vol = bar.get('v', 0) or 0; px = bar.get('c', 0) or 0









        prem = vol * px * 100; und = meta['underlying']









        if meta['type'] == 'call':









            total_cv += vol; total_cp += prem









            ticker_stats[und]['cv'] += vol; ticker_stats[und]['cp'] += prem









        elif meta['type'] == 'put':









            total_pv += vol; total_pp += prem









            ticker_stats[und]['pv'] += vol; ticker_stats[und]['pp'] += prem









        ticker_stats[und]['n'] += 1



















    flows = []









    for t in tickers:









        s = ticker_stats[t]; cv=s['cv']; pv=s['pv']









        pc = round(pv/cv, 3) if cv > 0 else 0









        flows.append({'ticker': t, 'stock_price': round(stock_prices[t], 2),









            'call_volume': cv, 'put_volume': pv, 'call_premium': round(s['cp'], 0),









            'put_premium': round(s['pp'], 0), 'net_premium': round(s['cp']-s['pp'], 0),









            'pc_ratio': pc, 'sentiment': 'NO_DATA' if not s['n'] else 'BULLISH' if pc < 0.7 else ('BEARISH' if pc > 1.2 else 'NEUTRAL'),









            'contracts_analyzed': s['n']})









    for f in flows:                                  # no contract read is no reading, and no call on it
        if not f['contracts_analyzed']:
            f['pc_ratio'] = None                     # the volume sums stay 0 beside contracts_analyzed 0: other engines divide by them
    flows.sort(key=lambda x: x['call_volume']+x['put_volume'], reverse=True)



















    tpc = round(total_pv/total_cv, 3) if total_cv > 0 else 0









    result = {'total_put_call_ratio': tpc, 'total_call_volume': total_cv, 'total_put_volume': total_pv,









        'total_call_premium': round(total_cp, 0), 'total_put_premium': round(total_pp, 0),









        'net_premium': round(total_cp-total_pp, 0), 'options_flow': flows}









    if not (total_cv or total_pv):  # 2026-12-22: no contract was read (the options feed is off). Zeros here said "COMPLACENCY".
        result.update({k: None for k in ('total_put_call_ratio','total_call_volume','total_put_volume','total_call_premium','total_put_premium','net_premium')})
        result['pc_signal']='NO_DATA'; result['pc_description']='No option contracts could be read, so there is no put/call reading'; result['pc_color']='#64748b'
    elif tpc > 1.2: result['pc_signal']='EXTREME_FEAR'; result['pc_description']='Very high put buying - contrarian buy'; result['pc_color']='#ef4444'









    elif tpc > 0.9: result['pc_signal']='ELEVATED_HEDGING'; result['pc_description']='Above-average hedging'; result['pc_color']='#f97316'









    elif tpc > 0.65: result['pc_signal']='BALANCED'; result['pc_description']='Normal positioning'; result['pc_color']='#3b82f6'









    else: result['pc_signal']='COMPLACENCY'; result['pc_description']='Low put demand - complacency'; result['pc_color']='#22c55e'









    return result



















#        GAMMA FROM SPY CONTRACTS       









def get_gamma_exposure():









    spy_url = f"https://api.polygon.io/v2/aggs/ticker/SPY/prev?adjusted=true&apiKey={POLYGON_KEY}"









    spy = safe_fetch(spy_url, 6)









    spy_price = spy.get('results', [{}])[0].get('c', 500) if spy.get('results') else 500









    today = datetime.utcnow().strftime('%Y-%m-%d')









    exp_max = (datetime.utcnow() + timedelta(days=30)).strftime('%Y-%m-%d')









    lo, hi = round(spy_price*0.92, 0), round(spy_price*1.08, 0)









    url = (f"https://api.polygon.io/v3/reference/options/contracts?underlying_ticker=SPY"









           f"&expiration_date.gte={today}&expiration_date.lte={exp_max}"









           f"&strike_price.gte={lo}&strike_price.lte={hi}&limit=100&apiKey={POLYGON_KEY}")









    contracts = safe_fetch(url, 10)









    clist = contracts.get('results', [])[:50]



















    # Fetch aggs in parallel









    agg_urls = {c['ticker']: f"https://api.polygon.io/v2/aggs/ticker/{c['ticker']}/prev?apiKey={POLYGON_KEY}" for c in clist if 'ticker' in c}









    agg_data = fetch_all(agg_urls, 6)



















    strike_gamma = {}; tcg = 0; tpg = 0









    for c in clist:









        ot = c.get('ticker',''); ct = c.get('contract_type',''); strike = c.get('strike_price', 0)









        r = agg_data.get(ot, {}).get('results', [])









        vol = r[0].get('v', 0) if r else 0









        moneyness = abs(spy_price - strike) / spy_price









        eg = max(0, 0.05 * (1 - moneyness * 10)) * (vol or 0) * 100









        if ct == 'call': tcg += eg; strike_gamma[strike] = strike_gamma.get(strike, 0) + eg









        elif ct == 'put': tpg += eg; strike_gamma[strike] = strike_gamma.get(strike, 0) - eg



















    net = tcg - tpg









    sorted_s = sorted(strike_gamma.items(), key=lambda x: abs(x[1]), reverse=True)









    result = {'total_gex': round(net, 0), 'call_gex': round(tcg, 0), 'put_gex': round(tpg, 0), 'spy_price': spy_price,









        'strike_levels': [{'strike': s, 'gex': round(g, 0)} for s, g in sorted_s[:20]],









        'max_gamma_strike': sorted_s[0][0] if sorted_s else None}









    if not sorted_s:  # no contract was read: an empty chain said "dealers short gamma" and raised a warning
        result.update({'total_gex': None, 'call_gex': None, 'put_gex': None})
        result['regime']='NO_DATA'; result['description']='No option contracts could be read, so there is no gamma reading'; result['color']='#64748b'
    elif net > 0: result['regime']='POSITIVE_GAMMA'; result['description']='Dealers long gamma - suppressing vol'; result['color']='#22c55e'









    else: result['regime']='NEGATIVE_GAMMA'; result['description']='Dealers short gamma - amplifying vol'; result['color']='#ef4444'









    return result



















#        REAL ETF FUND FLOWS (PARALLEL)       









def issuer_flows(now=None):
    """{ticker: flow fields} from data/etf-true-flows.json, for funds with a complete five-day window that ended in the
    last ten days; {} when it can't be read."""
    out = {}
    try:
        import boto3
        raw = boto3.client('s3', region_name='us-east-1').get_object(Bucket=os.environ.get('S3_BUCKET') or 'justhodl-dashboard-live', Key='data/etf-true-flows.json')['Body'].read()
        rows = json.loads(raw).get('by_etf') or {}
        since = ((now or datetime.utcnow()) - timedelta(days=10)).strftime('%Y-%m-%d')
        for t, r in rows.items():
            w = {k: ((r.get('flow_windows') or {}).get(k) or {}) for k in ('1d', '5d', '20d')}
            v = {k: float(x['value_decimal']) if x.get('status') == 'complete_descriptive_estimate' and x.get('value_decimal') is not None else None for k, x in w.items()}
            end = str(w['5d'].get('end_date') or '')
            if v['5d'] is None or end < since: continue
            ident, f5 = r.get('identity') or {}, v['5d']
            out[t] = {'flow_1d': None if v['1d'] is None else round(v['1d']), 'flow_5d': round(f5), 'flow_20d': None if v['20d'] is None else round(v['20d']),
                'nav': round(float(ident['nav_decimal']), 2) if ident.get('nav_decimal') else None, 'shares_outstanding': r.get('shares_outstanding'),
                'flow_direction': 'INFLOW' if f5 > 50000000 else ('OUTFLOW' if f5 < -50000000 else 'FLAT'),
                'flow_as_of': end, 'flow_source': 'issuer share counts'}
    except Exception as ex:
        print('own fund flows not read:', type(ex).__name__)
    return out


def get_fund_flows():









    etf_map = {









        'SPY':('S&P 500','US Large Cap'),'QQQ':('Nasdaq 100','US Tech'),'IWM':('Russell 2000','US Small Cap'),









        'DIA':('Dow Jones','US Blue Chip'),'XLF':('Financials','Sector'),'XLE':('Energy','Sector'),









        'XLK':('Technology','Sector'),'XLV':('Healthcare','Sector'),'XLI':('Industrials','Sector'),









        'XLP':('Consumer Staples','Sector'),'XLU':('Utilities','Sector'),'XLB':('Materials','Sector'),









        'XLRE':('Real Estate','Sector'),'TLT':('20+ Yr Treasury','Fixed Income'),'HYG':('High Yield','Fixed Income'),









        'LQD':('Inv Grade Corp','Fixed Income'),'GLD':('Gold','Commodities'),'SLV':('Silver','Commodities'),









        'USO':('Crude Oil','Commodities'),'EEM':('Emerging Mkts','International'),'EFA':('Developed Mkts','International'),









        'VXX':('VIX Short-Term','Volatility'),









    }









    # Parallel: fund flows + price data









    flow_urls = {f"flow_{t}": f"https://api.polygon.io/etf-global/v1/fund-flows?composite_ticker={t}&order=desc&limit=25&apiKey={POLYGON_KEY}" for t in etf_map}









    end = datetime.utcnow().strftime('%Y-%m-%d')









    start = (datetime.utcnow() - timedelta(days=30)).strftime('%Y-%m-%d')









    price_urls = {f"price_{t}": f"https://api.polygon.io/v2/aggs/ticker/{t}/range/1/day/{start}/{end}?adjusted=true&sort=desc&limit=25&apiKey={POLYGON_KEY}" for t in etf_map}









    all_urls = {**flow_urls, **price_urls}









    all_data = fetch_all(all_urls, 10)



















    etf_flows = []









    for t, (name, cat) in etf_map.items():









        fd = all_data.get(f"flow_{t}", {}).get('results', [])









        f1d=0; f5d=0; f20d=0; nav=0; shares=0; fhist=[]









        for i, f in enumerate(fd[:25]):









            ff = f.get('fund_flow', 0) or 0









            fhist.append({'date': f.get('effective_date',''), 'flow': ff})









            if i == 0: f1d=ff; nav=f.get('nav',0); shares=f.get('shares_outstanding',0)









            if i < 5: f5d += ff









            if i < 20: f20d += ff



















        pd = all_data.get(f"price_{t}", {}).get('results', [])









        price=0; c1d=0; c5d=0; c20d=0; vol=0; avg_v=0; rv=1









        if pd:









            latest=pd[0]; price=latest.get('c',0); vol=latest.get('v',0)









            avg_v=sum(b.get('v',0) for b in pd[:20])/min(20,len(pd))









            rv=round(vol/avg_v,2) if avg_v>0 else 1









            c1d=((latest.get('c',0)-latest.get('o',0))/latest.get('o',1))*100









            if len(pd)>=5: c5d=((pd[0].get('c',0)-pd[4].get('c',0))/pd[4].get('c',1))*100









            if len(pd)>=20: c20d=((pd[0].get('c',0)-pd[19].get('c',0))/pd[19].get('c',1))*100



















        fd_dir = 'INFLOW' if f5d > 50000000 else ('OUTFLOW' if f5d < -50000000 else 'FLAT')









        etf_flows.append({'ticker':t,'name':name,'category':cat,'price':round(price,2),'nav':round(nav,2),









            'change_1d':round(c1d,2),'change_5d':round(c5d,2),'change_20d':round(c20d,2),









            'volume':vol,'avg_volume_20d':round(avg_v,0),'relative_volume':rv,









            'flow_1d':round(f1d,0),'flow_5d':round(f5d,0),'flow_20d':round(f20d,0),









            'shares_outstanding':shares,'flow_direction':fd_dir,'flow_history':fhist[:10]})



















    # The paid flow source stopped on Dec 9 2026. Funds it no longer answers for are read from the system's own daily fund
    # flows (each issuer's reported shares x its own NAV); a fund neither covers has no reading, not a flow of zero.
    own = None
    for e in etf_flows:
        if e['flow_history']: continue
        own = issuer_flows() if own is None else own
        if e['ticker'] in own: e.update(own[e['ticker']]); continue
        e.update(flow_1d=None, flow_5d=None, flow_20d=None, nav=e['nav'] or None, shares_outstanding=e['shares_outstanding'] or None, flow_direction='NO_DATA')
    etf_flows.sort(key=lambda x: (x['flow_5d'] is not None, x['flow_5d'] or 0), reverse=True)
    all_flows, etf_flows = etf_flows, [e for e in etf_flows if e['flow_5d'] is not None]









    result = {'etf_flows': all_flows, 'n_with_flow': len(etf_flows), 'n_funds': len(all_flows)}
    if not etf_flows:
        note = 'No fund flow could be read, so no sector leads or lags'
        result['sector_rotation'] = {'top_inflow':None,'top_inflow_name':None,'top_inflow_flow':None,'top_outflow':None,'top_outflow_name':None,
            'top_outflow_flow':None,'rotation_signal':{'phase':None,'scores':{},'description':note}}
        result['risk_appetite'] = {'risk_on_flow':None,'risk_off_flow':None,'net_flow':None,'regime':'NO_DATA'}
        result['market_flow'] = {'total_inflow_5d':None,'total_outflow_5d':None,'net_5d':None}
        return result



















    sectors = [e for e in etf_flows if e['category'] == 'Sector']









    if sectors:









        ti = max(sectors, key=lambda x: x['flow_5d']); to = min(sectors, key=lambda x: x['flow_5d'])









        early=sum(s['flow_5d'] for s in sectors if s['ticker'] in ['XLF','XLI'])









        mid=sum(s['flow_5d'] for s in sectors if s['ticker'] in ['XLK'])









        late=sum(s['flow_5d'] for s in sectors if s['ticker'] in ['XLE','XLB','XLV'])









        defn=sum(s['flow_5d'] for s in sectors if s['ticker'] in ['XLP','XLU','XLRE'])









        phases={'EARLY_CYCLE':early,'MID_CYCLE':mid,'LATE_CYCLE':late,'DEFENSIVE':defn}









        dom=max(phases, key=phases.get)









        descs={'EARLY_CYCLE':'Cyclicals leading - early expansion','MID_CYCLE':'Tech leadership - mid-cycle growth',









               'LATE_CYCLE':'Energy/Materials leading - late cycle','DEFENSIVE':'Defensive rotation - risk-off'}









        result['sector_rotation'] = {'top_inflow':ti['ticker'],'top_inflow_name':ti['name'],'top_inflow_flow':round(ti['flow_5d'],0),









            'top_outflow':to['ticker'],'top_outflow_name':to['name'],'top_outflow_flow':round(to['flow_5d'],0),









            'rotation_signal':{'phase':dom,'scores':{k:round(v/1e6,1) for k,v in phases.items()},'description':descs.get(dom,'')}}



















    risk_on_t=['SPY','QQQ','IWM','XLK','XLF','EEM']; risk_off_t=['TLT','GLD','XLP','XLU','VXX']









    ro=sum(e['flow_5d'] for e in etf_flows if e['ticker'] in risk_on_t)









    rf=sum(e['flow_5d'] for e in etf_flows if e['ticker'] in risk_off_t)









    result['risk_appetite']={'risk_on_flow':round(ro,0),'risk_off_flow':round(rf,0),'net_flow':round(ro-rf,0),









        'regime':'RISK_ON' if ro>rf+1e8 else ('RISK_OFF' if rf>ro+1e8 else 'NEUTRAL')}









    ti5=sum(e['flow_5d'] for e in etf_flows if e['flow_5d']>0)









    to5=sum(e['flow_5d'] for e in etf_flows if e['flow_5d']<0)









    result['market_flow']={'total_inflow_5d':round(ti5,0),'total_outflow_5d':round(to5,0),'net_5d':round(ti5+to5,0)}









    return result



















#        SENTIMENT       









def get_sentiment(fred):









    result = {}









    vix_data = fred.get('VIXCLS', [])









    if vix_data:









        c=vix_data[0]['value']; h=[v['value'] for v in vix_data]; pct=calc_percentile(c,h)









        vs=max(0,min(100,100-pct)) if pct else 50









        result['vix_sentiment']={'score':round(vs,1),'label':'Fear' if vs<30 else('Greed' if vs>70 else 'Neutral'),'vix':c}









    ted=fred.get('TEDRATE',[]); ted_v=ted[0]['value'] if ted else None









    if ted_v is not None:









        cs=15 if ted_v>1 else(35 if ted_v>0.5 else(55 if ted_v>0.25 else 80))









        result['credit_sentiment']={'score':cs,'ted_spread':ted_v,'label':'Fear' if cs<30 else('Greed' if cs>70 else 'Neutral')}









    t10y2y=fred.get('T10Y2Y',[]); sp=t10y2y[0]['value'] if t10y2y else None









    if sp is not None:









        cvs=20 if sp<0 else(40 if sp<0.5 else(60 if sp<1 else 80))









        result['curve_sentiment']={'score':cvs,'spread':sp,'label':'INVERTED' if sp<0 else 'Normal'}









    hy=fred.get('BAMLH0A0HYM2',[]); hv=hy[0]['value'] if hy else None









    if hv is not None:









        hs=10 if hv>6 else(30 if hv>4.5 else(55 if hv>3.5 else 80))









        result['hy_sentiment']={'score':hs,'spread':hv,'label':'Stress' if hs<30 else('Calm' if hs>70 else 'Watchful')}









    # Breadth from SPY









    spy=safe_fetch(f"https://api.polygon.io/v2/aggs/ticker/SPY/prev?adjusted=true&apiKey={POLYGON_KEY}",6)









    bs=50









    if spy.get('results'):









        bar=spy['results'][0]; chg=((bar['c']-bar['o'])/bar['o'])*100; bs=max(0,min(100,50+chg*15))









    result['breadth_sentiment']={'score':round(bs,1),'label':'Weak' if bs<35 else('Strong' if bs>65 else 'Neutral')}









    # RSI from SPY bars









    bars_url=f"https://api.polygon.io/v2/aggs/ticker/SPY/range/1/day/{(datetime.utcnow()-timedelta(days=30)).strftime('%Y-%m-%d')}/{datetime.utcnow().strftime('%Y-%m-%d')}?adjusted=true&sort=desc&limit=20&apiKey={POLYGON_KEY}"









    bars_data=safe_fetch(bars_url,6)









    spy_bars=bars_data.get('results',[])









    if spy_bars and len(spy_bars)>=14:









        gains=[]; losses=[]









        for i in range(1,min(15,len(spy_bars))):









            ch=spy_bars[i-1].get('c',0)-spy_bars[i].get('c',0)









            gains.append(max(0,ch)); losses.append(max(0,-ch))









        ag=sum(gains)/len(gains) if gains else 0; al=sum(losses)/len(losses) if losses else 1









        rs=ag/al if al>0 else 100; rsi=100-(100/(1+rs))









        result['momentum_sentiment']={'score':round(rsi,1),'rsi':round(rsi,1),'label':'Oversold' if rsi<30 else('Overbought' if rsi>70 else 'Neutral')}









    # News









    news=safe_fetch(f"https://www.alphavantage.co/query?function=NEWS_SENTIMENT&tickers=SPY&apikey={AV_KEY}",8)









    if news.get('feed'):









        sents=[]; arts=[]









        for a in news['feed'][:50]:









            sc=float(a.get('overall_sentiment_score',0)); sents.append(sc)









            arts.append({'title':a.get('title',''),'source':a.get('source',''),'sentiment_score':sc,









                'sentiment_label':a.get('overall_sentiment_label',''),'time':a.get('time_published',''),'url':a.get('url','')})









        avg_n=sum(sents)/len(sents) if sents else 0; ns=max(0,min(100,50+avg_n*200))









        result['news_sentiment']={'score':round(ns,1),'avg_raw':round(avg_n,4),'article_count':len(arts),









            'bullish_count':sum(1 for s in sents if s>0.1),'bearish_count':sum(1 for s in sents if s<-0.1),









            'neutral_count':sum(1 for s in sents if -0.1<=s<=0.1),









            'label':'Bearish' if ns<35 else('Bullish' if ns>65 else 'Neutral'),'top_articles':arts[:15]}









    scores=[]; weights=[]









    for key, w in [('vix_sentiment',.25),('credit_sentiment',.15),('curve_sentiment',.10),('hy_sentiment',.15),('breadth_sentiment',.10),('momentum_sentiment',.15),('news_sentiment',.10)]:









        if key in result: scores.append(result[key]['score']); weights.append(w)









    if scores:









        tw=sum(weights); comp=sum(s*w for s,w in zip(scores,weights))/tw









        cl=lambda sc: 'EXTREME_FEAR' if sc<=15 else('FEAR' if sc<=30 else('MILD_FEAR' if sc<=45 else('NEUTRAL' if sc<=55 else('MILD_GREED' if sc<=70 else('GREED' if sc<=85 else 'EXTREME_GREED')))))









        co=lambda sc: '#dc2626' if sc<=20 else('#ef4444' if sc<=35 else('#f97316' if sc<=45 else('#f59e0b' if sc<=55 else('#84cc16' if sc<=65 else('#22c55e' if sc<=80 else '#16a34a')))))









        result['composite']={'score':round(comp,1),'label':cl(comp),'color':co(comp),'components':len(scores)}









    return result



















#        UNUSUAL ACTIVITY (PARALLEL)       









def get_unusual():









    tickers=['SPY','QQQ','AAPL','TSLA','NVDA','AMD','AMZN','META','MSFT','GOOGL','NFLX','COIN','PLTR','SOFI']









    end=datetime.utcnow().strftime('%Y-%m-%d'); start=(datetime.utcnow()-timedelta(days=30)).strftime('%Y-%m-%d')









    urls = {t: f"https://api.polygon.io/v2/aggs/ticker/{t}/range/1/day/{start}/{end}?adjusted=true&sort=desc&limit=21&apiKey={POLYGON_KEY}" for t in tickers}









    data = fetch_all(urls, 8)









    unusual = []









    for t in tickers:









        bars = data.get(t, {}).get('results', [])









        if not bars or len(bars) < 2: continue









        latest=bars[0]; vol=latest.get('v',0)









        avg_v=sum(b.get('v',0) for b in bars[1:21])/min(20,len(bars)-1)









        rv=vol/avg_v if avg_v>0 else 1; price=latest.get('c',0)









        chg=((latest.get('c',0)-latest.get('o',0))/latest.get('o',1))*100









        if rv>1.5:









            unusual.append({'ticker':t,'price':round(price,2),'change_pct':round(chg,2),'volume':vol,









                'avg_volume':round(avg_v,0),'relative_volume':round(rv,2),









                'signal':'HIGH_VOLUME_'+('BULLISH' if chg>0.5 else('BEARISH' if chg<-0.5 else 'NEUTRAL'))})









    unusual.sort(key=lambda x: x.get('relative_volume',0), reverse=True)









    return unusual



















def build_internals(fred):









    internals = {}









    for sid, key in [('FEDFUNDS','fed_funds_rate'),('DGS10','treasury_10y'),('DGS2','treasury_2y'),









        ('TEDRATE','ted_spread'),('BAMLH0A0HYM2','hy_spread'),('BAMLC0A0CM','ig_spread'),









        ('T10Y2Y','yield_curve_10y2y'),('T10Y3M','yield_curve_10y3m'),('T5YIE','breakeven_5y'),('T10YIE','breakeven_10y')]:









        vals = fred.get(sid, [])









        if vals: internals[key] = vals[0]









    return internals



















def generate_signals(vix, skew, pc, gex, sentiment, ff):









    signals = []









    v = vix.get('vix', {}).get('current')









    if v:









        if v > 30: signals.append({'type':'CONTRARIAN_BUY','strength':'STRONG','source':'VIX','message':f'VIX at {v:.1f} - extreme fear','confidence':min(90,50+int((v-30)*3))})









        elif v < 13: signals.append({'type':'CONTRARIAN_SELL','strength':'MODERATE','source':'VIX','message':f'VIX at {v:.1f} - complacency','confidence':min(85,50+int((13-v)*5))})









    if vix.get('term_structure',{}).get('state')=='BACKWARDATION':









        signals.append({'type':'WARNING','strength':'STRONG','source':'VIX_TERM','message':'VIX backwardation - precedes 70%+ of crashes','confidence':75})









    if skew.get('current',0) > 145:









        signals.append({'type':'TAIL_RISK','strength':'STRONG','source':'SKEW','message':f'SKEW {skew["current"]:.0f} - heavy crash protection','confidence':70})









    tpc = pc.get('total_put_call_ratio') or 0









    if tpc > 1.3: signals.append({'type':'CONTRARIAN_BUY','strength':'STRONG','source':'PUT_CALL','message':f'P/C {tpc:.2f} - extreme put buying','confidence':80})









    elif 0 < tpc < 0.5: signals.append({'type':'CONTRARIAN_SELL','strength':'MODERATE','source':'PUT_CALL','message':f'P/C {tpc:.2f} - extreme call buying','confidence':70})









    if gex.get('regime')=='NEGATIVE_GAMMA':









        signals.append({'type':'VOL_WARNING','strength':'MODERATE','source':'GAMMA','message':'Negative GEX - dealers amplifying moves','confidence':65})









    ra=ff.get('risk_appetite',{})









    if ra.get('regime')=='RISK_OFF':









        signals.append({'type':'RISK_OFF','strength':'MODERATE','source':'FUND_FLOWS','message':f'${abs(ra.get("net_flow",0))/1e6:.0f}M rotating to safe havens','confidence':60})









    comp=sentiment.get('composite',{}).get('score',50)









    if comp<20: signals.append({'type':'CONTRARIAN_BUY','strength':'STRONG','source':'SENTIMENT','message':f'Sentiment {comp:.0f} - extreme fear','confidence':85})









    elif comp>80: signals.append({'type':'CONTRARIAN_SELL','strength':'STRONG','source':'SENTIMENT','message':f'Sentiment {comp:.0f} - extreme greed','confidence':80})









    signals.sort(key=lambda x: x.get('confidence',0), reverse=True)









    return signals



















# The address pages call names the site itself; naming it here too made browsers refuse the answer.
@__import__("url_cors").once
def lambda_handler(event, context):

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









        now = datetime.utcnow()









        # Phase 1: All FRED data in parallel









        fred = get_all_fred()









        # Phase 2: Polygon data in parallel groups









        vix = build_vix(fred)









        skew = build_skew(fred)



















        # These run with internal parallelism









        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:









            f_options = ex.submit(get_options_data)









            f_gamma = ex.submit(get_gamma_exposure)









            f_flows = ex.submit(get_fund_flows)









            f_unusual = ex.submit(get_unusual)









            options = f_options.result()









            gamma = f_gamma.result()









            flows = f_flows.result()









            unusual = f_unusual.result()



















        sentiment = get_sentiment(fred)









        internals = build_internals(fred)









        signals = generate_signals(vix, skew, options, gamma, sentiment, flows)



















        payload = {









            'success': True, 'timestamp': now.isoformat()+'Z',









            'engine': 'JustHodl Options Flow & Sentiment Engine v3.0',









            'data': {









                'vix_complex': vix, 'skew': skew, 'put_call': options,









                'gamma_exposure': gamma, 'fund_flows': flows,









                'sentiment': sentiment, 'unusual_activity': unusual,









                'market_internals': internals, 'trading_signals': signals,









            },









            'meta': {'data_sources':['FRED','Polygon.io','Polygon ETF Global','AlphaVantage'],









                     'refresh_interval': 300, 'execution_ms': int((datetime.utcnow()-now).total_seconds()*1000)}









        }

















        try:
            import boto3 as _b
            _s3 = _b.client("s3", region_name="us-east-1")
            _s3.put_object(Bucket="justhodl-dashboard-live",
                Key="flow-data.json",
                Body=json.dumps(payload, default=str).encode(),
                ContentType="application/json",
                CacheControl="public, max-age=300")
            print("flow S3 saved")
            # The scanner owns its own schema and output; no cross-engine alias.
        except Exception as _e:
            # audit P2.5: emit EMF metric for silent put_object failure
            print(__import__('json').dumps({"_aws":{"Timestamp":int(__import__('time').time()*1000),"CloudWatchMetrics":[{"Namespace":"JustHodl/Reliability","Dimensions":[["Lambda"]],"Metrics":[{"Name":"S3PutFailure","Unit":"Count"}]}]},"Lambda":__import__('os').environ.get("AWS_LAMBDA_FUNCTION_NAME","?"),"S3PutFailure":1,"error":str(e)[:200] if 'e' in dir() else "unknown"}))
            print("flow S3 err:", str(_e))
        return {'statusCode': 200, 'headers': HEADERS, 'body': json.dumps(payload, default=str)}









    except Exception as e:









        import traceback
























        return {'statusCode': 500, 'headers': HEADERS, 'body': json.dumps({'success': False, 'error': str(e), 'trace': traceback.format_exc(), 'timestamp': datetime.utcnow().isoformat()+'Z'})}
