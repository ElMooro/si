"""Exact annual-estimate observations; no score, event-period join or trade authority."""
from datetime import date, datetime, timezone
import base64
import hashlib
import json
import math
from decimal import Decimal

CONTRACT='estimate-observations.v1'
CALENDAR_CONTRACT='estimate-calendar-source.v1'
FMP_CALENDAR_CONTRACT='estimate-calendar-source.fmp.v1'
FMP_CALENDAR_ENDPOINT='https://financialmodelingprep.com/stable/earnings-calendar'
ADMITTED_CAP_BUCKETS=('mid','large','mega')
FIELDS=('epsAvg','epsLow','epsHigh','revenueAvg','revenueLow','revenueHigh','numAnalystsEps','numAnalystsRevenue')


def number(value):
    if type(value) not in (int,float):return None
    try:return value if math.isfinite(value) else None
    except OverflowError:return None


def strict(raw):
    def pairs(values):
        out={}
        for key,value in values:
            if key in out:raise ValueError('Duplicate JSON member')
            out[key]=value
        return out
    def real(value):
        out=float(value)
        if not math.isfinite(out) or (out==0 and Decimal(value)!=0):raise ValueError('Unrepresentable JSON number')
        return out
    def constant(_):raise ValueError('Nonfinite JSON')
    return json.loads(raw.decode('utf-8'),object_pairs_hook=pairs,parse_float=real,parse_constant=constant)


def day(value):
    try:
        if not isinstance(value,str) or len(value)!=10:return None
        out=date.fromisoformat(value)
        return out if out.isoformat()==value else None
    except ValueError:return None


def clock(value):
    try:
        if not isinstance(value,str):return None
        out=datetime.fromisoformat(value.replace('Z','+00:00'))
        return out.astimezone(timezone.utc) if out.tzinfo else None
    except ValueError:return None


def envelope(raw,received_at):
    parsed=strict(raw)
    if not isinstance(parsed,list) or len(parsed)>6:raise ValueError('Whole requested six-row annual estimate response required')
    if clock(received_at) is None:raise ValueError('Observation clock required')
    return {'status':'received','received_at':received_at,'original_base64':base64.b64encode(raw).decode(),
            'original_sha256':hashlib.sha256(raw).hexdigest(),'original_bytes':len(raw)}


def original(acquisition):
    if acquisition.get('status')!='received':return None
    raw=base64.b64decode(acquisition['original_base64'],validate=True)
    if type(acquisition['original_bytes']) is not int or len(raw)!=acquisition['original_bytes'] or hashlib.sha256(raw).hexdigest()!=acquisition['original_sha256']:
        raise ValueError('Whole original estimate response differs')
    parsed=strict(raw)
    if not isinstance(parsed,list):raise ValueError('Estimate list required')
    return parsed


def projection(symbol,acquisition,checked_as_of):
    today=day(checked_as_of)
    if today is None:raise ValueError('Explicit check date required')
    parsed=original(acquisition)
    if parsed is None:return []
    received=clock(acquisition.get('received_at'))
    if received is None or received.date()>today:raise ValueError('Invalid acquisition date')
    rows=[]
    for index,raw in enumerate(parsed):
        item=raw if isinstance(raw,dict) else {}
        target=day(item.get('date'));matched=item.get('symbol')==symbol
        values={k:number(item.get(k)) for k in FIELDS}
        counts_valid=all(values[k] is None or (values[k]>=0 and int(values[k])==values[k]) for k in ('numAnalystsEps','numAnalystsRevenue'))
        ranges_valid=all(values[lo] is None or values[hi] is None or values[lo]<=values[hi]
                         for lo,hi in (('epsLow','epsHigh'),('revenueLow','revenueHigh')))
        ranges_valid=ranges_valid and all(values[avg] is None or
            ((values[lo] is None or values[lo]<=values[avg]) and (values[hi] is None or values[avg]<=values[hi]))
            for lo,avg,hi in (('epsLow','epsAvg','epsHigh'),('revenueLow','revenueAvg','revenueHigh')))
        currency=item.get('reportedCurrency',item.get('currency'))
        if not isinstance(currency,str) or len(currency)!=3 or not currency.isalpha() or currency!=currency.upper():currency=None
        basis=item.get('epsBasis')
        if not isinstance(basis,str) or not basis.strip():basis=None
        cik=item.get('cik')
        if not isinstance(cik,str) or not cik.isdigit():cik=None
        rows.append({'source_index':index,'ticker':symbol,'raw':raw,'target_period_end':target.isoformat() if target else None,
                     'requested_period':'annual','received_at':acquisition['received_at'],
                     'target_status':'unidentified' if target is None else 'past_target' if target<today else 'current_or_future_target',
                     'symbol_matches':matched,'values':values,'reported_currency':currency,'eps_basis':basis,'reported_cik':cik,
                     'valid_ranges_and_counts':counts_valid and ranges_valid,'estimate_strength':None,
                     'measurement_status':'reported_estimate_observation' if matched and target and counts_valid and ranges_valid else 'unqualified_record',
                     'first_publication_at':None,'source_update_frequency':'weekly_provider_documentation_not_observation_freshness'})
    return rows


def identity(row):
    # Dates are estimate target period ends, never the scheduled earnings event date.
    if (row.get('measurement_status')!='reported_estimate_observation' or not row.get('reported_currency')
        or not row.get('reported_cik') or not row.get('eps_basis')):return None
    return (row['ticker'],row['reported_cik'],row['target_period_end'],row['requested_period'],row['reported_currency'],row['eps_basis'])


FIELDS_UNREPORTED='same_request_symbol_and_target_issuer_currency_basis_unreported'


def comparison_key(row):
    """identity(), or the request's own identity when the provider reports none of issuer, currency and EPS basis.

    FMP's annual estimates carry only symbol and target date, so identity() alone never matched and no revision was ever
    recorded. Two receipts of the same request for the same target are the same series; a field reported on one side
    only, or reported differently, still never matches. comparison_scope says which rule was used."""
    key=identity(row)
    if key:return key,'issuer_currency_basis_reported'
    if row.get('measurement_status')!='reported_estimate_observation' or any(k in (row.get('raw') or {}) for k in ('cik','reportedCurrency','currency','epsBasis')):return None,None
    return (row['ticker'],None,row['target_period_end'],row['requested_period'],None,None),FIELDS_UNREPORTED


def looks_like_split(now,old):
    """The whole EPS range moved by one large factor while expected revenue did not: a share split, not a revision."""
    def ratio(k):
        a,b=now.get(k),old.get(k)
        return a/b if a is not None and b is not None and a>0 and b>0 else None
    r=ratio('epsAvg');revenue=ratio('revenueAvg');ends=[ratio('epsLow'),ratio('epsHigh')]
    if r is None or 1/1.4<r<1.4 or None in ends:return False
    return all(abs(x/r-1)<0.1 for x in ends) and (revenue is None or 0.9<revenue<1.1)


def compare(current,previous):
    groups={}
    for old in previous:
        key=comparison_key(old)[0]
        if key:groups.setdefault(key,[]).append(old)
    current_counts={}
    for row in current:
        key=comparison_key(row)[0]
        if key:current_counts[key]=current_counts.get(key,0)+1
    out=[]
    for row in current:
        key,scope=comparison_key(row);matches=groups.get(key,[])
        result={'source_index':row['source_index'],'status':'no_unique_comparable_prior_observation',
                'prior_received_at':None,'eps_change':None,'eps_change_pct_positive_base':None,
                'analyst_count_change':None,'same_analyst_panel_verified':False,'corporate_actions_verified':False}
        if key and current_counts[key]==1 and len(matches)==1:
            prior=matches[0];now_time=clock(row['received_at']);old_time=clock(prior['received_at'])
            if now_time and old_time and old_time<now_time:
                now=row['values']['epsAvg'];old=prior['values']['epsAvg']
                if now is not None and old is not None and looks_like_split(row['values'],prior['values']):
                    result.update(status='possible_share_split_not_compared',prior_received_at=prior['received_at'],comparison_scope=scope)
                elif now is not None and old is not None:
                    delta=number(now-old)
                    result.update(status='observed_same_target_consensus_change',prior_received_at=prior['received_at'],comparison_scope=scope,
                                  eps_change=delta,eps_change_pct_positive_base=number(delta/old*100) if delta is not None and old>0 else None)
                    a=row['values']['numAnalystsEps'];b=prior['values']['numAnalystsEps']
                    result['analyst_count_change']=number(a-b) if a is not None and b is not None else None
        out.append(result)
    return out


def dossier(symbol,acquisition,checked_as_of,previous=None):
    rows=projection(symbol,acquisition,checked_as_of)
    old=projection(symbol,previous,checked_as_of) if previous else []
    return {'ticker':symbol,'acquisition':acquisition,'observations':rows,'comparisons':compare(rows,old),
            'calls_eligible':False,'forecast_qualified':False,'sizing_eligible':False,'execution_eligible':False}


def calendar_capture(raw,received_at,start_date,end_date,min_importance):
    """Retain one complete original response, not a claim of a complete universe."""
    a={'contract':CALENDAR_CONTRACT,'status':'received','received_at':received_at,
       'endpoint':'https://api.polygon.io/benzinga/v1/earnings','start_date':start_date,'end_date':end_date,
       'min_importance':min_importance,'requested_limit':1000,'sort':'date.asc',
       'original_base64':base64.b64encode(raw).decode(),'original_bytes':len(raw),'original_sha256':hashlib.sha256(raw).hexdigest()}
    calendar_projection(a)
    return a


def calendar_original(a):
    if isinstance(a,dict) and a.get('contract')==FMP_CALENDAR_CONTRACT:return fmp_calendar_original(a)
    if not isinstance(a,dict) or a.get('contract')!=CALENDAR_CONTRACT or a.get('status')!='received':
        raise ValueError('Original received calendar required')
    if a.get('endpoint')!='https://api.polygon.io/benzinga/v1/earnings' or type(a.get('requested_limit')) is not int or a['requested_limit']!=1000 or a.get('sort')!='date.asc':
        raise ValueError('Calendar request scope differs')
    start,end=day(a.get('start_date')),day(a.get('end_date'))
    if start is None or end is None or end<start or clock(a.get('received_at')) is None:
        raise ValueError('Calendar dates and receipt clock required')
    if type(a.get('min_importance')) is not int or not 0<=a['min_importance']<=5:
        raise ValueError('Literal calendar importance threshold required')
    raw=base64.b64decode(a['original_base64'],validate=True)
    if type(a.get('original_bytes')) is not int or len(raw)!=a['original_bytes'] or len(raw)>8*1024*1024 or hashlib.sha256(raw).hexdigest()!=a.get('original_sha256'):
        raise ValueError('Whole original calendar bytes differ')
    p=strict(raw)
    if not isinstance(p,dict) or p.get('status')!='OK' or not isinstance(p.get('results'),list) or len(p['results'])>a['requested_limit']:
        raise ValueError('Complete bounded calendar response required')
    if p.get('next_url') is not None and not isinstance(p['next_url'],str):raise ValueError('Invalid calendar continuation declaration')
    return p


def calendar_projection(a):
    if isinstance(a,dict) and a.get('contract')==FMP_CALENDAR_CONTRACT:return fmp_calendar_projection(a)
    p=calendar_original(a);rows=[];excluded=[];start,end=day(a['start_date']),day(a['end_date'])
    for index,value in enumerate(p['results']):
        row=value if isinstance(value,dict) else {};imp=row.get('importance');stamp=day(row.get('date'));reasons=[]
        if not isinstance(value,dict):reasons.append('malformed_record')
        if type(imp) is not int or not 0<=imp<=5:reasons.append('importance_unreported_or_invalid')
        elif imp<a['min_importance']:reasons.append('below_requested_importance')
        if stamp is None:reasons.append('event_date_unreported_or_invalid')
        elif not start<=stamp<=end:reasons.append('outside_requested_event_window')
        if reasons:
            excluded.append({'source_index':index,'reasons':reasons});continue
        rows.append({'source_index':index,'ticker':row.get('ticker'),'company':row.get('company_name'),
            'date':row.get('date'),'session':'—','time':row.get('time'),'session_status':'not_derived_from_provider_clock',
            'date_status':row.get('date_status'),'estimated_eps':row.get('estimated_eps'),'previous_eps':row.get('previous_eps'),
            'estimated_revenue':row.get('estimated_revenue'),'importance':imp,'fiscal_period':row.get('fiscal_period'),
            'fiscal_year':row.get('fiscal_year'),'reported_currency':row.get('currency'),'reported_eps_method':row.get('eps_method'),
            'provider_last_updated':row.get('last_updated')})
    return {'rows':rows,'excluded':excluded,'received_occurrences':len(p['results']),
        'pagination_status':'next_page_unrequested' if p.get('next_url') else 'no_next_page_reported',
        'provider_universe_complete':False,'additional_requests':0,'market_session_qualified':False,
        'importance_definition':'Provider subjective event importance; not forecast confidence or investment rank'}


# FMP forward calendar (2026-12-11, audit item 7). The Benzinga calendar behind Massive is gone (HTTP 403 since the
# plan ended), so the engine stood still from 2026-10-10. FMP's earnings calendar, which the fleet already pays for, is the
# replacement. FMP has no event-importance field, so the admission rule is declared instead of borrowed: a reported
# event is admitted when its symbol is in the fleet universe document (data/universe.json) in a declared cap bucket.
# The universe document is identified by key, generated_at and the SHA-256 of its whole bytes, and only the members
# that appear in this response are retained, so the projection replays from the publication alone.

FMP_ROW_CAP=4000   # FMP answers at most this many rows per request and keeps the LATEST dates, so windows stay short
FMP_WINDOW_DAYS=7


def fmp_calendar_windows(start,end):
    """Consecutive inclusive windows of FMP_WINDOW_DAYS covering start..end."""
    from datetime import timedelta
    out=[];cursor=start
    while cursor<=end:
        stop=min(end,cursor+timedelta(days=FMP_WINDOW_DAYS-1));out.append((cursor.isoformat(),stop.isoformat()));cursor=stop+timedelta(days=1)
    return out


def fmp_calendar_capture(pages,received_at,start_date,end_date,universe_raw,universe_key='data/universe.json'):
    """Retain every complete original FMP response (one per window) plus the identity of the universe that admits its events.
    pages: [(window_start, window_end, raw_bytes)] covering start_date..end_date in order."""
    if isinstance(pages,(bytes,bytearray)):pages=[(start_date,end_date,bytes(pages))]
    response=[]
    for _,_,raw in pages:
        parsed=strict(raw)
        if not isinstance(parsed,list):raise ValueError('FMP calendar response must be a list')
        response.extend(parsed)
    uni=strict(universe_raw)
    stocks=uni.get('stocks') if isinstance(uni,dict) else None
    if not isinstance(stocks,list) or not stocks:raise ValueError('Complete universe document required')
    wanted={row.get('symbol') for row in response if isinstance(row,dict) and isinstance(row.get('symbol'),str)}
    members={}
    for stock in stocks:
        if isinstance(stock,dict) and stock.get('symbol') in wanted:
            members.setdefault(stock['symbol'],[]).append({'cap_bucket':stock.get('cap_bucket'),'market_cap':number(stock.get('market_cap')),'name':stock.get('name')})
    a={'contract':FMP_CALENDAR_CONTRACT,'status':'received','received_at':received_at,'endpoint':FMP_CALENDAR_ENDPOINT,
       'start_date':start_date,'end_date':end_date,'admitted_cap_buckets':list(ADMITTED_CAP_BUCKETS),'row_cap_per_request':FMP_ROW_CAP,
       'universe':{'key':universe_key,'generated_at':uni.get('generated_at'),'sha256':hashlib.sha256(universe_raw).hexdigest(),
                   'bytes':len(universe_raw),'n_stocks':len(stocks),'members_in_response':members},
       'windows':[{'start_date':ws,'end_date':we,'original_base64':base64.b64encode(raw).decode(),'original_bytes':len(raw),
                   'original_sha256':hashlib.sha256(raw).hexdigest()} for ws,we,raw in pages]}
    fmp_calendar_projection(a)
    return a


def _fmp_window_rows(a):
    """[(window, rows)] after verifying every window's whole bytes and that windows tile start..end in order."""
    windows=a.get('windows')
    if not isinstance(windows,list) or not windows:raise ValueError('Calendar windows required')
    out=[];expected=day(a.get('start_date'))
    for w in windows:
        if not isinstance(w,dict):raise ValueError('Calendar window malformed')
        ws,we=day(w.get('start_date')),day(w.get('end_date'))
        if ws is None or we is None or we<ws or ws!=expected:raise ValueError('Calendar windows must tile the requested range')
        raw=base64.b64decode(w['original_base64'],validate=True)
        if type(w.get('original_bytes')) is not int or len(raw)!=w['original_bytes'] or len(raw)>8*1024*1024 or hashlib.sha256(raw).hexdigest()!=w.get('original_sha256'):
            raise ValueError('Whole original calendar bytes differ')
        p=strict(raw)
        if not isinstance(p,list):raise ValueError('Complete bounded calendar response required')
        out.append((w,p));expected=we+__import__('datetime').timedelta(days=1)
    if expected-__import__('datetime').timedelta(days=1)!=day(a.get('end_date')):raise ValueError('Calendar windows must tile the requested range')
    return out


def fmp_calendar_original(a):
    if not isinstance(a,dict) or a.get('contract')!=FMP_CALENDAR_CONTRACT or a.get('status')!='received':
        raise ValueError('Original received calendar required')
    if a.get('endpoint')!=FMP_CALENDAR_ENDPOINT or a.get('admitted_cap_buckets')!=list(ADMITTED_CAP_BUCKETS):
        raise ValueError('Calendar request scope differs')
    start,end=day(a.get('start_date')),day(a.get('end_date'))
    if start is None or end is None or end<start or (end-start).days>120 or clock(a.get('received_at')) is None:
        raise ValueError('Calendar dates and receipt clock required')
    u=a.get('universe')
    if not isinstance(u,dict) or not isinstance(u.get('sha256'),str) or not isinstance(u.get('members_in_response'),dict):
        raise ValueError('Universe identity required')
    return [row for _,rows in _fmp_window_rows(a) for row in rows]


def fmp_calendar_projection(a):
    fmp_calendar_original(a);rows=[];excluded=[];start,end=day(a['start_date']),day(a['end_date'])
    members=a['universe']['members_in_response'];admitted=set(a['admitted_cap_buckets']);cap=a.get('row_cap_per_request')
    located=[];truncated=[]
    for w,page in _fmp_window_rows(a):
        if type(cap) is int and len(page)>=cap:truncated.append({'start_date':w['start_date'],'end_date':w['end_date'],'rows':len(page)})
        located.extend((value,day(w['start_date']),day(w['end_date'])) for value in page)
    p=[value for value,_,_ in located]
    for index,(value,ws,we) in enumerate(located):
        row=value if isinstance(value,dict) else {};symbol=row.get('symbol');stamp=day(row.get('date'));reasons=[]
        entries=members.get(symbol) if isinstance(symbol,str) else None
        if not isinstance(value,dict):reasons.append('malformed_record')
        if not isinstance(symbol,str) or not symbol:reasons.append('symbol_unreported')
        elif not entries:reasons.append('not_in_declared_universe')
        elif len(entries)!=1:reasons.append('ambiguous_universe_membership')
        elif entries[0].get('cap_bucket') not in admitted:reasons.append('below_admitted_cap_bucket')
        if stamp is None:reasons.append('event_date_unreported_or_invalid')
        elif not (start<=stamp<=end and ws<=stamp<=we):reasons.append('outside_requested_event_window')
        if reasons:
            excluded.append({'source_index':index,'reasons':reasons});continue
        member=entries[0]
        rows.append({'source_index':index,'ticker':symbol,'company':member.get('name'),
            'date':row.get('date'),'session':'—','time':None,'session_status':'not_reported_by_provider',
            'date_status':None,'estimated_eps':row.get('epsEstimated'),'previous_eps':None,
            'estimated_revenue':row.get('revenueEstimated'),'importance':None,'cap_bucket':member.get('cap_bucket'),
            'market_cap':member.get('market_cap'),'fiscal_period':None,'fiscal_year':None,'reported_currency':None,
            'reported_eps_method':None,'provider_last_updated':row.get('lastUpdated')})
    return {'rows':rows,'excluded':excluded,'received_occurrences':len(p),
        'pagination_status':'windows_at_row_cap_may_be_incomplete' if truncated else 'every_window_below_row_cap',
        'windows_requested':len(a['windows']),'windows_at_row_cap':truncated,
        'provider_universe_complete':False,'additional_requests':0,'market_session_qualified':False,
        'importance_definition':'FMP reports no event importance; admission is membership of the declared universe in a declared cap bucket, not forecast confidence or investment rank'}
