"""Annual forecast targets, received-snapshot changes and rating actions stay separate."""
from datetime import date, datetime, timezone
from decimal import Decimal
import base64
import hashlib
import json
import math
import re

CONTRACT = 'eps-target-observations.v1'
BASELINE_CONTRACT = 'eps-estimate-baselines.v1'
BASELINE_LIMIT = 100000
ESTIMATE_SOURCE_PREFIX = 'data/eps-revision-velocity/sources/'
FIELDS = {'epsAvg': 'estimatedEpsAvg', 'epsLow': 'estimatedEpsLow', 'epsHigh': 'estimatedEpsHigh',
          'revenueAvg': 'estimatedRevenueAvg', 'revenueLow': 'estimatedRevenueLow', 'revenueHigh': 'estimatedRevenueHigh',
          'numAnalystsEps': 'numberAnalystEstimatedEps', 'numAnalystsRevenue': 'numberAnalystsEstimatedRevenue'}


def number(value):
    if type(value) not in (int, float): return None
    try: return value if math.isfinite(value) and abs(value) <= 2**53-1 else None
    except OverflowError: return None


def strict(raw):
    def pairs(items):
        out = {}
        for key, value in items:
            if key in out: raise ValueError('Duplicate JSON member')
            out[key] = value
        return out
    def real(value):
        out = float(value)
        if not math.isfinite(out) or (out == 0 and Decimal(value) != 0): raise ValueError('Unrepresentable JSON number')
        return out
    def constant(_): raise ValueError('Nonfinite JSON')
    return json.loads(raw.decode('utf-8'), object_pairs_hook=pairs, parse_float=real, parse_constant=constant)


def day(value):
    try:
        if not isinstance(value, str) or len(value) != 10: return None
        out = date.fromisoformat(value)
        return out if out.isoformat() == value else None
    except ValueError: return None


def clock(value):
    try:
        if not isinstance(value, str): return None
        out = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return out.astimezone(timezone.utc) if out.tzinfo else None
    except ValueError: return None


def envelope(raw, endpoint, received_at):
    if clock(received_at) is None: raise ValueError('UTC receipt clock required')
    out = {'status': 'received', 'endpoint': endpoint, 'received_at': received_at,
           'original_base64': base64.b64encode(raw).decode(), 'original_sha256': hashlib.sha256(raw).hexdigest(), 'original_bytes': len(raw)}
    try: strict(raw)
    except (ValueError, UnicodeError, RecursionError): out['status'] = 'invalid_original'
    return out


def original(acquisition):
    if acquisition.get('status') not in ('received', 'invalid_original'): return None
    raw = base64.b64decode(acquisition['original_base64'], validate=True)
    if (type(acquisition.get('original_bytes')) is not int or len(raw) != acquisition['original_bytes']
            or hashlib.sha256(raw).hexdigest() != acquisition['original_sha256']): raise ValueError('Whole source bytes differ')
    try: parsed = strict(raw)
    except (ValueError, UnicodeError, RecursionError):
        if acquisition['status'] == 'invalid_original': return None
        raise
    if acquisition['status'] == 'invalid_original': raise ValueError('Invalid-original classification differs')
    return parsed


def symbol(value):
    if not isinstance(value, str): return None
    value = value.strip().upper()
    return value if re.fullmatch(r'[A-Z0-9][A-Z0-9.\-]{0,19}', value) else None


def universe(captures, backup, limit):
    if type(limit) is not int or limit < 1 or limit > 500: raise ValueError('Bounded original request limit required')
    occurrences = []; unique = []; indices = {}; source_populations = []
    def add(raw, key, pointer):
        item = raw if isinstance(raw, dict) else {}
        candidate = symbol(item.get('symbol', item.get('ticker')))
        if candidate and candidate not in indices:
            indices[candidate] = len(unique); unique.append(candidate)
        index = indices.get(candidate)
        occurrences.append({'source_key': key, 'source_pointer': pointer, 'reported_symbol': item.get('symbol', item.get('ticker')),
                            'request_symbol': candidate, 'request_index': index if index is not None and index < limit else None,
                            'status': 'invalid_symbol' if candidate is None else 'selected' if index < limit else 'outside_original_request_cap'})
    for capture in captures:
        p = original(capture); key = capture['endpoint']
        if not isinstance(p, dict):
            source_populations.append({'key': key, 'status': 'unavailable_or_non_object', 'source_field': None, 'occurrences': None})
            continue
        field = 'stocks' if key == 'data/universe.json' else next((k for k in ('rows', 'stocks', 'data') if isinstance(p.get(k), list) and p[k]), 'rows')
        values = p.get(field)
        source_populations.append({'key': key, 'status': 'received_population' if isinstance(values,list) else 'missing_expected_population',
                                   'source_field': field, 'occurrences': len(values) if isinstance(values,list) else None})
        if isinstance(values, list):
            for i, row in enumerate(values): add(row, key, '/'+field+'/'+str(i))
    for i, item in enumerate(backup): add({'symbol': item}, 'legacy_static_backup', '/'+str(i))
    return {'occurrences': occurrences, 'source_populations': source_populations, 'distinct_request_symbols': unique, 'selected_symbols': unique[:limit],
            'request_limit': limit, 'historical_index_membership_verified': False}


def estimates(requested, acquisition, checked_as_of):
    today = day(checked_as_of)
    if today is None: raise ValueError('Explicit check date required')
    parsed = original(acquisition)
    if not isinstance(parsed, list): return []
    output = []
    for i, raw in enumerate(parsed):
        item = raw if isinstance(raw, dict) else {}; target = day(item.get('date')); values = {}; origins = {}; issues = []
        for field, alias in FIELDS.items():
            supplied = [k for k in (field, alias) if k in item]
            origins[field] = supplied
            values[field] = number(item.get(supplied[0])) if len(supplied) == 1 else None
            if len(supplied) > 1: issues.append('ambiguous_alias:'+field)
            if supplied and values[field] is None: issues.append('invalid_numeric:'+field)
        for field in ('numAnalystsEps', 'numAnalystsRevenue'):
            value = values[field]
            if value is not None and (value < 0 or int(value) != value): issues.append('invalid_count:'+field)
        for lo, avg, hi in (('epsLow','epsAvg','epsHigh'), ('revenueLow','revenueAvg','revenueHigh')):
            low, value, high = (values[k] for k in (lo, avg, hi))
            if ((low is not None and high is not None and low > high) or
                (value is not None and low is not None and value < low) or
                (value is not None and high is not None and value > high)): issues.append('inconsistent_range:'+avg)
        if values['epsAvg'] is None and values['revenueAvg'] is None: issues.append('forecast_average_missing')
        if item.get('symbol') != requested: issues.append('issuer_symbol_unresolved')
        if target is None: issues.append('target_date_invalid')
        if 'period' in item and item['period'] not in ('annual', 'FY'):
            issues.append('reported_period_conflicts_with_annual_request')
        currency = item.get('reportedCurrency', item.get('currency'))
        if 'reportedCurrency' in item and 'currency' in item and item['reportedCurrency'] != item['currency']:
            issues.append('conflicting_currency_fields')
        if not isinstance(currency, str) or not re.fullmatch(r'[A-Z]{3}', currency): currency = None
        issuer = item.get('cik')
        issuer = issuer.zfill(10) if isinstance(issuer, str) and re.fullmatch(r'\d{1,10}', issuer) and int(issuer) else None
        basis = item.get('epsBasis'); basis = basis.strip() if isinstance(basis, str) and basis.strip() else None
        output.append({'source_index': i, 'raw': raw, 'ticker': requested, 'target_period_end': target.isoformat() if target else None,
                       'target_status': 'unidentified' if target is None else 'past_target' if target < today else 'current_or_future_target',
                       'requested_period': 'annual', 'received_at': acquisition['received_at'], 'values': values, 'value_fields': origins,
                       'reported_cik': issuer, 'reported_currency': currency, 'eps_basis': basis, 'issues': issues,
                       'measurement_status': 'reported_forecast_observation' if not issues else 'unqualified_record',
                       'first_publication_at': None, 'provider_documented_update_frequency': 'weekly'})
    return output


def identity(row):
    if row['measurement_status'] != 'reported_forecast_observation' or not all(row[k] for k in ('reported_cik','reported_currency','eps_basis')): return None
    return (row['ticker'],row['reported_cik'],row['reported_currency'],row['eps_basis'],row['target_period_end'],row['requested_period'])


FIELDS_UNREPORTED='same_request_symbol_and_target_issuer_currency_basis_unreported'


def comparison_key(row):
    """identity(), or the request's own identity when the provider reports none of issuer, currency and EPS basis.

    FMP's annual estimates carry only symbol and target date, so identity() alone never matched and no revision was ever
    recorded. Two receipts of the same request for the same target are the same series; a field reported on one side
    only, or reported differently, still never matches. comparison_scope says which rule was used."""
    key=identity(row)
    if key:return key,'issuer_currency_basis_reported'
    if row.get('measurement_status')!='reported_forecast_observation' or any(k in (row.get('raw') or {}) for k in ('cik','reportedCurrency','currency','epsBasis')):return None,None
    return (row['ticker'],None,row['target_period_end'],row['requested_period'],None,None),FIELDS_UNREPORTED


def looks_like_split(now,old):
    """The whole EPS range moved by one large factor while expected revenue did not: a share split, not a revision."""
    def ratio(k):
        a,b=now.get(k),old.get(k)
        return a/b if a is not None and b is not None and a>0 and b>0 else None
    r=ratio('epsAvg');revenue=ratio('revenueAvg');ends=[ratio('epsLow'),ratio('epsHigh')]
    if r is None or 1/1.4<r<1.4 or None in ends:return False
    return all(abs(x/r-1)<0.1 for x in ends) and (revenue is None or 0.9<revenue<1.1)


def compare(current, previous):
    out = []
    for row in current:
        key, scope = comparison_key(row); matches = [r for r in previous if key and comparison_key(r)[0] == key]
        unique = sum(comparison_key(r)[0] == key for r in current) == 1 if key else False
        result = {'source_index': row['source_index'], 'prior_source_index': None, 'prior_received_at': None,
                  'eps_change': None, 'eps_change_pct_positive_base': None, 'analyst_count_change': None,
                  'status': 'no_unique_comparable_prior_target', 'same_analyst_panel_verified': False, 'corporate_actions_verified': False}
        if unique and len(matches) == 1:
            prior = matches[0]; first = clock(prior['received_at']); last = clock(row['received_at'])
            old = prior['values']['epsAvg']; new = row['values']['epsAvg']
            if first and last and first < last and old is not None and new is not None and looks_like_split(row['values'], prior['values']):
                result.update(status='possible_share_split_not_compared', prior_source_index=prior['source_index'], prior_received_at=prior['received_at'],
                              comparison_scope=scope)
            elif first and last and first < last and old is not None and new is not None:
                delta = number(new-old)
                if delta is not None:
                    a, b = row['values']['numAnalystsEps'], prior['values']['numAnalystsEps']
                    result.update(status='observed_same_target_consensus_change', prior_source_index=prior['source_index'], prior_received_at=prior['received_at'], comparison_scope=scope,
                                  eps_change=delta, eps_change_pct_positive_base=number(delta/old*100) if old > 0 else None,
                                  analyst_count_change=number(a-b) if a is not None and b is not None else None)
        out.append(result)
    return out


def ratings(requested, acquisition, checked_as_of):
    today = day(checked_as_of)
    if today is None: raise ValueError('Explicit check date required')
    parsed = original(acquisition)
    if not isinstance(parsed, list): return []
    output = []
    for i, raw in enumerate(parsed):
        item = raw if isinstance(raw, dict) else {}; dated = day(item.get('date')); issues = []
        if item.get('symbol') != requested: issues.append('issuer_symbol_unresolved')
        if dated is None or dated > today: issues.append('date_invalid_or_future')
        output.append({'source_index': i, 'raw': raw, 'reported_action': item.get('action'),
                       'reported_date': item.get('date'), 'grading_company': item.get('gradingCompany'),
                       'previous_grade': item.get('previousGrade'), 'new_grade': item.get('newGrade'),
                       'status': 'reported_rating_record' if not issues else 'unqualified_record', 'issues': issues,
                       'earnings_revision_breadth': None, 'independent_analyst_identity_verified': False})
    return output


def dossier(requested, acquisitions, checked_as_of, prior_acquisitions=None):
    by_endpoint = {a['endpoint']: a for a in acquisitions}
    if len(by_endpoint) != len(acquisitions): raise ValueError('Repeated acquisition endpoint')
    est = by_endpoint.get('analyst-estimates', {'status':'not_requested'})
    prior = next((a for a in (prior_acquisitions or []) if a['endpoint'] == 'analyst-estimates'), {'status':'not_requested'})
    rows = estimates(requested, est, checked_as_of); old = estimates(requested, prior, checked_as_of)
    quote = original(by_endpoint.get('quote', {'status':'not_requested'}))
    return {'ticker': requested, 'acquisitions': acquisitions, 'quote_records': quote if isinstance(quote, list) else [],
            'source_population_status': {k: 'received_array' if isinstance(original(a),list) else 'received_non_array' if a.get('status') == 'received' else a.get('status') for k,a in by_endpoint.items()},
            'estimate_observations': rows, 'same_target_comparisons': compare(rows, old),
            'rating_observations': ratings(requested, by_endpoint.get('grades', {'status':'not_requested'}), checked_as_of),
            'source_family': 'FMP annual analyst estimates; shared with Estimate Revisions',
            'independent_evidence_eligible': False, 'forecast_qualified': False, 'calls_eligible': False,
            'sizing_eligible': False, 'execution_eligible': False, 'call': None, 'score': None,
            'revision_velocity_60d': None, 'revision_acceleration': None, 'ratings_revision_breadth': None}


def estimate_descriptor(ticker, acquisition):
    """A received array is a comparison candidate, not qualified issuer evidence."""
    if not isinstance(acquisition, dict) or acquisition.get('endpoint') != 'analyst-estimates':
        raise ValueError('Explicit annual estimate acquisition required')
    if acquisition.get('status') != 'received' or not isinstance(original(acquisition), list): return None
    descriptor = {'ticker': ticker, 'endpoint': 'analyst-estimates', 'received_at': acquisition.get('received_at'),
                  'original_ref': {'key': ESTIMATE_SOURCE_PREFIX+acquisition['original_sha256']+'.json',
                                   'sha256': acquisition['original_sha256'], 'bytes': acquisition['original_bytes']}}
    validate_estimate_descriptor(descriptor)
    return descriptor


def validate_estimate_descriptor(value, before=None):
    if not isinstance(value, dict) or set(value) != {'ticker','endpoint','received_at','original_ref'}:
        raise ValueError('Complete typed estimate descriptor required')
    if not value.get('ticker') or symbol(value['ticker']) != value['ticker'] or value['endpoint'] != 'analyst-estimates':
        raise ValueError('Original requested ticker and endpoint required')
    received = clock(value.get('received_at'))
    if received is None or (before is not None and (clock(before) is None or received > clock(before))):
        raise ValueError('Retained estimate receipt clock invalid')
    ref = value.get('original_ref')
    if (not isinstance(ref, dict) or set(ref) != {'key','sha256','bytes'} or
            not isinstance(ref.get('sha256'), str) or not re.fullmatch(r'[a-f0-9]{64}', ref['sha256']) or
            ref.get('key') != ESTIMATE_SOURCE_PREFIX+ref['sha256']+'.json' or
            type(ref.get('bytes')) is not int or not 0 < ref['bytes'] <= 256*1024):
        raise ValueError('Only whole bounded owned estimate source references permitted')
    return value


def estimate_source_envelope(descriptor, raw):
    validate_estimate_descriptor(descriptor); ref = descriptor['original_ref']
    if not isinstance(raw, bytes) or len(raw) != ref['bytes'] or hashlib.sha256(raw).hexdigest() != ref['sha256']:
        raise ValueError('Complete retained estimate source differs')
    a = envelope(raw, 'analyst-estimates', descriptor['received_at'])
    if a['status'] != 'received' or not isinstance(original(a), list):
        raise ValueError('Retained original estimate array required')
    return a


def baseline_catalogue(entries):
    if not isinstance(entries, list) or len(entries) > BASELINE_LIMIT:
        raise ValueError('Complete estimate catalogue exceeds declared bound')
    seen = set()
    for entry in entries:
        validate_estimate_descriptor(entry)
        if entry['ticker'] in seen: raise ValueError('Ambiguous retained ticker baseline')
        seen.add(entry['ticker'])
    return {'contract': BASELINE_CONTRACT, 'entries': sorted(entries, key=lambda r:r['ticker']),
            'identity': 'Requested ticker only; issuer, currency, EPS basis and target must still match original records',
            'meaning': 'Last received annual-estimate array; an empty received array replaces the previous candidate',
            'retained_clocks_are_not_refreshed': True, 'retired_tickers_retained': True, 'maximum_entries': BASELINE_LIMIT}


def previous_estimate_baselines(previous):
    """Return retained descriptors and only the inline sources needing bootstrap."""
    if not previous or previous.get('measurement_contract') != CONTRACT: return {}, {}
    stamp = previous.get('generated_at')
    if clock(stamp) is None: raise ValueError('Prior publication clock required for baseline ancestry')
    catalogue = previous.get('estimate_baselines')
    if catalogue is not None:
        if (not isinstance(catalogue, dict) or catalogue.get('retained_clocks_are_not_refreshed') is not True
                or catalogue.get('retired_tickers_retained') is not True or type(catalogue.get('maximum_entries')) is not int
                or catalogue != baseline_catalogue(catalogue.get('entries'))):
            raise ValueError('Complete recognized prior baseline catalogue required')
        for entry in catalogue['entries']: validate_estimate_descriptor(entry, stamp)
        return {entry['ticker']: entry for entry in catalogue['entries']}, {}
    records = previous.get('request_records')
    if not isinstance(records, list): raise ValueError('Whole prior request population required')
    entries = {}; sources = {}; seen = set()
    for row in records:
        if not isinstance(row, dict) or not isinstance(row.get('acquisitions'), list): raise ValueError('Whole prior acquisition population required')
        ticker = row.get('ticker')
        if not ticker or symbol(ticker) != ticker or ticker in seen: raise ValueError('Unique original requested ticker required')
        seen.add(ticker); candidates = [a for a in row['acquisitions'] if isinstance(a, dict) and a.get('endpoint') == 'analyst-estimates']
        if len(candidates) > 1: raise ValueError('Ambiguous prior annual source')
        descriptor = estimate_descriptor(ticker, candidates[0]) if candidates else None
        if descriptor:
            validate_estimate_descriptor(descriptor, stamp); entries[ticker] = descriptor
            sources[descriptor['original_ref']['key']] = candidates[0]
    baseline_catalogue(list(entries.values()))
    return entries, sources


def merge_estimate_baselines(previous_entries, records, started_at, published_at):
    if clock(started_at) is None or clock(published_at) is None or clock(published_at) < clock(started_at):
        raise ValueError('Ordered collection clocks required')
    baseline_catalogue(list(previous_entries.values())); merged = dict(previous_entries); seen = set()
    for row in records:
        ticker = row['ticker']
        if ticker in seen: raise ValueError('Repeated selected ticker cannot replace a baseline')
        seen.add(ticker); candidates = [a for a in row['acquisitions'] if a.get('endpoint') == 'analyst-estimates']
        if len(candidates) > 1: raise ValueError('Ambiguous current annual source')
        descriptor = estimate_descriptor(ticker, candidates[0]) if candidates else None
        if descriptor is None: continue
        received = clock(descriptor['received_at'])
        if not clock(started_at) <= received <= clock(published_at): raise ValueError('Current annual source outside collection clocks')
        prior = merged.get(ticker)
        if prior and received <= clock(prior['received_at']): raise ValueError('New baseline must be later than its retained predecessor')
        merged[ticker] = descriptor
    return baseline_catalogue(list(merged.values()))


ACQUISITION_CONTRACT='eps-acquisition-progress.v1'
UNATTEMPTED='not_attempted_runtime_rate_or_size_limit'


def selected_symbols(values):
    if (not isinstance(values,list) or any(not v or symbol(v)!=v for v in values)
            or len(values)!=len(set(values)) or len(values)>500):
        raise ValueError('Complete unique bounded selected ticker population required')
    return values


def _acquisition_plan(selected,planned,reason):
    selected_symbols(selected);selected_symbols(planned)
    if not set(planned)<=set(selected):raise ValueError('Planned tickers outside original selected population')
    if reason not in ('initial_selected_population','resume_prior_unattempted','resume_remaining_selected','previous_cycle_complete_or_retired'):
        raise ValueError('Recognized acquisition plan reason required')
    indices={ticker:i for i,ticker in enumerate(selected)}
    return {'contract':ACQUISITION_CONTRACT,'plan_reason':reason,'planned_symbols':planned,
            'planned_request_indices':[indices[ticker] for ticker in planned],
            'identity':'Original selected requested ticker; not legal-security identity',
            'original_selected_population_order_preserved':True,'request_order_is_rank':False}


def acquisition_progress(plan,visited,stop_reason,total_bytes):
    if (not isinstance(visited,list) or any(type(i) is not int for i in visited)
            or visited!=plan['planned_request_indices'][:len(visited)] or type(total_bytes) is not int or total_bytes<0
            or stop_reason not in ('planned_window_complete','runtime_reserve','source_byte_budget','provider_rate_limit','provider_authorization_error')):
        raise ValueError('Exact attempted prefix and acquisition stop required')
    remaining=plan['planned_symbols'][len(visited):]
    if remaining and stop_reason=='planned_window_complete':raise ValueError('Incomplete plan requires its actual stop reason')
    return {**plan,'visited_request_indices':visited,'remaining_symbols':remaining,'stop_reason':stop_reason,
            'retained_provider_bytes':total_bytes,'cycle_complete':not remaining,
            'visited_occurrences':len(visited),'pending_occurrences':len(remaining),
            'visited_is_not_successful_provider_response':True,'cycle_scope':'Existing selected request cap only; not the whole source universe'}


def validate_acquisition_progress(selected,records,progress):
    selected_symbols(selected)
    if not isinstance(records,list) or len(records)!=len(selected):raise ValueError('Whole selected request inventory required')
    outcomes=[]
    for i,(ticker,row) in enumerate(zip(selected,records)):
        if not isinstance(row,dict) or row.get('ticker')!=ticker or type(row.get('request_index')) is not int or row['request_index']!=i:
            raise ValueError('Original selected request coordinates differ')
        group=row.get('acquisitions')
        if not isinstance(group,list) or not group or not isinstance(group[0],dict) or group[0].get('endpoint')!='quote' or not isinstance(group[0].get('status'),str):
            raise ValueError('Original quote request outcome required')
        outcomes.append(group[0].get('status')!=UNATTEMPTED)
    if progress is None:return [ticker for ticker,visited in zip(selected,outcomes) if not visited]
    if not isinstance(progress,dict) or progress.get('contract')!=ACQUISITION_CONTRACT:raise ValueError('Recognized complete acquisition progress required')
    if (any(type(progress.get(k)) is not int for k in ('visited_occurrences','pending_occurrences','retained_provider_bytes'))
            or type(progress.get('cycle_complete')) is not bool or progress.get('visited_is_not_successful_provider_response') is not True
            or progress.get('original_selected_population_order_preserved') is not True or progress.get('request_order_is_rank') is not False
            or not isinstance(progress.get('planned_request_indices'),list) or any(type(i) is not int for i in progress['planned_request_indices'])):
        raise ValueError('Literal progress counters, coordinates and flags required')
    plan=_acquisition_plan(selected,progress.get('planned_symbols'),progress.get('plan_reason'))
    visited=progress.get('visited_request_indices')
    expected=acquisition_progress(plan,visited,progress.get('stop_reason'),progress.get('retained_provider_bytes'))
    if progress!=expected:raise ValueError('Complete acquisition progress partition differs')
    if [i in set(visited) for i in range(len(selected))]!=outcomes:raise ValueError('Attempted progress and original outcomes differ')
    total=sum(a.get('original_bytes',0) for row in records for a in row['acquisitions'])
    if type(total) is not int or total!=progress['retained_provider_bytes']:raise ValueError('Whole provider response byte accounting differs')
    statuses=[a.get('status') for row in records for a in row['acquisitions']];reason=progress['stop_reason']
    if (reason=='provider_authorization_error' and 'authorization_unavailable' not in statuses
            or reason=='provider_rate_limit' and ('rate_limited' not in statuses or 'authorization_unavailable' in statuses)
            or reason=='source_byte_budget' and total<12*1024*1024):raise ValueError('Acquisition stop conflicts with received outcomes')
    return progress['remaining_symbols']


def acquisition_plan(selected,previous):
    selected_symbols(selected);pending=selected;reason='initial_selected_population'
    if isinstance(previous,dict) and previous.get('measurement_contract')==CONTRACT:
        old=selected_symbols((previous.get('universe_membership') or {}).get('selected_symbols'))
        progress=previous.get('acquisition_progress')
        pending=validate_acquisition_progress(old,previous.get('request_records'),progress)
        old_set=set(old);current_set=set(selected)
        pending=[ticker for ticker in pending if ticker in current_set]+[ticker for ticker in selected if ticker not in old_set]
        reason='resume_remaining_selected' if progress is not None else 'resume_prior_unattempted'
        if not pending:pending=selected;reason='previous_cycle_complete_or_retired'
    return _acquisition_plan(selected,pending,reason)
