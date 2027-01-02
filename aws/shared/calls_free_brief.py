"""Source-backed, deterministic Calls brief. No model, credentials or HTTP.

Only the explicit public fields below may enter the public projection. Account
snapshots, positions, notes and arbitrary upstream narratives are never copied.
"""
import math
from datetime import datetime, timezone
from pd_fails_context import project

PUBLIC_KEY = 'data/ai-brief-public.json'
METHOD = 'warehouse_deterministic_v2'
MAX_PUBLICATION_AGE_SECONDS = 26 * 3600


def get(doc, path):
    for key in path.split('.'):
        if not isinstance(doc, dict): return None
        doc = doc.get(key)
    return doc


def finite(value):
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else None


def day(value):
    try: return datetime.strptime(str(value)[:10], '%Y-%m-%d').date().isoformat()
    except (TypeError, ValueError): return None


def period_day(value):
    """Source periods are exact calendar dates, not truncated timestamps/text."""
    if not isinstance(value,str) or len(value)!=10:return None
    result=day(value)
    return result if result==value else None


def publication_clock(value,now):
    """A collector clock is an additional age check, not provider freshness proof."""
    try:
        if not isinstance(value,str) or 'T' not in value:raise ValueError('missing publication time')
        stamp=datetime.fromisoformat(value.replace('Z','+00:00'))
        if stamp.tzinfo is None:raise ValueError('missing publication timezone')
        stamp=stamp.astimezone(timezone.utc);age=(now-stamp).total_seconds()
        return {'source_generated_at':stamp.isoformat(),'source_age_seconds':age,
                'source_clock_status':'future' if age<0 else 'stale' if age>MAX_PUBLICATION_AGE_SECONDS else 'within_age_ceiling',
                'max_source_age_seconds':MAX_PUBLICATION_AGE_SECONDS}
    except (TypeError,ValueError,OverflowError):
        return {'source_generated_at':None,'source_age_seconds':None,'source_clock_status':'unavailable',
                'max_source_age_seconds':MAX_PUBLICATION_AGE_SECONDS}


def build(load, generated_at, liquidity_originals=None, fails_originals=None, ciss_originals=None, tic_originals=None):
    now = datetime.fromisoformat(generated_at.replace('Z','+00:00'))
    if now.tzinfo is None:raise ValueError('brief requires timezone-aware generation time')
    now=now.astimezone(timezone.utc)
    rows, missing, source_clocks = [], [], {}
    def read(key):
        try: doc = load(key)
        except Exception: doc = {}
        if not isinstance(doc, dict): doc = {}
        source_clocks[key] = publication_clock(doc.get('generated_at'),now)
        return doc
    def add(doc, key, field, unit, root, observation=None, frequency='daily', note=None, periods=None):
        value = finite(get(doc, field))
        observed = day(observation)
        q = doc.get('quality') if isinstance(doc.get('quality'),dict) else {}
        status = q.get('status') if q.get('status') in {'fresh','stale','partial','unavailable','unverified'} else 'unverified'
        age = (now.date()-datetime.strptime(observed,'%Y-%m-%d').date()).days if observed else None
        limit = 14 if frequency=='weekly' else 92 if frequency=='monthly' else 5
        if value is None or age is None or age<0: status='unavailable'
        elif age>limit: status='stale'
        collector=source_clocks[key]
        if collector['source_clock_status']=='future':status='unavailable'
        elif status=='fresh' and collector['source_clock_status']!='within_age_ceiling':
            status='stale' if collector['source_clock_status']=='stale' else 'unverified'
        row={'series_id':key+'#'+field,'value':value,'unit':unit,'observation_date':observed,
             'quality_status':status,'frequency':frequency,'root_ids':root,
             'source':key,'role':'monitor_only','calls_eligible':False,**collector,
             'observation_age_days':age,'max_observation_age_days':limit,
             'freshness_basis':'Reported source quality plus observation and collector age ceilings; provider acquisition and release calendar not verified here.'}
        if periods is not None:
            row['component_observation_dates']=periods
            row['measurement_period_basis']='mixed_source_periods'
            complete=all(periods.values())
            future=any(value and value>now.date().isoformat() for value in periods.values())
            row['period_alignment_status']=('future_component_date' if future else 'complete_oldest_date_matches' if complete and observed==min(periods.values())
                else 'incomplete_component_dates' if not complete else 'oldest_date_mismatch')
            if status=='fresh' and row['period_alignment_status']!='complete_oldest_date_matches':
                status=row['quality_status']='unverified'
        if key=='data/liquidity-flow.json' and liquidity_originals is not None:
            verified=liquidity_originals.get('status')=='verified'
            eligible=verified and liquidity_originals.get('current_use',{}).get('eligible') is True
            status=row['quality_status']='unavailable' if value is None else 'fresh' if eligible else 'stale' if verified else 'unverified'
            row['original_source_evidence_verified']=verified
            row['current_original_research_eligible']=eligible
            row['max_observation_age_days']=None
            row['component_max_observation_age_days']={sid:part['max_observation_age_days'] for sid,part in liquidity_originals.get('sources',{}).items()}
            row['freshness_basis']='Complete original-source replay, individual observation ceilings and original acquisition clocks; current-vintage descriptive research only.' if verified else 'Original-source replay unavailable; reported packet values remain unqualified.'
            if verified:
                row['original_packet_canonical_sha256']=liquidity_originals['canonical_packet_sha256']
                row['original_calculation_id']=liquidity_originals['latest_reconstructed']['calculation_id']
                row['original_current_use_issues']=liquidity_originals['current_use']['issues']
        if key=='data/settlement-fails.json' and fails_originals is not None:
            verified=fails_originals.get('status')=='verified'
            scope_id='treasury_incl_tips' if field.startswith('treasury.') else 'ust_ex_tips'
            scope=fails_originals.get('scopes',{}).get(scope_id,{})
            eligible=verified and scope.get('current_use',{}).get('eligible') is True
            status=row['quality_status']='unavailable' if value is None else 'fresh' if eligible else 'stale' if verified else 'unverified'
            row.update(original_source_evidence_verified=verified,current_original_research_eligible=eligible,
                original_scope_id=scope_id,max_observation_age_days=None,
                freshness_basis='Complete FR2004 original replay, exact scope arithmetic, original acquisition and normal weekly release ceiling. Actual publication timing and holidays remain unverified.' if verified else 'FR2004 original-source replay unavailable; reported values remain unqualified.')
            if verified:
                row['original_packet_canonical_sha256']=fails_originals['canonical_packet_sha256']
                row['max_source_age_seconds']=36*3600
                age_seconds=row['source_age_seconds']
                row['source_clock_status']='future' if age_seconds is not None and age_seconds<0 else 'within_age_ceiling' if age_seconds is not None and age_seconds<=36*3600 else 'stale'
                row['original_calculation_id']=scope['latest_calculation']['calculation_id']
                row['original_current_use_issues']=scope['current_use']['issues']
                side='PDFTD-' if field.endswith('ftd_bn') else 'PDFTR-' if field.endswith('ftr_bn') else None
                row['original_observation_ids']=[identity for series,identity in scope['latest_calculation']['original_observations'].items()
                    if identity is not None and (side is None or series.startswith(side))]
        if key=='data/ciss-stress.json' and ciss_originals is not None:
            verified=ciss_originals.get('status')=='verified'
            eligible=verified and ciss_originals.get('current_headline_research_eligible') is True
            status=row['quality_status']='unavailable' if value is None else 'fresh' if eligible else 'stale' if verified else 'unverified'
            row.update(original_source_evidence_verified=verified,current_original_research_eligible=eligible,
                max_observation_age_days=14,frequency='daily',
                freshness_basis='Complete ECB originals, independent calendar and contribution arithmetic, and every required original acquisition clock; descriptive context only.' if verified else 'ECB original-source replay unavailable; reported CISS remains unqualified.')
            if verified:
                row['original_packet_canonical_sha256']=ciss_originals['canonical_packet_sha256']
                row['max_source_age_seconds']=72*3600
                age_seconds=row['source_age_seconds']
                row['source_clock_status']='future' if age_seconds is not None and age_seconds<0 else 'within_age_ceiling' if age_seconds is not None and age_seconds<=72*3600 else 'stale'
                row['original_observation_ids']=[view['latest_occurrence'] for view in ciss_originals['series'].values()]
                row['original_current_use_issues']=sorted({issue for view in ciss_originals['series'].values() for issue in view['current_use']['issues']})
                row['original_reconciliation_status']=ciss_originals['independent_arithmetic']['latest_reconciliation']
        if key=='data/capital-inflows.json' and tic_originals is not None:
            verified=tic_originals.get('status')=='verified'
            eligible=verified and tic_originals.get('current_use',{}).get('eligible') is True
            status=row['quality_status']='unavailable' if value is None else 'fresh' if eligible else 'stale' if verified else 'unverified'
            row.update(original_source_evidence_verified=verified,current_original_research_eligible=eligible,
                max_observation_age_days=None,
                freshness_basis='Complete native CSLT and FRED distribution replay, independent integer transaction arithmetic, original acquisition clocks and nominal release-calendar checks. Initial publication availability remains unverified.' if verified else 'TIC original-source replay unavailable; reported transactions remain unqualified.')
            if verified:
                window=tic_originals['windows']['total']
                row['original_packet_canonical_sha256']=tic_originals['canonical_packet_sha256']
                row['original_calculation_id']=window['calculation_id']
                row['original_observation_ids']=[identity for identity in window['original_observations'].values() if identity is not None]
                row['original_current_use_issues']=tic_originals['current_use']['issues']
        if note: row['note']=note
        rows.append(row)
        if status!='fresh': missing.append(row['series_id'])
    liq_key='data/liquidity-flow.json';liq=read(liq_key)
    periods=None
    liquidity_note='WALCL - WTREGEN - RRPONTSYD. Individual source periods are not qualified by a packet date. Not investable cash or an easing signal.'
    if liq.get('contract')=='liquidity-flow-research.v1':
        dates=get(liq,'current.observation_dates') or {}
        if not isinstance(dates,dict): dates={}
        periods={sid:period_day(dates.get(sid)) for sid in ('WALCL','WTREGEN','RRPONTSYD')}
        liquidity_note=('WALCL Wednesday level '+str(periods['WALCL'] or 'unavailable')+
            '; WTREGEN weekly average ending '+str(periods['WTREGEN'] or 'unavailable')+
            '; RRP daily operation '+str(periods['RRPONTSYD'] or 'unavailable')+
            '. The reported as-of must equal the oldest selected input date; this is not a shared measurement period. '
            'Current-vintage descriptive proxy; not investable cash or an easing signal.')
    if liquidity_originals is not None:
        liquidity_note+=(' Complete retained originals and signed arithmetic reproduced; individual source dates and acquisition clocks govern current research use.'
            if liquidity_originals.get('status')=='verified' else ' Original-source replay unavailable; reported liquidity is unqualified for current research use.')
    add(liq,liq_key,'current.net_liquidity_b','usd_bn',['WALCL','WTREGEN','RRPONTSYD'],
        get(liq,'quality.observation_date') or liq.get('as_of'),note=liquidity_note,periods=periods)
    settlement_key='data/settlement-fails.json';settlement=project(read(settlement_key),now)
    for scope in (settlement,settlement['ust_ex_tips']):
        for field in ('ftd_bn','ftr_bn','combined_bn'):
            keyfield=('treasury.' if scope['scope_id']=='treasury_incl_tips' else 'headline.')+('gross_bn' if field=='combined_bn' and scope['scope_id']=='treasury_incl_tips' else field)
            row={'quality':scope['quality'],'treasury':{'ftd_bn':scope['ftd_bn'],'ftr_bn':scope['ftr_bn'],'gross_bn':scope['combined_bn']},
                 'headline':{'ftd_bn':scope['ftd_bn'],'ftr_bn':scope['ftr_bn'],'combined_bn':scope['combined_bn']}}
            add(row,settlement_key,keyfield,'usd_bn',['FR2004'],scope['as_of'],'weekly',
                'Treasury including TIPS' if scope['scope_id']=='treasury_incl_tips' else 'Treasury excluding TIPS; overlaps the including-TIPS scope')
    key='data/ciss-stress.json';ciss=read(key)
    add(ciss,key,'ea_composite','index_0_1',['ECB:CISS'],ciss.get('ea_composite_date'),
        note='ECB daily composite and six reported contributions share one measurement system. Index points are not crisis probability; no independent votes or portfolio size.')
    key='data/capital-inflows.json';tic=read(key)
    add(tic,key,'headline.foreign_net_into_us_lt_12mo_b','usd_bn',['US_TREASURY:TIC'],tic.get('data_asof'),'monthly',
        'Rolling twelve-month securities transactions, not valuation changes or a forecast of asset buying.')
    key='data/auction-crisis.json';auction=read(key)
    add(auction,key,'composite_score','score_0_100',['US_TREASURY:AUCTIONS'],get(auction,'freshness.latest_auction_date'),
        note='Demand monitoring score; not a probability of default or a failed auction.')
    key='data/risk-regime.json';risk=read(key)
    add(risk,key,'risk_regime_score','score_minus100_plus100',['COMPOSITE:UNMAPPED'],get(risk,'quality.observation_date'),
        note='Composite; shared roots are not yet fully mapped. It receives no independent vote.')
    key='data/market-extremes.json';extremes=read(key)
    add(extremes,key,'scores.top_risk','score_0_100',['COMPOSITE:UNMAPPED'],get(extremes,'quality.observation_date'),
        note='Monitoring score, not a dated market-top prediction or a Calls vote.')
    available=[r for r in rows if r['value'] is not None]
    fresh=[r for r in rows if r['quality_status']=='fresh']
    lines=['# Source-backed market brief','',
        'Generated '+generated_at+'. Deterministic warehouse synthesis; no model API calls.',
        '', '## DATA TAPE']
    for r in rows:
        value=str(r['value']) if r['value'] is not None else 'unavailable'
        lines.append('- '+r['series_id']+': '+value+' '+r['unit']+'; observation '+str(r['observation_date'] or 'unavailable')+'; quality '+r['quality_status']+
            '; source publication '+str(r['source_generated_at'] or 'unavailable')+' ('+r['source_clock_status']+').')
    lines += ['', '## OBSERVATIONS',
        '- '+str(len(fresh))+' of '+str(len(rows))+' displayed fields have a fresh observation contract. This is field coverage, not independent evidence or predictive accuracy.',
        '- Treasury gross and UST ex-TIPS are overlapping scopes. FTD and FTR are two-sided settlement reports; neither scope measures unique defaults, new inflows or central-bank injection.',
        '- Liquidity: '+liquidity_note,
        '- TIC is lagged securities transactions. Private/official holder composition must be inspected before interpreting its total.',
        '', '## DISAGREEMENTS',
        '- Low systemic-stress readings and a high market-extremes score can describe different risks. They must remain separate; this compiler does not choose a trade from unvalidated weights.',
        '- Composites may reuse the same series. Six settlement fields all share FR2004; they do not become six independent votes.',
        '', '## DATA LIMITATIONS',
        '- '+str(len(missing))+' fields are stale, incomplete or unverified. Missing observation dates are shown explicitly; publication time is never substituted.',
        '- Source publication must also be dated and not future. Liquidity, TIC and typed-only inputs use a 26-hour collector ceiling; original-bound FR2004 uses 36 hours and CISS uses 72 hours. Each original-source family also checks its own observations and release policy. Collector age alone does not verify provider release timing.',
        '- No allocation model or out-of-sample edge is validated here. All fields are monitor-only, even when fresh. No target exposure, probability or position size is inferred.',
        '', '## WATCH CONDITIONS',
        '- Reassess when the named source observations change, their dates advance, or upstream quality deteriorates.',
        '- Any future allocation change requires eligible independent evidence, a validated model and a separately enforced risk limit.',
        '', '## DECISION STATUS', '**DECISIVE CALL: WAIT**',
        'Abstain from new allocation guidance. WAIT does not mean sell existing positions or override independent risk controls.']
    result={'version':'3.5','generated_at':generated_at,'generation_method':METHOD,
        'model':None,'paid_api_calls':0,'brief_md':'\n'.join(lines)+'\n',
        'evidence':rows,'coverage':{'fields':len(rows),'available':len(available),'fresh':len(fresh),'eligible_votes':0},
        'quality':{'status':'partial' if missing else 'fresh','missing':missing},
        'call_verb':'WAIT','decision_eligible':False,'sizing_eligible':False,
        'abstain_on_error':True,'visibility':'public_projection'}
    if not available: result['error']='no_public_observations'
    return result
