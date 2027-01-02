"""Price identity, lineage and statistical permission regressions; no network/AWS."""
import copy
import importlib.util
import io
import json
import math
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / 'shared'))
from instrument_identity import resolve_instrument
from outcome_integrity import assess_outcome, finite, pair_return


def mark(price, day, identity='equity:US:AAA'):
    return {'price': price, 'observed_at': f'2026-09-{day:02d}T20:00:00+00:00', 'provider': 'fixture',
            'instrument_id': identity, 'currency': 'USD', 'evidence_sha256': 'a'*64,
            'adjustment_basis': 'split_adjusted_price', 'adjustment_vintage': 'same-fixture-snapshot'}


def outcome():
    return {'signal_type': 'test-engine', 'predicted_dir': 'UP', 'prediction_origin': 'explicit_direction',
            'logged_at': '2026-09-01T12:00:00+00:00', 'window_key': 'day_1',
            'outcome': {'lineage_contract': 'outcome-lineage.v1', 'return_pct': 20,
                        'entry_marks': {'asset': mark(100,2)}, 'marks': {'asset': mark(120,3)}}}


def load(rows=None, allow_fixture_evidence=False):
    class S3:
        def __init__(self): self.objects = {}
        def get_object(self, Bucket, Key): return {'Body': io.BytesIO(self.objects[Key])}
        def put_object(self, Bucket, Key, Body, **kwargs): self.objects[Key] = Body; return {}
    s3 = S3()
    boto = types.ModuleType('boto3')
    boto.client = lambda name, **kw: s3 if name=='s3' else types.SimpleNamespace(put_parameter=lambda **kw:{'Version':1})
    boto.resource = lambda *a,**kw: types.SimpleNamespace(Table=lambda name:types.SimpleNamespace(scan=lambda **kw:{'Items':rows or []}))
    sys.modules['boto3'] = boto
    sys.modules['boto3.dynamodb'] = types.ModuleType('boto3.dynamodb')
    conditions = types.ModuleType('boto3.dynamodb.conditions'); conditions.Attr = object
    sys.modules['boto3.dynamodb.conditions'] = conditions
    secret = types.ModuleType('managed_secret'); secret.managed_secret = lambda *a,**kw:''
    sys.modules['managed_secret'] = secret
    spec = importlib.util.spec_from_file_location('scorecard_test', HERE.parent/'source/lambda_function.py')
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    module.maybe_telegram = lambda *_: (_ for _ in ()).throw(AssertionError('unexpected message'))
    if rows is not None:
        # handler fixtures feed outcome rows directly; the ledger reader is tested on its own below
        module.ledger_outcomes = lambda: iter(rows)
    if allow_fixture_evidence:
        # Statistical/lineage unit fixtures isolate the independent byte parser.
        # The real parser is tested separately against retained original bytes.
        class FixtureVerifier:
            def __init__(self,*a): self.stats={}
            def __call__(self,mark): return [] if mark.get('provider')=='fixture' else ['not_fixture']
        module.PriceEvidenceVerifier=FixtureVerifier
    return module, s3


def test_bitcoin_and_etf_aliases_never_share_identity_or_pricing_route():
    assert resolve_instrument('BTC') is None and resolve_instrument('ETH') is None
    token = resolve_instrument('BTC', 'crypto'); fund = resolve_instrument('BTC', 'etf')
    assert token['instrument_id'] != fund['instrument_id']
    assert token['provider_symbols']['fmp']=='BTCUSD' and fund['provider_symbols']['fmp']=='BTC'
    row=outcome();row['outcome']['entry_marks']['asset']=mark(28.47,2,'equity:US:BTC')
    row['outcome']['marks']['asset']=mark(79899,3,'crypto:BTC/USD')
    check=assess_outcome(row)
    assert not check['verified'] and 'instrument_or_currency_mismatch' in check['reasons']


def test_audited_280543_percent_legacy_gain_is_quarantined_without_mutation():
    row={'signal_type':'eng:crypto-emergence','predicted_dir':'UP','outcome':{'price_at_signal':28.47,'price_at_check':79899,'return_pct':280542.781876,'actual_direction':'UP'}}
    before=copy.deepcopy(row);mod,_=load()
    assert mod.classify(row,'UP')==('quarantined',None) and row==before


def test_known_marks_recompute_direction_and_reject_a_conflicting_return():
    mod,_=load();row=outcome();row['outcome']['actual_direction']='DOWN'
    assert mod.classify(row,'UP',assess_outcome(row,lambda _:[]))==('scored',True)
    row['outcome']['return_pct']=-20
    assert mod.classify(row,'UP')==('quarantined',None)


def test_missing_evidence_vintage_currency_or_forward_entry_is_not_scored():
    for field,value in [('evidence_sha256',None),('adjustment_vintage','different'),('currency','EUR'),('observed_at','2026-08-31T20:00:00Z')]:
        row=outcome();row['outcome']['entry_marks']['asset'][field]=value
        assert not assess_outcome(row)['verified'],field
    row=outcome();row['prediction_origin']='rank_observation'
    assert 'direction_not_explicitly_recorded' in assess_outcome(row)['reasons']


def test_benchmark_requires_the_same_window_and_never_processing_date():
    row=outcome();row['predicted_dir']='OUTPERFORM';oc=row['outcome'];oc['excess_return']=10
    oc['entry_marks']['benchmark']=mark(100,2,'equity:US:SPY');oc['marks']['benchmark']=mark(110,3,'equity:US:SPY')
    oc['checked_at']='2030-01-01T00:00:00Z'
    assert assess_outcome(row,lambda _:[])['verified']
    oc['marks']['benchmark']['observed_at']='2026-09-04T20:00:00Z'
    assert 'asset_benchmark_window_mismatch' in assess_outcome(row)['reasons']


def test_real_large_return_is_not_capped_and_nonfinite_prices_are_invalid():
    a,b=mark(1,2),mark(1000,3)
    value,errors=pair_return(a,b)
    assert not errors and value==99900
    for bad in [float('nan'),float('inf'),True,-1,0]:
        b['price']=bad
        assert pair_return(a,b)[0] is None
    assert finite('Infinity') is None
    assert not assess_outcome({'outcome':{'marks':['bad']}})['verified']


def test_lower_bound_below_45_is_not_evidence_of_underperformance():
    mod,_=load();n=25;hits=15
    lower=mod.wilson_lower(hits,n);upper=1-mod.wilson_lower(n-hits,n)
    assert lower < .45 and mod.status_for(lower,n,upper)=='ACTIVE'
    assert mod.status_for(0,100,1-mod.wilson_lower(100,100))=='DEPRECATED'
    assert mod.status_for(0,100)=='ACTIVE'


def test_full_scan_does_not_stop_at_100000_rows():
    mod,_=load();calls=[]
    def scan(**kw):
        calls.append(kw)
        return {'Items':[None]*100001,'LastEvaluatedKey':{'id':'next'}} if len(calls)==1 else {'Items':[None]}
    mod.ddb=types.SimpleNamespace(Table=lambda _:types.SimpleNamespace(scan=scan))
    assert len(list(mod.scan_outcomes()))==100002 and len(calls)==2


def test_handler_preserves_quarantine_counts_and_cannot_promote_overlapping_samples():
    rows=[outcome() for _ in range(30)]
    rows += [{'signal_type':'bad','predicted_dir':'UP','outcome':{'return_pct':280542.78}}]
    mod,s3=load(rows,allow_fixture_evidence=True);result=mod.lambda_handler({'suppress_alerts':True},None)
    assert result['statusCode']==200
    doc=json.loads(s3.objects['data/signal-scorecard.json'])
    assert doc['n_outcomes_scanned']==31 and doc['n_outcomes_quarantined']==1 and doc['n_outcomes_scored']==30
    assert doc['n_promoted']==doc['alpha']['n_alpha_proven']==0
    assert all(r['performance_multiplier']==1 and not r['sizing_eligible'] for r in doc['scorecard'])
    assert next(r for r in doc['scorecard'] if r['signal_type']=='bad')['hit_rate'] is None
    assert doc['integrity']['scan_complete'] and doc['ssm_ok']


def test_handler_rejects_hash_only_marks_without_a_real_archive():
    mod,s3=load([outcome()]);result=mod.lambda_handler({'suppress_alerts':True},None)
    assert result['statusCode']==200
    doc=json.loads(s3.objects['data/signal-scorecard.json'])
    assert doc['n_outcomes_scored']==0 and doc['n_outcomes_quarantined']==1
    assert doc['integrity']['price_archive_verification_required'] is True
    assert doc['integrity']['price_evidence_checks']['marks_verified']==0


def test_scorecard_reads_the_grade_ledger_and_counts_refused_windows_without_calling_them_misses():
    import gzip
    import grade_ledger as GL
    mod,s3=load()
    try:
        list(mod.ledger_outcomes()); raise AssertionError('a missing ledger must not publish an empty scorecard')
    except (RuntimeError, KeyError):
        pass
    sig=GL.normalize({'signal_id':'eng#ZZZ#1','signal_type':'eng','measure_against':'ZZZ','predicted_direction':'UP',
                      'logged_at':'2026-09-01T12:00:00+00:00','check_windows':['7']})
    row=GL._row(sig,7,status='unscoreable',reason='no_price_history',graded_at='2026-10-01')
    s3.objects[GL.LEDGER_KEY]=GL.encode({'generated_at':'2026-10-01'},[row])
    out=list(mod.ledger_outcomes())
    assert out[0]['grade_status']=='unscoreable' and mod.LEDGER_META['n_rows']==1
    mod.ledger_outcomes=lambda: iter(out)
    result=mod.lambda_handler({'suppress_alerts':True},None)
    card=json.loads(s3.objects['data/signal-scorecard.json'])
    eng=[r for r in card['scorecard'] if r['signal_type']=='eng'][0]
    assert eng['n_scored']==0 and eng['n_quarantined']==1 and eng['quarantine_reasons']=={'ungraded_no_price_history':1}, eng


def _call(st, day, exit_day, up=True, entry=100, end=120, ident='equity:US:AAA', bench=None, window='day_7'):
    at=lambda px,d,i: dict(mark(px,2,i),observed_at=d+'T20:00:00+00:00')
    ret=(end/entry-1)*100
    o={'signal_type':st,'predicted_dir':'UP' if up else 'DOWN','prediction_origin':'explicit_direction','logged_at':day+'T12:00:00+00:00',
       'window_key':window,'outcome':{'lineage_contract':'outcome-lineage.v1','return_pct':ret,
       'entry_marks':{'asset':at(entry,day,ident)},'marks':{'asset':at(end,exit_day,ident)}}}
    if bench:
        o['outcome']['entry_marks']['benchmark']=at(bench[0],day,'equity:US:SPY'); o['outcome']['marks']['benchmark']=at(bench[1],exit_day,'equity:US:SPY')
    return o


def _card(rows):
    mod,s3=load(rows,allow_fixture_evidence=True); mod.lambda_handler({'suppress_alerts':True},None)
    doc=json.loads(s3.objects['data/signal-scorecard.json'])
    return doc,{r['signal_type']:r for r in doc['scorecard']}


def test_a_signal_on_the_index_itself_has_no_excess_and_no_t_value():
    rows=[_call('on_spy','2026-04-%02d'%(1+i%20),'2026-05-%02d'%(1+i%20),ident='equity:US:SPY',entry=100,end=101+i%3,bench=(100,101+i%3)) for i in range(40)]
    doc,c=_card(rows); r=c['on_spy']
    assert r['n_scored']==40 and r['hit_rate']==1.0 and r['calls_on_benchmark_itself']==40
    assert r['alpha_n']==0 and r['alpha_mean_excess_pct'] is None and r['alpha_hit_rate'] is None and r['net_alpha_t_stat'] is None, r
    mod,_=load(); a=mod.alpha_stats([-0.3+1e-17*i for i in range(40)])
    assert a['alpha_t_stat'] is None and a['info_ratio'] is None and a['alpha_p_value'] is None


def test_engines_in_the_excess_test_are_counted_though_none_is_proven():
    rows=[_call('picks','2026-04-%02d'%(1+i%20),'2026-05-%02d'%(1+i%20),end=105+i%4,bench=(100,101)) for i in range(40)]
    doc,c=_card(rows)
    assert doc['alpha']['n_engines_tested']==1 and doc['alpha']['n_alpha_proven']==0 and doc['alpha']['n_descriptive_ahead']==1


def test_one_set_of_calls_under_several_names_is_named_as_one_record():
    base=[('2026-04-%02d'%(1+i),'2026-05-%02d'%(1+i),i%3>0) for i in range(20)]
    rows=[_call(n,a,b,up=u) for n in ('b-call','a-call') for a,b,u in base]
    rows+=[_call('other',a,b,up=not u,end=80) for a,b,u in base]      # same tally, different calls
    doc,c=_card(rows)
    assert c['a-call']['same_record_as']==['b-call'] and c['a-call']['is_copy_of'] is None and c['b-call']['is_copy_of']=='a-call'
    assert c['other']['hits']==c['a-call']['hits'] and c['other']['same_record_as']==[] and doc['n_same_record_copies']==1


def test_calls_that_share_one_stretch_of_market_are_one_period():
    rows=[_call('spring','2026-04-%02d'%(1+i%20),'2026-05-%02d'%(5+i%20),window='day_30') for i in range(180)]
    r=_card(rows)[1]['spring']
    assert r['by_window']['day_30']['n']==180 and r['by_window']['day_30']['n_separate_periods']==1
    assert r['n_separate_periods']==1
    mod,_=load(); w=lambda n,p:{'n':n,'n_separate_periods':p}
    assert mod.record_periods({'day_7':w(183,7),'day_30':w(183,2)})==2 and mod.record_periods({'day_7':w(200,9),'day_90':w(12,1)})==9 and mod.record_periods({})==0
    assert (r['first_call'],r['last_call'],r['n_call_days'],r['n_up_calls'],r['n_down_calls'])==('2026-04-01','2026-04-20',20,180,0)


if __name__=='__main__':
    tests=[(n,f) for n,f in sorted(globals().items()) if n.startswith('test_') and callable(f)]
    for name,fn in tests: fn();print('ok',name)
    print('Scorecard integrity tests passed:',len(tests))
    import subprocess
    subprocess.run([sys.executable,str(HERE.parents[2]/'shared/tests/test_outcome_price_evidence.py')],check=True)
