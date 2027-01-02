"""Run one disjoint part of the reviewed complete share-structure population.

Private source capture only. No current publication, Lambda invocation,
private-account access, signal, notification, AI or schedule mutation.
"""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import json,subprocess,sys,urllib.request
import boto3
from botocore.config import Config
ROOT=Path(__file__).resolve().parents[3]
sys.path[:0]=[str(ROOT/p) for p in ('aws/ops','aws/ops/staged','aws/ops/checks')]
from ops_report import report
from market_runtime_evidence import runtime
from ops_5998_option_population_retained_acceptance import denied_with_retry
import ops_6081_share_structure_retained_baseline as baseline
import ops_6082_share_structure_original_probe as probe
import share_structure_sources as source
import share_structure_campaign as campaign
import financial_statement_campaign as prior_sources

PARENT='chatgpt-share-structure-population-6083'
PLAN_STATUS=source.request_key(PARENT,'plan')
RECOVERY='chatgpt-share-structure-population-recovery-6093'
FAILED_BATCH={'key':source.PRIVATE+'43a3b3ea12ac52acf54b4e13642263919477531d9b0579c3201f8b769e5004f4.bin',
    'sha256':'43a3b3ea12ac52acf54b4e13642263919477531d9b0579c3201f8b769e5004f4','bytes':761}
LIMIT_STATUS=source.request_key('chatgpt-share-structure-quota-check-6092','diagnostic')


def accepted_batch_report(part,state):
    if part==5 and source.sha(source.encode(state))=='21fc7bb69f6a2e26b9c37be1be0dafad4babb485e305a7056777616842a86997':
        # 6117 independently reparsed every retained original and checked both
        # anonymous origins. Only this exact unchanged journal was accepted.
        assert state.get('manifest')=={'key':source.PRIVATE+'cf316cf9205c3d147b0f043556a49f1a73feef5924e74bcc91315e97ea40ff2f.bin',
            'sha256':'cf316cf9205c3d147b0f043556a49f1a73feef5924e74bcc91315e97ea40ff2f','bytes':616939}
        return 'ops_6117_share_structure_part5_retained_verification.md'
    if part==4 and source.sha(source.encode(state))=='5a85840604a7a2a0902c396adaef037bbec39ae9f600dab663a9be490bd3a895':
        # 6086 finished collection but its anonymous HEAD check failed. 6114
        # reparsed those exact originals and retained all access outcomes.
        # Pin the whole unchanged journal, not just an asserted status field.
        assert state.get('manifest')=={'key':source.PRIVATE+'c003e6e2ea41ddd7fad66b08e08a3ba2c7eafb463ff788eb9a20a65a5eacd0ed.bin',
            'sha256':'c003e6e2ea41ddd7fad66b08e08a3ba2c7eafb463ff788eb9a20a65a5eacd0ed','bytes':616857}
        return 'ops_6114_share_structure_part4_retained_verification.md'
    if part==2 and state.get('accepted_by_ops')=='ops_6093_share_structure_sources_recovery':
        assert state.get('recovered_from')==FAILED_BATCH
        return 'ops_6093_share_structure_sources_recovery.md'
    if part==3 and state.get('accepted_by_ops') in ('ops_6099_share_structure_batch3_recovery','ops_6103_share_structure_recovery_acceptance'):
        expected={'key':source.PRIVATE+'88803ebc27d63e2f1f31fa75892815f3e9d76036fe0abf7dad47b13055d0bf5d.bin',
            'sha256':'88803ebc27d63e2f1f31fa75892815f3e9d76036fe0abf7dad47b13055d0bf5d','bytes':184445}
        assert state.get('recovered_from')==expected
        if state['accepted_by_ops']=='ops_6103_share_structure_recovery_acceptance':
            assert state.get('completed_recovery_journal')=={'key':source.PRIVATE+'0bb0bbea859ca6bc6669e76711cc5cf3a7a8a84e2ca3594b521e909ff84b2f2c.bin',
                'sha256':'0bb0bbea859ca6bc6669e76711cc5cf3a7a8a84e2ca3594b521e909ff84b2f2c','bytes':616991}
            assert state.get('manifest')=={'key':source.PRIVATE+'b27a7dae4ccd1a43abd50c1611b893833169da1da6390a16c2078670b51c22fe.bin',
                'sha256':'b27a7dae4ccd1a43abd50c1611b893833169da1da6390a16c2078670b51c22fe','bytes':616752}
            return 'ops_6103_share_structure_recovery_acceptance.md'
        return 'ops_6099_share_structure_batch3_recovery.md'
    return 'ops_'+str(6082+part)+'_share_structure_sources_part_'+str(part)+'.md'


def collection_limits(part):
    if type(part) is not int or not 1<=part<=6:
        raise ValueError('Reviewed source-batch index required')
    return (2.0,5100) if part>=4 else (1.0,3300)


def limited_transport(interval=1.0):
    # Keep the frozen source plan/collector intact, while lowering its maximum
    # request frequency. This uses the same credential, host and source URLs.
    if interval not in (1.0,2.0):raise ValueError('Reviewed request-start interval required')
    rate=source.Rate(interval=interval)
    opener=urllib.request.build_opener(source.NoRedirect())
    def open_one(request,timeout):
        rate.acquire()
        return opener.open(request,timeout=timeout)
    return open_one

PROBE={'key':source.PRIVATE+'69d0590616f29a7d94e50b6c282e9c51e69304d3c607bf34fda0ac42ecf8c8fb.bin',
    'sha256':'69d0590616f29a7d94e50b6c282e9c51e69304d3c607bf34fda0ac42ecf8c8fb','bytes':10286}


def get_plan(client,part,captured):
    try:state=campaign.read_journal(client,PLAN_STATUS)
    except Exception as exc:
        if str(getattr(exc,'response',{}).get('Error',{}).get('Code')) not in ('404','NoSuchKey'):raise
        state=None
    if state:
        if state.get('status')!='complete':raise ValueError('Inspect retained ambiguous source-plan state')
        document=json.loads(source.read(client,state['plan']))
        campaign.specifications(document,part)
        if document['baseline']!=probe.BASELINE or document['probe']!=PROBE or document['accounting']!=probe.ACCOUNTING:
            raise ValueError('Reviewed source-plan origins differ')
        return state['plan'],document
    if part!=1:raise ValueError('Reviewed source plan must precede later batches')
    inventory=json.loads(source.read(client,captured['inventory']))
    assert inventory['candidate_provider_label_count']==1615 and inventory['all_current_rows_conserved']
    document=campaign.plan(inventory['candidate_provider_labels'],probe.BASELINE,PROBE,probe.ACCOUNTING,baseline.now)
    assert document['batches']==6 and document['planned_sources']==11305
    claim={'contract':'capital-structure-plan-request.v1','request_id':PARENT,'status':'claimed',
        'generated_at':document['generated_at'],'planned_sources':11305,'batches':6}
    source.journal(client,PLAN_STATUS,claim,True)
    ref=source.retain(client,source.encode(document))
    source.journal(client,PLAN_STATUS,{**claim,'status':'complete','plan':ref})
    return ref,document


def main(part,recovery=False):
    if type(part) is not int or not 1<=part<=6:raise ValueError('Reviewed population part required')
    name='ops_6093_share_structure_sources_recovery' if recovery else 'ops_'+str(6082+part)+'_share_structure_sources_part_'+str(part)
    s3=boto3.client('s3',region_name='us-east-1',config=Config(max_pool_connections=12,retries={'max_attempts':2}))
    lam,events,scheduler=(boto3.client(service,region_name='us-east-1') for service in ('lambda','events','scheduler'))
    with report(name) as r:
        subprocess.run([sys.executable,str(ROOT/'tests/test_share_structure_campaign.py')],cwd=ROOT,check=True)
        captured=json.loads(source.read(s3,probe.BASELINE));diagnostic=json.loads(source.read(s3,PROBE))
        assert captured['status']=='complete' and diagnostic['status']=='complete' and diagnostic['counts']['complete_sources']==28
        before=runtime(lam,s3,events,scheduler,baseline.FUNCTION);assert before==captured['runtime']
        plan_ref,document=get_plan(s3,part,captured)
        recovery_state=None;recovery_etag=None;canary=None;canary_origin=None
        if recovery:
            assert part==2
            response=s3.get_object(Bucket=source.BUCKET,Key=source.request_key(PARENT,'batch:2'))
            old_raw=campaign.bounded(response['Body'],source.MAX);recovery_etag=response['ETag']
            assert len(old_raw)==FAILED_BATCH['bytes'] and source.sha(old_raw)==FAILED_BATCH['sha256']
            recovery_state=json.loads(old_raw)
            assert recovery_state['status']=='failed' and not recovery_state['captures']
            assert source.read(s3,FAILED_BATCH)==old_raw
            limit_result=campaign.read_journal(s3,LIMIT_STATUS)
            assert limit_result['status']=='complete' and limit_result['outcome']=='single_source_request_recovered' and limit_result['http_status']==200
            assert '**Status:** success' in (ROOT/'aws/ops/reports/latest/ops_6092_share_structure_limit_check.md').read_text(encoding='utf-8')
            canary_origin=source.retain(s3,source.encode(limit_result))
            canary=json.loads(source.read(s3,limit_result['capture']))
            assert canary['http_status']==200 and canary['spec']['url'] in recovery_state['source_errors']
            assert canary['request_id']=='chatgpt-share-structure-quota-check-6092'
            for url in recovery_state['source_errors']:
                failed=campaign.read_journal(s3,source.request_key(PARENT,url))
                assert failed['status']=='failed' and failed['http_status']==429

        # A failed earlier batch is a stop, never permission to skip its names.
        for earlier in range(1,part):
            state=campaign.read_journal(s3,source.request_key(PARENT,'batch:'+str(earlier)))
            assert state['status']=='complete' and state['plan']==plan_ref
            accepted=ROOT/'aws/ops/reports/latest'/accepted_batch_report(earlier,state)
            assert '**Status:** success' in accepted.read_text(encoding='utf-8'), 'Earlier source and privacy acceptance must pass'
        previous=json.loads(prior_sources.read(s3,probe.ACCOUNTING))
        assert previous['status']=='complete'
        def adoption(request):
            if canary and canary['spec']==request:
                return canary,source.read(s3,canary['original']),canary_origin
            existing=diagnostic['captures'].get(request['url'])
            if existing:
                capsule=json.loads(source.read(s3,existing));return capsule,source.read(s3,capsule['original']),PROBE
            existing=previous['captures'].get(request['url'])
            if existing:
                capsule=json.loads(prior_sources.read(s3,existing))
                return capsule,prior_sources.read(s3,capsule['original']),probe.ACCOUNTING
            return None
        env=lam.get_function_configuration(FunctionName=baseline.FUNCTION).get('Environment',{}).get('Variables',{})
        credential=env.get('FMP_API_KEY') or env.get('FMP_KEY')
        if not credential:credential=boto3.client('ssm',region_name='us-east-1').get_parameter(Name='/justhodl/fmp/api-key',WithDecryption=True)['Parameter']['Value']
        request_id=RECOVERY if recovery else PARENT
        interval,budget=collection_limits(part)
        ref,executed=campaign.run_batch(s3,request_id,plan_ref,part,credential,baseline.now,adoption,
            remaining_seconds=budget,transport=limited_transport(interval))
        batch=json.loads(source.read(s3,ref))
        protected={PLAN_STATUS,source.request_key(request_id,'batch:'+str(part)),plan_ref['key'],ref['key'],
            probe.BASELINE['key'],PROBE['key'],probe.ACCOUNTING['key']}
        if recovery:
            protected.update((FAILED_BATCH['key'],LIMIT_STATUS,canary_origin['key'],source.request_key(PARENT,'batch:2')))
        examples={}
        for value in batch['captures'].values():
            capsule=json.loads(source.read(s3,value))
            protected.update((value['key'],capsule['original']['key'],capsule['request_status_key']))
            spec=capsule['spec']
            if part==1 and spec['symbol'] in ('AAPL','BRK-B'):
                rows=source.strict(source.read(s3,capsule['original']))
                fields=('date','symbol','cik','reportedCurrency','period','fiscalYear','filingDate','acceptedDate',
                    'weightedAverageShsOut','weightedAverageShsOutDil','commonStockIssued','commonStockIssuance',
                    'commonStockRepurchased','netCommonStockIssuance','stockBasedCompensation','commonDividendsPaid',
                    'price','marketCap','timestamp','floatShares','outstandingShares','freeFloat','numerator','denominator','splitType')
                examples[spec['url']]={'original':capsule['original'],'source_row':0 if rows else None,
                    'first_reported_row_fields':{field:{'present':field in rows[0],'reported':source.typed(rows[0].get(field))} for field in fields} if rows else {},
                    'example_only_not_population_qualification':True}
        if part==6:
            from share_structure_access_audit import verify
            verify(s3,protected,part,r)
        else:
            def deny(key):
                assert denied_with_retry('https://justhodl.ai/'+key) and denied_with_retry('https://'+source.BUCKET+'.s3.amazonaws.com/'+key)
            with ThreadPoolExecutor(max_workers=6) as pool:
                for _ in pool.map(deny,sorted(protected)):pass
        assert runtime(lam,s3,events,scheduler,baseline.FUNCTION)==before
        if recovery:
            recovered=campaign.read_journal(s3,source.request_key(RECOVERY,'batch:2'))
            assert recovered['status']=='complete' and recovered['manifest']==ref and recovered['plan']==plan_ref
            linked={**recovered,'recovered_from':FAILED_BATCH,'accepted_by_ops':'ops_6093_share_structure_sources_recovery'}
            control=source.request_key(PARENT,'batch:2');body=source.encode(linked)
            s3.put_object(Bucket=source.BUCKET,Key=control,Body=body,ContentType='application/json',CacheControl='no-store',IfMatch=recovery_etag)
            assert campaign.read_journal(s3,control)==linked
        commit=subprocess.check_output(['git','log','-1','--format=%H','--','aws/ops/checks/share_structure_batch_runner.py'],cwd=ROOT,text=True).strip()
        r.kv(source_commit=commit,plan=plan_ref,part=part,batch_manifest=ref,counts=batch['counts'],
            recovery_request_id=RECOVERY if recovery else None,recovered_failed_batch=FAILED_BATCH if recovery else None,
            effective_max_provider_requests_per_second=1.0/interval,collection_budget_seconds=budget,
            original_failed_report_preserved=True,
            source_examples=examples,
            protected_artifacts_checked=len(protected),original_sources_reparsed=True,
            provider_requests_this_run=batch['counts']['provider_requests'] if executed else 0,
            producer_invocations=0,consumer_invocations=0,private_account_reads=0,signal_writes=0,
            public_writes=0,paid_ai_calls=0,notifications_sent=0,schedules_changed=0,
            complete_population_claimed=False,forecast_qualified=False,sizing_qualified=False)
