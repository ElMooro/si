"""Complete source retention, sequential shard replay and conditional publication."""
from datetime import datetime, timezone
from pathlib import Path
import gzip, hashlib, io, json, re, sys, time
import fifx_model as model
import fifx_candidate as arithmetic
import fifx_catalog as catalog
import fifx_fred as fred
import fifx_originals as originals
import fifx_timezones as timezones
import verify_fifx_arithmetic as independent
import fifx_acquire as acquisition
import fifx_qualification as qualification
import canonical_fred_replay as canonical
import report_observations, research_brief_model, evidence_store

MAX=64*1024*1024
ROOT=Path(__file__).resolve().parent
SOURCE='data/report-measurements.json'
BOND='data/bond-vol.json'
COMPILERS=(model,arithmetic,catalog,fred,originals,timezones,independent,acquisition,qualification,
           canonical,report_observations,research_brief_model,evidence_store,sys.modules[__name__])
sha=lambda raw:hashlib.sha256(raw).hexdigest()
now=lambda:datetime.now(timezone.utc).isoformat()
error=lambda exc:str(getattr(exc,'response',{}).get('Error',{}).get('Code',''))
conflict=lambda exc:error(exc) in ('409','412','ConditionalRequestConflict','PreconditionFailed')


def strict(raw):
    def pairs(items):
        result={}
        for key,value in items:
            if key in result:raise ValueError('Duplicate research JSON key')
            result[key]=value
        return result
    def invalid(value):raise ValueError('Nonfinite research JSON number')
    value=json.loads(raw,object_pairs_hook=pairs,parse_constant=invalid)
    model.encoded(value)  # Also rejects numeric overflow such as 1e999.
    return value


def same_json(left,right):
    # Python equality conflates False/0 and integers/floats. Evidence must not.
    return model.encoded(left)==model.encoded(right)


def bounded(stream,limit=MAX,*,expected_length=None):
    return acquisition.complete(stream,limit=limit,expected_length=expected_length)


def stored(response):
    body=response['Body'];length=response.get('ContentLength')
    if type(length) is not int or not 0<length<=MAX:
        body.close();raise ValueError('Exact S3 ContentLength required')
    return bounded(body,expected_length=length)


def qualified_arithmetic():
    for name,digest in qualification.QUALIFIED.items():
        if sha((ROOT/name).read_bytes())!=digest:raise ValueError('Qualified FI/FX arithmetic differs: '+name)


def allowed(key):
    return isinstance(key,str) and (key in (SOURCE,BOND,model.CURRENT,model.HISTORY) or bool(re.fullmatch(
        r'data/(?:evidence/fred/[a-f0-9]{64}/[a-f0-9]{64}\.bin\.gz|'
        r'report-research/(?:runs|inputs|outputs|compilers)/[a-f0-9]{64}\.(?:json|py)|'
        r'(?:bond-vol-research|fifx-vol-research)/(?:runs|inputs|outputs|compilers|snapshots|series|quotes|views|originals|receipts)/[a-f0-9]{64}\.(?:json|py|bin))',key)))


def reader(client,bucket):
    def read(key):
        if not allowed(key):raise ValueError('Unreviewed source artifact path')
        raw=stored(client.get_object(Bucket=bucket,Key=key))
        return bounded(gzip.GzipFile(fileobj=io.BytesIO(raw))) if key.endswith('.gz') else raw
    return read


def retain_bytes(client,bucket,raw,category,extension='json',private=False):
    if not isinstance(raw,bytes) or not 0<len(raw)<=MAX:raise ValueError('Complete bounded retained bytes required')
    if category not in ('runs','inputs','outputs','compilers','snapshots','series','views','originals','receipts') or extension not in ('json','py','bin'):
        raise ValueError('Unreviewed artifact category')
    key=model.PRIVATE+sha(raw)+'.bin' if private else model.PREFIX+category+'/'+sha(raw)+'.'+extension
    try:
        client.put_object(Bucket=bucket,Key=key,Body=raw,IfNoneMatch='*',
            ContentType='application/octet-stream' if private or extension=='bin' else 'text/plain' if extension=='py' else 'application/json',
            CacheControl='no-store' if private else 'public, max-age=31536000, immutable')
    except Exception as exc:
        if not conflict(exc):raise
    if stored(client.get_object(Bucket=bucket,Key=key))!=raw:raise ValueError('Retained artifact differs')
    return {'key':key,'sha256':sha(raw),'bytes':len(raw)}


def checked(ref,category,read,extension='json',prefix=model.PREFIX):
    if (not isinstance(ref,dict) or not re.fullmatch('[a-f0-9]{64}',str(ref.get('sha256'))) or
        ref.get('key')!=prefix+category+'/'+ref['sha256']+'.'+extension or type(ref.get('bytes')) is not int or not 0<ref['bytes']<=MAX):
        raise ValueError('Exact immutable coordinates required')
    raw=read(ref['key'])
    if len(raw)!=ref['bytes'] or sha(raw)!=ref['sha256']:raise ValueError('Immutable original differs')
    return raw if extension!='json' else strict(raw)


def binding(packet,read):
    key=(packet.get('replay') or {}).get('manifest_key','')
    if not re.fullmatch(re.escape(model.PREFIX)+r'runs/[a-f0-9]{64}\.json',key):raise ValueError('Native run required')
    raw=read(key);run=strict(raw)
    if key!=model.PREFIX+'runs/'+sha(raw)+'.json' or run.get('contract')!='fifx-vol-replay.v1':raise ValueError('Native run binding differs')
    if (packet['replay'].get('view_sha256')!=run['view']['sha256'] or not same_json(checked(run['view'],'views',read),{k:v for k,v in packet.items() if k!='replay'})
        or packet['generated_at']!=run['generated_at']):raise ValueError('Current packet differs from immutable view')
    return run


def definitions(inputs,read):
    source=checked(inputs['macro'],'snapshots',read)
    restored=canonical.restore(source,catalog.FRED,read)
    return {sid:restored[sid]['definition'] if restored[sid] is not None else None for sid in catalog.FRED}


def compile_source(sid,inputs,defs,read):
    entry=inputs['sources'][sid]
    raw=checked(entry['original'],'originals',read,'bin') if entry['original'] else None
    receipt=checked(entry['receipt'],'receipts',read) if entry['receipt'] else None
    out=arithmetic.build_source(sid,raw,receipt,inputs['generated_at'],defs.get(sid),requested_url=entry.get('requested_url'))
    proof=independent.verify(out,raw,receipt,defs.get(sid),requested_url=entry.get('requested_url'))
    return out,proof


def replay(packet,read):
    qualified_arithmetic();run=binding(packet,read)
    # Permit only exact reviewed historical sources. No archived code executes;
    # the current compiler must still reconstruct every original output/proof.
    legacy={'fifx_acquire': ['6cec54424d8a64b9d1462ec7d99cc37ae06060820eca56e193cd4ddcc115f1a6', '810bba6d56ce5d32c7072034d7bcc828f63000c681fdb8cc5148f2b191e566ec'], 'fifx_candidate': ['c4df8f0e925206609239438b2947f591eecb28963fb8e7c663bc0f46b5fc87b0'], 'fifx_originals': ['2df108390efde84a19f5e748888ca7ada6ba4c474cda3ed5fc6939d82ab1af51', 'd6ff5d668b850fce9ce61a85470ca810c553a8a9817b8c83c9bd2275cda4a446'], 'verify_fifx_arithmetic': ['d8a1a79f06472b635143f81d88467afedb3e274f1599998fe598767a00f19204', 'cfc1b262da01dfdb4c40b04d95d3c65b80503016b3aeaa4c1d2c4d8b62d6549e'], 'fifx_qualification': ['6cd54de9639b8b61822cccb7711437b8f5acb8cec17ef1ede322274e71b48c9c', '5f5bcad59aaba0a0d6dee055e25454eb700b9487266e6d474c64d59024041e6a'], 'fifx_store': ['5a77b910409bc0b8f90458a9ba7003bf3658a9d5fe5a2a4bdc5db3b3f3ebb27b', '46421fb3b919245412532b1410366524eda9ba6b1cb46214dff6de6183afe6f7', '6a606122b49ee481812e71630dff2b68315abd65befe7d8436325978a27c01d4']}
    wanted={m.__name__ for m in COMPILERS};present=set(run['compilers'])
    historical=present==wanted-{'fifx_fred'} and run['compilers'].get('fifx_acquire',{}).get('sha256') in legacy['fifx_acquire']
    if present!=wanted and not historical:raise ValueError('Complete native compiler closure required')
    for module in COMPILERS:
        if historical and module.__name__=='fifx_fred':continue
        archived=checked(run['compilers'][module.__name__],'compilers',read,'py')
        if archived!=Path(module.__file__).read_bytes() and sha(archived) not in legacy.get(module.__name__,[]):
            raise ValueError('Reviewed compiler bytes differ')
    inputs=checked(run['input'],'inputs',read)
    if inputs.get('contract')!='fifx-vol-inputs.v1' or set(inputs['sources'])!=set(catalog.SOURCES) or set(run['series'])!=set(catalog.SOURCES):
        raise ValueError('Every native source identity required')
    defs=definitions(inputs,read);summaries={};marks={};proofs={}
    for sid in catalog.SOURCES:
        output,proof=compile_source(sid,inputs,defs,read);raw=model.encoded(output);ref=run['series'][sid]
        if not same_json(ref,{'key':model.PREFIX+'series/'+sha(raw)+'.json','sha256':sha(raw),'bytes':len(raw)}):
            raise ValueError('Whole source reconstruction differs: '+sid)
        if not same_json(checked(ref,'series',read),output):raise ValueError('Retained complete source differs')
        summaries[sid],marks[sid]=model.compact_source(output,ref,inputs['previous_watermarks']);proofs[sid]=proof
        del output,raw
    if not same_json(proofs,checked(run['proofs'],'outputs',read)):raise ValueError('Complete independent proof differs')
    expected=model.packet(inputs['generated_at'],summaries,marks,inputs['predecessors'],inputs['context'],inputs['acquisition'])
    if not same_json(expected,{k:v for k,v in packet.items() if k!='replay'}):raise ValueError('Native compact projection differs')
    return proofs


def retain(client,bucket,inputs):
    qualified_arithmetic()
    put=lambda value,kind:retain_bytes(client,bucket,model.encoded(value),kind)
    read=reader(client,bucket);defs=definitions(inputs,read);refs={};summaries={};marks={};proofs={}
    for sid in catalog.SOURCES:
        output,proof=compile_source(sid,inputs,defs,read)
        refs[sid]=put(output,'series');proofs[sid]=proof
        summaries[sid],marks[sid]=model.compact_source(output,refs[sid],inputs['previous_watermarks'])
        del output
    view=model.packet(inputs['generated_at'],summaries,marks,inputs['predecessors'],inputs['context'],inputs['acquisition'])
    run={'contract':'fifx-vol-replay.v1','generated_at':inputs['generated_at'],'input':put(inputs,'inputs'),
         'view':put(view,'views'),'series':refs,'proofs':put(proofs,'outputs'),
         'compilers':{m.__name__:retain_bytes(client,bucket,Path(m.__file__).read_bytes(),'compilers','py') for m in COMPILERS}}
    ref=put(run,'runs');packet={**view,'replay':{'manifest_key':ref['key'],'view_sha256':run['view']['sha256']}}
    if not same_json(replay(packet,reader(client,bucket)),proofs):raise ValueError('Fresh retained original replay differs')
    return packet


def previous_state(client,bucket):
    raw=stored(client.get_object(Bucket=bucket,Key=model.CURRENT))
    current=retain_bytes(client,bucket,raw,'snapshots',private=True)
    try:packet=strict(raw)
    except (ValueError,UnicodeError):packet={}
    if not isinstance(packet,dict):packet={}
    if packet.get('contract')==model.CONTRACT:
        binding(packet,reader(client,bucket))
        return packet['predecessors'],model.watermarks(packet)
    history=stored(client.get_object(Bucket=bucket,Key=model.HISTORY))
    return {'packet':current,'history':retain_bytes(client,bucket,history,'snapshots',private=True)},model.empty_watermarks()


def existing_move(packet,read):
    prefix='data/bond-vol-research/';key=(packet.get('replay') or {}).get('manifest_key','')
    if packet.get('contract')!='bond-vol-research.v1' or not re.fullmatch(re.escape(prefix)+r'runs/[a-f0-9]{64}\.json',key):
        raise ValueError('Bound Bond Vol source required')
    raw=read(key);run=strict(raw)
    if key!=prefix+'runs/'+sha(raw)+'.json' or run.get('contract')!='bond-vol-replay.v1' or run['output_sha256']!=packet['replay']['output_sha256']:
        raise ValueError('Bond source run differs')
    if not same_json(checked(run['view'],'views',read,prefix=prefix),{k:v for k,v in packet.items() if k!='replay'}):
        raise ValueError('Bond source view differs')
    inputs=checked(run['input'],'inputs',read,prefix=prefix)
    if inputs['quote'] is None:return None,None
    raw=checked(inputs['quote'],'originals',read,'bin',prefix=prefix)
    receipt=checked(inputs['quote_receipt'],'receipts',read,prefix=prefix)
    originals.receipt_check('^MOVE',raw,receipt,now())
    return raw,receipt


def publish(client,bucket,packet,key=model.CURRENT):
    if key not in (model.CURRENT,model.HISTORY):raise ValueError('Native publication head required')
    if (packet.get('contract')!=model.CONTRACT or any(packet.get(k) is not False for k in catalog.AUTHORITY) or
        packet.get('decision')!={'verb':'WAIT','meaning':'abstain'} or packet.get('call') is not None or packet.get('regime') is not None or
        packet.get('signals')!=[] or packet.get('portfolio_consequences',{}).get('status')!='UNAVAILABLE' or
        packet['portfolio_consequences'].get('target_weights') is not None or set(packet.get('series',{}))!=set(catalog.SOURCES) or
        any(any(row.get(k) is not False for k in catalog.AUTHORITY) for row in packet['series'].values())):
        raise ValueError('Complete research-only packet required')
    binding(packet,reader(client,bucket));stamp=model.clock(packet['generated_at']);marks=model.watermarks(packet)
    for _ in range(4):
        obj=client.get_object(Bucket=bucket,Key=key);raw=stored(obj)
        try:old=strict(raw)
        except (ValueError,UnicodeError):old={}
        if not isinstance(old,dict):old={}
        if old.get('generated_at'):
            prior=model.clock(old['generated_at'])
            if prior>stamp:return False
            if prior==stamp:
                if not same_json(old,packet):raise ValueError('Conflicting same-clock head')
                return True
        if old.get('contract')==model.CONTRACT:
            binding(old,reader(client,bucket))
            for sid,before in model.watermarks(old).items():
                after=marks[sid]
                if before['acquired_at'] and (not after['acquired_at'] or model.clock(after['acquired_at'])<model.clock(before['acquired_at'])):return False
                if before['observation_date'] and (not after['observation_date'] or after['observation_date']<before['observation_date']):return False
                row=packet['series'][sid]
                if row['current']:
                    acquired=(row.get('receipt') or {}).get('acquired_at');observed=row['current']['date']
                    if before['acquired_at'] and (not acquired or model.clock(acquired)<model.clock(before['acquired_at'])):return False
                    if before['observation_date'] and observed<before['observation_date']:return False
        retain_bytes(client,bucket,raw,'snapshots',private=True)
        try:
            client.put_object(Bucket=bucket,Key=key,Body=model.encoded(packet),ContentType='application/json',CacheControl='no-store',IfMatch=obj['ETag'])
            live=strict(reader(client,bucket)(key))
            if not same_json(live,packet) and model.clock(live['generated_at'])<=stamp:raise ValueError('Head readback differs')
            return True
        except Exception as exc:
            if not conflict(exc):raise
    raise RuntimeError('Publication conflict ceiling; whole immutable run retained')


def run(client,bucket,request_id):
    qualified_arithmetic()
    if not isinstance(request_id,str) or not 1<=len(request_id)<=200:raise ValueError('Native request identity required')
    key=model.PRIVATE+'requests/'+sha(('native:'+request_id).encode())+'.json'
    progress={'status':'claimed','started_at':now(),'provider_requests':0,'sources':{}}
    def journal(claim=False):
        raw=model.encoded(progress)
        client.put_object(Bucket=bucket,Key=key,Body=raw,ContentType='application/json',CacheControl='no-store',**({'IfNoneMatch':'*'} if claim else {}))
        if stored(client.get_object(Bucket=bucket,Key=key))!=raw:raise ValueError('Native claim differs')
    def save(raw,receipt):
        return {'original':retain_bytes(client,bucket,raw,'originals','bin') if raw is not None else None,
                'receipt':retain_bytes(client,bucket,model.encoded(receipt),'receipts') if receipt is not None else None}
    journal(True)
    try:
        predecessors,previous=previous_state(client,bucket);read=reader(client,bucket)
        macro=retain_bytes(client,bucket,read(SOURCE),'snapshots')
        try:bond_raw=read(BOND)
        except Exception as exc:
            bond_raw=None;context={'source_key':BOND,'original':None,'independent_votes':0,'status':'unavailable','error_type':type(exc).__name__}
        else:context={'source_key':BOND,'original':retain_bytes(client,bucket,bond_raw,'snapshots',private=True),
                     'independent_votes':0,'status':'retained_unqualified_context','captured_at':now()}
        sources={}
        try:raw,receipt=existing_move(strict(bond_raw) if bond_raw else {},read)
        except Exception as exc:
            raw=receipt=None;progress['sources']['^MOVE']={'status':'bound_source_unavailable','error_type':type(exc).__name__}
        else:progress['sources']['^MOVE']={'status':'reused_bound_original' if raw is not None else 'source_unavailable'}
        sources['^MOVE']=save(raw,receipt);journal()
        source_plan=acquisition.plan(now())
        def begin(sid):
            progress['sources'][sid]={'status':'attempt_recorded'};progress['provider_requests']+=1;journal()
        def finish(sid,raw,receipt,status):
            progress['sources'][sid]=status
            sources[sid]={**save(raw,receipt),'requested_url':source_plan[sid]};journal()
        acquisition.collect(source_plan,begin,finish)
        inputs={'contract':'fifx-vol-inputs.v1','generated_at':now(),'macro':macro,'sources':sources,'predecessors':predecessors,
                'previous_watermarks':previous,'context':context,'acquisition':{'provider_requests':progress['provider_requests'],
                'request_budget_seconds':100,'budget_scope':'admission_deadline',
                'max_concurrent_requests':acquisition.MAX_CONCURRENT,
                'max_socket_timeout_seconds':20,'max_attempts_per_source':1,'sources':progress['sources']}}
        packet=retain(client,bucket,inputs)
        primary=publish(client,bucket,packet,model.CURRENT)
        history=publish(client,bucket,packet,model.HISTORY) if primary else False
        result={'published':primary,'history_directory_published':history,'generated_at':packet['generated_at'],
                'quality':packet['quality'],'replay':packet['replay'],'current_bytes':len(model.encoded(packet)),
                'provider_requests':progress['provider_requests'],'paid_api_calls':0,'private_account_reads':0,'notifications_sent':0,'portfolio_writes':0}
        progress.update(status='complete',result=result);journal();return result
    except Exception as exc:
        progress.update(status='failed',error_type=type(exc).__name__);journal();raise
