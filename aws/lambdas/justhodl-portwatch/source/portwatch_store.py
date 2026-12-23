"""Complete native inputs/calculations and protected, conditional publication.

This preserves reproducibility without qualifying the legacy economic model.
Original ArcGIS bodies are retained; source pagination/definitions are separate.
"""
from datetime import datetime,timezone
from pathlib import Path
from io import BytesIO
from types import SimpleNamespace
from copy import deepcopy
import gzip,hashlib,json,math,re,time,urllib.request,urllib.error,urllib.parse

HEAD='data/portwatch.json';HISTORY='data/warm/portwatch/history/daily-rows.json.gz';IMPORT='data/import-canary.json'
KEYS=(HEAD,HISTORY,IMPORT);PRIVATE='audit-private/20260909-originals/portwatch-research/'
LIMIT=64*1024*1024;CONTRACT='portwatch-preserved-calculation.v1'
COMPILERS=('lambda_function.py','portwatch_store.py','portwatch_measurements.py','portwatch_acquisition.py')
LAYERS=('PortWatch_chokepoints_database','Daily_Chokepoints_Data','Daily_Ports_Data','portwatch_disruptions_database','PortWatch_ports_database')
sha=lambda raw:hashlib.sha256(raw).hexdigest()
encode=lambda v:json.dumps(v,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode('utf-8')
class CaptureError(ValueError):pass
# PortWatch's ArcGIS org enforces an org-wide quota (6000 request units per minute)
# shared by every public user; when others exhaust it a query answers code 429
# (HTTP 429, or HTTP 200 with error code 429) for a minute or so. Dec 21-23 2026
# every scheduled run stopped on it. As in justhodl-port-cargo's reviewed store, a
# throttled answer is retained, never calculated on, and the same request is
# asked again after the provider's Retry-After, within the runtime budget. Any
# other provider error still stops the run with no follow-up request.
THROTTLE_RETRIES=4;BUDGET_S=540
pause=time.sleep


def strict(raw):
    def pairs(items):
        d={}
        for k,v in items:
            if k in d:raise CaptureError('Duplicate JSON key')
            d[k]=v
        return d
    def invalid(x):raise CaptureError('Nonfinite JSON number')
    def number(x):
        n=float(x)
        if not math.isfinite(n):invalid(x)
        return n
    return json.loads(raw.decode('utf-8'),object_pairs_hook=pairs,parse_float=number,parse_constant=invalid)


def whole(stream,length=None):
    chunks=[];size=0
    try:
        while True:
            raw=stream.read(min(65536,LIMIT+1-size))
            if not raw:break
            if not isinstance(raw,bytes):raise CaptureError('Bytes required')
            size+=len(raw);chunks.append(raw)
            if size>LIMIT:raise CaptureError('Whole input exceeds byte bound')
    finally:stream.close()
    raw=b''.join(chunks)
    if length is not None and (not str(length).isdigit() or int(length)!=len(raw)):raise CaptureError('Whole input length differs')
    return raw


def hashes():return {name:sha((Path(__file__).parent/name).read_bytes()) for name in COMPILERS}


def retained(s3,bucket,ref):
    if (not isinstance(ref,dict) or not re.fullmatch('[a-f0-9]{64}',str(ref.get('sha256')))
        or ref.get('key')!=PRIVATE+ref['sha256']+'.bin' or type(ref.get('bytes')) is not int or not 0<=ref['bytes']<=LIMIT):
        raise CaptureError('Exact protected identity required')
    obj=s3.get_object(Bucket=bucket,Key=ref['key']);raw=whole(obj['Body'],obj.get('ContentLength'))
    if type(obj.get('ContentLength')) is not int or len(raw)!=ref['bytes'] or sha(raw)!=ref['sha256']:raise CaptureError('Complete retained body differs')
    return raw


def retain(s3,bucket,raw):
    if not isinstance(raw,bytes) or len(raw)>LIMIT:raise CaptureError('Bounded original required')
    ref={'key':PRIVATE+sha(raw)+'.bin','sha256':sha(raw),'bytes':len(raw)}
    try:s3.put_object(Bucket=bucket,Key=ref['key'],Body=raw,IfNoneMatch='*',ContentType='application/octet-stream',CacheControl='no-store')
    except Exception as e:
        if str(getattr(e,'response',{}).get('Error',{}).get('Code')) not in ('409','412','ConditionalRequestConflict','PreconditionFailed'):raise
    if retained(s3,bucket,ref)!=raw:raise CaptureError('Retained readback differs')
    return ref


def decode(raw,key):
    p=strict(whole(gzip.GzipFile(fileobj=BytesIO(raw))) if key==HISTORY else raw)
    if not isinstance(p,dict):raise CaptureError('Complete input object required')
    if key==HISTORY:
        for family in ('choke','ports','choke_fallback'):
            rows=p.get(family,{})
            if not isinstance(rows,dict) or any(not isinstance(row,dict) for row in rows.values()):raise CaptureError('Malformed complete history')
    return p


def layer_of(request):
    # Only the layer name of a reviewed ArcGIS path, for the log.
    parts=urllib.parse.urlsplit(request.get('url') or '').path.split('/')
    return parts[5] if len(parts)>5 else '?'


def identity(req,timeout):
    url=req.full_url if hasattr(req,'full_url') else req;parts=urllib.parse.urlsplit(url)
    body=getattr(req,'data',None);method=req.get_method() if hasattr(req,'get_method') else 'GET'
    if parts.scheme!='https' or parts.hostname!='services9.arcgis.com' or parts.port or parts.username or parts.password or parts.fragment:
        raise CaptureError('Unreviewed provider host')
    valid={'/weJ1QsnbMYJlCHdG/arcgis/rest/services/'+x+'/FeatureServer/0/query' for x in LAYERS}
    if parts.path not in valid or method not in ('GET','POST') or (method=='POST' and (parts.query or not isinstance(body,bytes))) or (method=='GET' and body is not None):
        raise CaptureError('Unreviewed provider operation')
    pairs=urllib.parse.parse_qsl(body.decode('utf-8') if body is not None else parts.query,keep_blank_values=True);query=dict(pairs)
    if len(pairs)!=len(query) or set(query)-{'where','outFields','orderByFields','resultRecordCount','resultOffset','returnCountOnly','returnIdsOnly','objectIds','returnGeometry','f'} or query.get('f')!='json':
        raise CaptureError('Unreviewed provider fields')
    if type(timeout) not in (int,float) or not 0<timeout<=30:raise CaptureError('Bounded native timeout required')
    return {'method':method,'url':url,'body_utf8':body.decode('utf-8') if body is not None else None,'timeout':timeout}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None


class Response(BytesIO):
    def __init__(self,raw,code=200,headers=None):super().__init__(raw);self.headers=headers or {};self.code=self.status=code
    def getcode(self):return self.code


class Session:
    def __init__(self,s3,bucket,at,opener=None):
        self.s3,self.bucket,self.at=s3,bucket,at;self.pending={};self.inputs={};self.http=[];self.reads=[];self.failure=None;self.throttled=[];self.started=time.monotonic()
        self.opener=opener or urllib.request.build_opener(NoRedirect()).open
        # A denied, malformed or truncated predecessor cannot become an empty
        # history inside the old handler's catch-all read fallback.
        for key in KEYS:
            obj=s3.get_object(Bucket=bucket,Key=key);raw=whole(obj['Body'],obj.get('ContentLength'))
            if type(obj.get('ContentLength')) is not int or not obj.get('ETag'):raise CaptureError('Complete versioned predecessor required')
            ref=retain(s3,bucket,raw);decode(raw,key)
            self.inputs[key]={'original':ref,'etag':obj['ETag'],'last_modified':obj['LastModified'].isoformat(),'raw':raw}

    def ready(self):
        if self.failure:raise CaptureError(self.failure)

    def pause(self,n):
        self.ready();time.sleep(n)

    def get_object(self,**kw):
        self.ready();key=kw.get('Key')
        if set(kw)!={'Bucket','Key'} or kw.get('Bucket')!=self.bucket or key not in (HISTORY,IMPORT):raise CaptureError('Unreviewed stored input read')
        self.reads.append(key);row=self.inputs[key]
        return {'Body':BytesIO(row['raw']),'ContentLength':len(row['raw']),'ETag':row['etag']}

    def put_object(self,**kw):
        self.ready();key=kw.get('Key');raw=kw.get('Body')
        if kw.get('Bucket')!=self.bucket or key not in (HEAD,HISTORY) or not isinstance(raw,bytes) or len(raw)>LIMIT or key in self.pending:
            self.failure='Unexpected native output';self.ready()
        self.pending[key]=raw
        return {}

    def urlopen(self,req,timeout=None):
        self.ready()
        try:
            request=identity(req,timeout)
            while True:
                remaining=BUDGET_S-(time.monotonic()-self.started)
                if remaining<=0:raise CaptureError('Complete acquisition exceeds runtime budget')
                at=datetime.now(timezone.utc).isoformat()
                try:response=self.opener(req,timeout=timeout)
                except urllib.error.HTTPError as e:response=e
                except (urllib.error.URLError,OSError,TimeoutError) as e:
                    row={'request':request,'acquired_at':at,'status':'transport_error','error_type':type(e).__name__}
                    row['attempt_manifest']=retain(self.s3,self.bucket,encode(row));self.http.append(row)
                    print('[portwatch] provider transport failed: '+layer_of(request)+' '+type(e).__name__);raise CaptureError('Provider transport failed')
                headers=getattr(response,'headers',{}) or {};code=response.getcode()
                raw=whole(response,headers.get('Content-Length'))
                row={'request':request,'acquired_at':at,'status':'http_response','http_status':code,
                     'headers':{k:headers[k] for k in ('Content-Type','Content-Length','Content-Encoding','Date','Last-Modified','ETag','Retry-After') if k in headers},
                     'original':retain(self.s3,self.bucket,raw)}
                wait=throttle_wait(code,headers,raw)
                if wait is not None and len(self.throttled)<THROTTLE_RETRIES and remaining-wait>60:
                    row['status']='throttled_retried';row['attempt_manifest']=retain(self.s3,self.bucket,encode(row));self.throttled.append(row)
                    print('[portwatch] provider quota throttle %d/%d on %s; retrying in %ss' % (len(self.throttled),THROTTLE_RETRIES,layer_of(request),wait))
                    pause(wait);continue
                row['attempt_manifest']=retain(self.s3,self.bucket,encode(row));self.http.append(row)
                if code!=200:
                    print('[portwatch] provider HTTP %s on %s retry-after=%s' % (code,layer_of(request),headers.get('Retry-After')));raise CaptureError('Provider HTTP failure; no retry publication')
                packet=strict(raw)
                if not isinstance(packet,dict) or packet.get('error'):
                    print('[portwatch] provider data error on '+layer_of(request)+': '+str((packet or {}).get('error') if isinstance(packet,dict) else type(packet).__name__)[:200]);raise CaptureError('Provider data error')
                return Response(raw,code,headers)
        except Exception:
            self.failure='Complete provider acquisition failed';raise


def throttle_wait(code,headers,raw):
    """Seconds to wait when the answer is the provider's quota throttle (HTTP 429, or
    ArcGIS's HTTP 200 with error code 429); None for any other answer."""
    limited=code==429
    if not limited and code==200 and len(raw)<4096:
        try:
            error=strict(raw).get('error')
            limited=isinstance(error,dict) and error.get('code') in (429,429.0)
        except Exception:
            limited=False
    if not limited:return None
    after=str(headers.get('Retry-After') or '')
    if not after.isdigit():
        found=re.search(rb'[Rr]etry after (\d+)',raw)
        after=found.group(1).decode() if found else '60'
    return min(max(int(after),5),90)+2


def calculate(module,session):
    original={k:getattr(module,k) for k in ('S3','datetime','urllib','gzip','time')}
    stamp=datetime.fromisoformat(session.at)
    class Frozen(original['datetime']):
        @classmethod
        def now(cls,tz=None):return stamp.astimezone(tz) if tz else stamp.replace(tzinfo=None)
    def sleep(n):session.pause(n)
    try:
        module.S3=session;module.datetime=Frozen
        module.urllib=SimpleNamespace(parse=urllib.parse,request=SimpleNamespace(Request=urllib.request.Request,urlopen=session.urlopen))
        module.gzip=SimpleNamespace(decompress=gzip.decompress,compress=lambda raw:gzip.compress(raw,mtime=0))
        module.time=SimpleNamespace(sleep=sleep)
        result=module._native_calculation()
        session.ready()
        if set(session.pending)!={HEAD,HISTORY}:raise CaptureError('Complete native outputs required')
        return result
    finally:
        for k,v in original.items():setattr(module,k,v)


def history_preserved(old,new):
    if set(old)-set(new):raise CaptureError('History metadata removed')
    for key,value in old.items():
        if key in ('choke','ports','choke_fallback'):
            if not isinstance(new[key],dict) or set(value)-set(new[key]):raise CaptureError('Stored history rows removed')
        elif new[key]!=value:raise CaptureError('Unreviewed history metadata mutation')


def projection(calculation,context,history):
    import portwatch_measurements
    packet=deepcopy(calculation)
    packet.update(contract=CONTRACT,forecast_qualified=False,calls_eligible=False,sizing_eligible=False,execution_eligible=False,
        portfolio_action='WAIT',publication_context=context,
        research_limits='Complete acquisition/calculation retention is not validation of legacy day windows, metric substitution, pagination completeness, disruption labels, exporter inference or industry consequences. These interpretations remain unqualified.')
    packet['measurement_review']=portwatch_measurements.build(history,calculation['generated_at'])
    return packet


def run(module,event=None,context=None,opener=None,at=None):
    s3=module.S3;bucket=module.BUCKET;at=at or datetime.now(timezone.utc).isoformat()
    session=Session(s3,bucket,at,opener);result=calculate(module,session)
    if session.reads!=[HISTORY,IMPORT]:raise CaptureError('Complete reviewed native read sequence required')
    history=decode(session.pending[HISTORY],HISTORY);previous=decode(session.inputs[HISTORY]['raw'],HISTORY)
    history_preserved(previous,history)
    calculation=decode(session.pending[HEAD],HEAD)
    if calculation.get('ok') is not True or calculation.get('errors') or (calculation.get('industry_exposure_summary') or {}).get('error'):
        print('[portwatch] calculation errors: '+json.dumps([str(x)[:160] for x in (calculation.get('errors') or [])][:8])+' ok='+str(calculation.get('ok'))+' industry='+str((calculation.get('industry_exposure_summary') or {}).get('error'))[:120])
        raise CaptureError('Incomplete calculation cannot replace previous publication')
    inputs={k:{x:y for x,y in v.items() if x!='raw'} for k,v in session.inputs.items()}
    outputs={k:retain(s3,bucket,v) for k,v in session.pending.items()}
    manifest={'contract':CONTRACT,'compiler_sha256':hashes(),'calculation_at':at,'inputs':inputs,'read_order':session.reads,
              'http_attempts':session.http,'throttled_attempts':session.throttled,'complete_native_outputs':outputs,'native_return':result,'inputs_atomic':False,'point_in_time_verified':False}
    manifest_ref=retain(s3,bucket,encode(manifest))
    ctx={'contract':CONTRACT,'manifest':manifest_ref,'compiler_sha256':hashes(),'original_source_replay_verified':False,
         'publication_atomic':False,'point_in_time_verified':False}
    raw=encode(projection(calculation,ctx,history));planned={HISTORY:session.pending[HISTORY],HEAD:raw}
    retain(s3,bucket,encode({'manifest':manifest_ref,'publication_order':[HISTORY,HEAD],'planned_outputs':{k:retain(s3,bucket,v) for k,v in planned.items()}}))
    done=[]
    for key,value in planned.items():
        try:s3.put_object(Bucket=bucket,Key=key,Body=value,IfMatch=inputs[key]['etag'],
                          ContentType='application/gzip' if key==HISTORY else 'application/json',CacheControl='no-store' if key==HISTORY else 'public, max-age=900')
        except Exception as e:
            if str(getattr(e,'response',{}).get('Error',{}).get('Code')) in ('409','412','PreconditionFailed','ConditionalRequestConflict'):
                return {'published':False,'state':'concurrent_writer_preserved','completed_paths':done}
            raise
        done.append(key)
    return {'published':True,'generated_at':at,'http_attempts':len(session.http),'throttled_attempts':len(session.throttled),'portfolio_action':'WAIT'}


def replay(module,s3,bucket,packet):
    ctx=packet.get('publication_context') or {}
    if ctx.get('contract')!=CONTRACT or ctx.get('compiler_sha256')!=hashes() or any(ctx.get(k) is not False for k in ('original_source_replay_verified','publication_atomic','point_in_time_verified')):
        raise CaptureError('Exact reviewed compiler and limitations required')
    m=strict(retained(s3,bucket,ctx['manifest']))
    if m.get('contract')!=CONTRACT or m.get('compiler_sha256')!=hashes() or set(m['inputs'])!=set(KEYS):raise CaptureError('Whole manifest differs')
    class Replay:
        def __init__(self):
            self.at=m['calculation_at'];self.pending={};self.failure=None;self.reads=list(m['read_order']);self.http=list(m['http_attempts'])
            self.inputs={k:{**v,'raw':retained(s3,bucket,v['original'])} for k,v in m['inputs'].items()}
        def ready(self):
            if self.failure:raise CaptureError(self.failure)
        def pause(self,n):raise CaptureError('A successful capture cannot introduce a retry in replay')
        def get_object(self,**kw):
            key=kw.get('Key')
            if kw!={'Bucket':bucket,'Key':key} or not self.reads or self.reads.pop(0)!=key:raise CaptureError('Native read order differs')
            return {'Body':BytesIO(self.inputs[key]['raw'])}
        def put_object(self,**kw):
            key=kw.get('Key')
            if kw.get('Bucket')!=bucket or key not in (HEAD,HISTORY) or key in self.pending:raise CaptureError('Unexpected native replay output')
            self.pending[key]=kw['Body'];return {}
        def urlopen(self,req,timeout=None):
            if not self.http:raise CaptureError('Unexpected provider replay')
            row=self.http.pop(0)
            if row['request']!=identity(req,timeout) or row.get('status')!='http_response' or row.get('http_status')!=200:
                self.failure='Provider replay identity differs';self.ready()
            if strict(retained(s3,bucket,row['attempt_manifest']))!={k:v for k,v in row.items() if k!='attempt_manifest'}:raise CaptureError('Original attempt descriptor differs')
            return Response(retained(s3,bucket,row['original']),200,row['headers'])
    session=Replay();result=calculate(module,session)
    if session.reads or session.http or encode(result)!=encode(m['native_return']):raise CaptureError('Incomplete deterministic replay')
    for key,raw in session.pending.items():
        expected=retained(s3,bucket,m['complete_native_outputs'][key])
        # Gzip's OS/header and deflate representation can differ across runtime
        # builds. Verify original compressed bytes by hash, then compare the
        # entire decompressed calculation, not a platform-dependent encoding.
        if key==HISTORY:
            actual_plain=whole(gzip.GzipFile(fileobj=BytesIO(raw)))
            expected_plain=whole(gzip.GzipFile(fileobj=BytesIO(expected)))
            if actual_plain!=expected_plain:raise CaptureError('Whole native history calculation differs')
        elif raw!=expected:raise CaptureError('Whole native calculation differs')
    history_preserved(decode(session.inputs[HISTORY]['raw'],HISTORY),decode(session.pending[HISTORY],HISTORY))
    if encode(packet)!=encode(projection(decode(session.pending[HEAD],HEAD),ctx,decode(session.pending[HISTORY],HISTORY))):raise CaptureError('Final public projection differs')
    return {'status':'whole_native_calculation_replayed','http_attempts':len(m['http_attempts']),
            'history_rows':{k:len(v) for k,v in decode(session.pending[HISTORY],HISTORY).items() if k in ('choke','ports','choke_fallback')},
            'complete_decompressed_history_replayed':True,'compressed_encoding_reproduced':False,
            'provider_requests':0,'public_writes':0,'point_in_time_verified':False,'model_qualified':False}
