"""Actual personal-journal HTTP/CRUD paths; all network/cloud I/O replaced."""
import importlib.util
import io
import json
import sys
import types
from pathlib import Path
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parents[2]/'shared'))


class Missing(Exception):
 def __init__(self):self.response={'Error':{'Code':'NoSuchKey'}}


class Store:
 def __init__(self):self.objects={};self.reads=[];self.writes=[]
 def get_object(self,**kw):
  self.reads.append(kw['Key'])
  if kw['Key'] not in self.objects:raise Missing()
  return {'Body':io.BytesIO(self.objects[kw['Key']])}
 def put_object(self,**kw):
  self.writes.append(kw);self.objects[kw['Key']]=kw['Body']


def load():
 boto=types.ModuleType('boto3');boto.client=lambda *a,**k:types.SimpleNamespace()
 sys.modules['boto3']=boto
 exc=types.ModuleType('botocore.exceptions');exc.ClientError=Missing
 sys.modules['botocore.exceptions']=exc
 secret=types.ModuleType('managed_secret');secret.managed_secret=lambda *args,**kw:''
 sys.modules['managed_secret']=secret
 spec=importlib.util.spec_from_file_location('personal_journal',HERE.parent/'source/lambda_function.py')
 mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
 store=Store();mod.S3=store;mod.get_admin_token=lambda:'legacy-owner-token'
 import private_artifact
 private_artifact.service_headers=lambda:{'X-JH-Service-Token':'owner-service-token'}
 publications=[]
 mod.publish_private=lambda kind,doc:publications.append((kind,json.loads(json.dumps(doc))))
 return mod,store,publications


def http(method='GET',path='/',body=None,service=True):
 return {'requestContext':{'http':{'method':method}},'rawPath':path,
         'headers':{'X-JH-Service-Token':'owner-service-token'} if service else {},
         'body':json.dumps(body or {})}


def response(mod,event):
 out=mod.lambda_handler(event,None)
 return out,json.loads(out['body'])


def test_anonymous_get_and_scheduled_spoof_denied_before_any_account_access():
 mod,store,pub=load()
 mod.op_mtm=lambda _:(_ for _ in ()).throw(AssertionError('HTTP cannot bypass auth with scheduled flags'))
 for event in (http(service=False),{**http(service=False),'source':'aws.events','scheduled':True},http('POST','/add',{'scheduled':True},False),{**http(service=False),'body':'{invalid json'}):
  result,_=response(mod,event)
  assert result['statusCode']==401
  assert not store.reads and not store.writes and not pub


def test_owner_service_get_returns_full_private_ledger_with_no_store():
 mod,store,pub=load()
 store.objects[mod.S3_KEY_TRADES]=json.dumps({'version':2,'trades':[{'id':'personal','ticker':'AAA','status':'OPEN','thesis':'private fixture'}]}).encode()
 result,body=response(mod,http())
 assert result['statusCode']==200 and result['headers']['Cache-Control']=='private, no-store'
 assert body['trades']['trades'][0]['thesis']=='private fixture'
 assert body['stats']['n_open']==1 and not store.writes and not pub


def test_authorized_service_crud_preserves_behavior_and_private_publication():
 mod,store,pub=load()
 result,body=response(mod,http('POST','/add',{'ticker':'AAA','entry_price':100,'size_usd':1000,'entry_date':'2026-09-01','thesis':'private fixture'}))
 assert result['statusCode']==200,body
 tid=body['trades']['trades'][0]['id']
 assert len(store.writes)==2 and {k for k,d in pub}=={'personal-trades','personal-trades-stats'}
 assert all(w['CacheControl']=='private, no-store' for w in store.writes)
 result,body=response(mod,http('POST','/update',{'id':tid,'stop':90}))
 assert result['statusCode']==200 and body['trades']['trades'][0]['stop']==90
 result,body=response(mod,http('POST','/close',{'id':tid,'exit_price':110,'exit_date':'2026-09-03'}))
 assert result['statusCode']==200 and body['trades']['trades'][0]['status']=='CLOSED'
 result,body=response(mod,http('POST','/delete',{'id':tid}))
 assert result['statusCode']==200 and body['trades']['trades']==[]


def test_existing_valid_admin_crud_and_trusted_schedule_still_work():
 mod,store,pub=load();event=http('POST','/add',{'ticker':'AAA','entry_price':100,'size_usd':1000},False)
 event['headers']={'x-justhodl-token':'legacy-owner-token'}
 assert response(mod,event)[0]['statusCode']==200
 mod.op_mtm=lambda doc:0
 out=mod.lambda_handler({'source':'aws.events'},None)
 assert out['statusCode']==200
 assert pub[-1][0]=='personal-trades-stats'


def test_private_publish_failure_prevents_canonical_trade_write():
 mod,store,pub=load()
 mod.publish_private=lambda *args:(_ for _ in ()).throw(RuntimeError('private publisher unavailable'))
 try:
  mod.lambda_handler(http('POST','/add',{'ticker':'AAA','entry_price':100,'size_usd':1000}),None)
  raise AssertionError('private publication failure must propagate')
 except RuntimeError:pass
 assert not store.writes


def test_empty_seed_uses_real_stats_without_inventing_performance():
 mod,store,pub=load();seed=mod.empty_private_artifacts()
 assert seed['personal-trades']=={'version':0,'trades':[]}
 assert set(seed['personal-trades-stats'])=={'as_of','n_total','n_open','n_closed'}
 assert seed['personal-trades-stats']['n_total']==0 and not store.reads and not pub


# --- 2.0.0: the trading journal page saves through one door (made-up trades throughout)
def trade(**kw):
 return {'id':'t_fixture01','ticker':'AAA','kind':'stock','direction':'LONG','fills':[{'i':'a1','d':'2026-01-05','s':'B','q':10,'p':100,'f':1},{'i':'a2','d':'2026-01-09','s':'S','q':10,'p':110,'f':1}],**kw}


def apply(mod,**kw):
 return response(mod,http('POST','/update',{'apply':kw}))


class Conditional(Store):
 """A store with entity tags, as S3 has them, and the copy made before a save."""
 def __init__(self):super().__init__();self.copies=[];self.tag=0;self.before_put=None
 def get_object(self,**kw):
  return {**super().get_object(**kw),'ETag':'"%d"'%self.tag}
 def put_object(self,**kw):
  if self.before_put and kw['Key'].endswith('user-trades.json'):
   hook,self.before_put=self.before_put,None;hook(self)
  if 'IfMatch' in kw and kw['IfMatch']!='"%d"'%self.tag:
   e=Missing();e.response={'Error':{'Code':'PreconditionFailed'}};raise e
  if kw['Key'].endswith('user-trades.json'):self.tag+=1
  super().put_object(**kw)
 def copy_object(self,**kw):
  if kw['CopySource']['Key'] not in self.objects:raise Missing()
  self.copies.append((kw['Key'],self.objects[kw['CopySource']['Key']]))


def test_shared_cases_agree_with_the_page():
 mod,store,pub=load();root=HERE.parents[3]
 for c in json.loads((root/'tests/fixtures/trading-journal/derive.json').read_text())['cases']:
  got=mod.derive(c['trade'])
  for k,v in c['want'].items():
   assert (abs(got[k]-v)<1e-6) if isinstance(v,(int,float)) and not isinstance(v,bool) else got[k]==v,(c['name'],k,got[k],v)


def test_apply_saves_trades_notes_and_settings_and_works_the_money_out_itself():
 mod,store,pub=load()
 r,b=apply(mod,base=0,put=[trade(thesis='why',rating=4,tags=['plan'],outcome_dollars=999999)],days={'2026-01-09':'a calm day'},prefs={'start':5000})
 assert r['statusCode']==200,b
 t=b['trades']['trades'][0]
 assert t['status']=='CLOSED' and t['outcome_dollars']==98 and abs(t['outcome_pct']-9.8)<1e-9 and t['days_held']==4 and t['rating']==4
 assert b['trades']['days']=={'2026-01-09':'a calm day'} and b['trades']['prefs']['start']==5000 and b['trades']['version']==1
 assert b['stats']['total_pnl_dollars']==98 and {k for k,_ in pub}=={'personal-trades','personal-trades-stats'}
 r,b=apply(mod,base=1,put=[trade(lesson='sold well')],days={'2026-01-09':''})
 assert b['trades']['trades'][0]['thesis']=='why' and b['trades']['trades'][0]['lesson']=='sold well' and b['trades']['days']=={}


def test_old_trades_stay_word_for_word_and_every_save_keeps_a_copy():
 mod,_,pub=load();store=Conditional();mod.S3=store
 old={'id':'t_old','ticker':'BBB','direction':'LONG','entry_date':'2026-01-02','entry_price':5,'size_usd':50,'status':'OPEN','thesis':'kept','anything':[1,2]}
 store.objects[mod.S3_KEY_TRADES]=json.dumps({'version':7,'trades':[old]}).encode()
 r,b=apply(mod,base=7,put=[trade()]);assert r['statusCode']==200,b
 assert [t['id'] for t in b['trades']['trades']]==['t_fixture01','t_old'] and b['trades']['trades'][1]==old
 key,raw=store.copies[0];assert key.startswith('history/archive/feed/data/user-trades.json/') and json.loads(raw)['trades']==[old]
 import private_artifact;assert private_artifact.is_private_source(key)


def test_a_save_from_a_stale_screen_changes_nothing():
 mod,_,pub=load();store=Conditional();mod.S3=store
 store.objects[mod.S3_KEY_TRADES]=json.dumps({'version':3,'trades':[]}).encode()
 r,b=apply(mod,base=2,put=[trade()]);assert r['statusCode']==409 and b['version']==3 and not store.writes and not pub
 def other(s):s.objects[mod.S3_KEY_TRADES]=json.dumps({'version':4,'trades':[{'id':'t_other','ticker':'CCC','status':'OPEN'}]}).encode();s.tag+=1
 store.before_put=other
 r,b=apply(mod,base=3,put=[trade()]);assert r['statusCode']==409
 assert json.loads(store.objects[mod.S3_KEY_TRADES])['trades'][0]['id']=='t_other' and pub[-1][1]['trades'][0]['id']=='t_other'


def test_prices_written_at_night_never_undo_his_save():
 mod,_,pub=load();store=Conditional();mod.S3=store;mod.time.sleep=lambda *_:None
 a={'id':'t_a','ticker':'AAA','direction':'LONG','entry_date':'2026-01-02','entry_price':10,'size_usd':100,'status':'OPEN'}
 store.objects[mod.S3_KEY_TRADES]=json.dumps({'version':1,'trades':[a]}).encode();mod.fetch_quote=lambda _:12
 def his(s):s.objects[mod.S3_KEY_TRADES]=json.dumps({'version':2,'trades':[{**a,'thesis':'typed meanwhile'}]}).encode();s.tag+=1
 store.before_put=his
 assert mod.lambda_handler({'scheduled':True},None)['statusCode']==200
 t=json.loads(store.objects[mod.S3_KEY_TRADES])['trades'][0];assert t['thesis']=='typed meanwhile' and t['current_price']==12 and t['current_pnl_pct']==20


def test_bad_trades_are_refused_and_nothing_is_written():
 mod,store,pub=load();far=[{'i':'x','d':'2099-01-01','s':'B','q':1,'p':1}]
 for bad in (trade(ticker='<b>'),trade(fills=[]),trade(fills=far),trade(fills=[{'i':'x','d':'2026-01-05','s':'S','q':1,'p':1}]),trade(fills=[{'i':'x','d':'2026-01-05','s':'B','q':0,'p':1}]),trade(fills=[{'i':'x','d':'2026-01-05','s':'B','q':1,'p':-1}]),trade(id='../x'),'text'):
  r,b=apply(mod,base=0,put=[bad]);assert r['statusCode']==400,(bad,b)
 assert not store.writes and not pub


def test_coins_small_prices_and_dropping():
 mod,store,pub=load()
 r,b=apply(mod,base=0,put=[{'ticker':'PEPE','kind':'coin','fills':[{'i':'c','d':'2026-01-05','s':'B','q':1e6,'p':0.0000123456}]}]);assert r['statusCode']==200,b
 t=b['trades']['trades'][0];assert t['entry_price']==0.0000123456 and t['status']=='OPEN' and t['kind']=='coin'
 r,b=apply(mod,base=1,drop=[t['id']]);assert b['trades']['trades']==[]


if __name__=='__main__':
 for name,fn in sorted(globals().copy().items()):
  if name.startswith('test_') and callable(fn):fn();print('ok',name)
 print('personal journal privacy/CRUD tests passed')
