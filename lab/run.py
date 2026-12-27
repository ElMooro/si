import sys,json,os,re,gzip,time,pickle,datetime as D,boto3,numpy as np
from concurrent.futures import ThreadPoolExecutor as TP
O=sys.argv[1]; s3=boto3.client('s3'); B='justhodl-dashboard-live'; now=D.datetime.now(D.timezone.utc); E0=D.date(1970,1,1)
keys=[];subs=[];tok={}
while True:
    r=s3.list_objects_v2(Bucket=B,Prefix='data/',Delimiter='/',**tok)
    keys+=[(o['Key'],o['Size'],o['LastModified']) for o in r.get('Contents',[])]; subs+=[p['Prefix'] for p in r.get('CommonPrefixes',[])]
    if not r.get('IsTruncated'): break
    tok={'ContinuationToken':r['NextContinuationToken']}
def sub(p):
    r=s3.list_objects_v2(Bucket=B,Prefix=p,Delimiter='/',MaxKeys=300); return [(o['Key'],o['Size'],o['LastModified']) for o in r.get('Contents',[])]
SK=('data/watch-barometers/','data/s/','data/warm/')
with TP(24) as x:
    for q in x.map(sub,[p for p in subs if p not in SK]):
        if len(q)<=40: keys+=q
        else: keys+=[k for k in q if re.search(r'hist|record|latest|series|index|summary|track|curve',k[0].split('/')[-1])][:12]
use=[k for k in keys if re.search(r'\.json(\.gz)?$',k[0]) and k[1]<9e6 and (now-k[2]).days<8]
print('top',len(keys),'subs',len(subs),'use',len(use),round(sum(k[1] for k in use)/1e6),'MB',flush=True)
DT=re.compile(r'^(19|20)\d\d-\d\d(-\d\d)?')
def day(v):
    if isinstance(v,str) and DT.match(v):
        try: return (D.date.fromisoformat(v[:10] if len(v)>=10 else v[:7]+'-28')-E0).days
        except ValueError: return None
def walk(o,p,out,dep=0):
    if dep>7 or len(out)>400: return
    if isinstance(o,dict):
        ds=[(k,v) for k,v in o.items() if isinstance(v,list) and len(v)>=90 and (day(v[0]) is not None and day(v[-1]) is not None or (k in ('d','dates','days','t','x','weeks','months') and all(isinstance(z,int) and 0<z<30000 for z in (v[0],v[-1])) and v[0]<v[-1]))]
        o.setdefault if 0 else None
        if len(o)>=90 and all(day(k) is not None for k in list(o)[:3]):
            q=[(day(k),v) for k,v in o.items() if isinstance(v,(int,float)) and not isinstance(v,bool)]
            if len(q)>=90: q.sort(); out[p]=(np.array([a for a,_ in q]),np.array([b for _,b in q],float))
            return
        for k,v in ds:
            dd=[day(z) if isinstance(z,str) else z for z in v]
            def cols(u,pp,n=0):
                for kk,w in u.items():
                    if isinstance(w,list) and len(w)==len(v) and w is not v:
                        q=[(a,b) for a,b in zip(dd,w) if a is not None and isinstance(b,(int,float)) and not isinstance(b,bool)]
                        if len(q)>=90: out[pp+'.'+kk]=(np.array([a for a,_ in q]),np.array([b for _,b in q],float))
                    elif isinstance(w,dict) and n<3: cols(w,pp+'.'+kk,n+1)
            cols(o,p); break
        for k,v in list(o.items())[:300]: walk(v,p+'.'+str(k),out,dep+1)
    elif isinstance(o,list) and o:
        a,z=o[0],o[-1]
        if len(o)>=90 and isinstance(a,list) and a and day(a[0]) is not None:
            for j in range(1,min(8,len(a))):
                q=[(day(r[0]),r[j]) for r in o if isinstance(r,list) and len(r)>j and isinstance(r[j],(int,float)) and not isinstance(r[j],bool)]
                q=[(a_,b) for a_,b in q if a_ is not None]
                if len(q)>=90: q.sort(); out[p+'[].%d'%j]=(np.array([a_ for a_,_ in q]),np.array([b for _,b in q],float))
        elif len(o)>=90 and isinstance(a,dict):
            dk=next((k for k,v in a.items() if day(v) is not None),None)
            if dk:
                for c in [k for k,v in z.items() if isinstance(v,(int,float)) and not isinstance(v,bool)][:12]:
                    q=[(day(r.get(dk)),r.get(c)) for r in o if isinstance(r,dict) and isinstance(r.get(c),(int,float))]
                    q=[(a_,b) for a_,b in q if a_ is not None]
                    if len(q)>=90: q.sort(); out[p+'[].'+c]=(np.array([a_ for a_,_ in q]),np.array([b for _,b in q],float))
        elif len(o)<60:
            for i,v in enumerate(o):
                if isinstance(v,(dict,list)): walk(v,p+'[%d]'%i,out,dep+1)
def head(o,n=0):
    if isinstance(o,dict):
        r={}
        for k,v in list(o.items())[:60]:
            if isinstance(v,(int,float,str,bool)) or v is None: r[k]=v if not isinstance(v,str) else v[:120]
            elif n<2 and isinstance(v,dict): r[k]=head(v,n+1)
            elif isinstance(v,list): r[k]=['list',len(v),head(v[0],2) if v and isinstance(v[0],dict) and n<2 else str(v[0])[:60] if v else None]
        return r
    return str(o)[:80]
def one(k):
    try:
        b=s3.get_object(Bucket=B,Key=k[0])['Body'].read()
        if b[:2]==b'\x1f\x8b': b=gzip.decompress(b)
        if len(b)>6e7: return k[0],None,None
        o=json.loads(b); out={}
        for _ in (0,): walk(o,'',out)
        out={p:v for p,v in out.items() if v[0][-1]-v[0][0]>=2200}
        return k[0],head(o),out
    except Exception as e: return k[0],{'ERR':repr(e)[:80]},{}
H,S={},{}
from concurrent.futures import ProcessPoolExecutor as PP
def main():
    n=0
    with TP(12) as x:
        for k,h,s in x.map(one,use):
            H[k]=h; n+=1
            if s: S[k]=s
    pickle.dump(S,open(O+'/series.pkl','wb'),4); json.dump(H,open(O+'/heads.json','w'),default=str)
    print('docs',len(H),'with history',len(S),'cols',sum(len(v) for v in S.values()))
    for k in ('decision-desk','combined-score','best-trades','asset-picker','pick-models','buy-check','alarm-board','return-outlook','regime-verdict','investor-styles','portfolio-engine','allocator','master-allocator','sell-rules','risk-gate','canary-warroom','crisis-composite','theme-heat','leaders','hedge-planner'):
        try: s3.download_file(B,'data/%s.json'%k,O+'/%s.json'%k)
        except Exception as e: print(k,repr(e)[:90])
    for k in ('decision-desk/history','combined-score/history','best-trades/history','asset-picker/record','pick-models/record','buy-check/history','return-outlook/history','regime-verdict/history'):
        try: s3.download_file(B,'data/%s.json'%k,O+'/%s.json'%k.replace('/','__'))
        except Exception as e: print(k,repr(e)[:90])
main()
