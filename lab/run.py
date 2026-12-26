import sys,os,json,gzip,re,datetime as D,pickle
import numpy as np, boto3
from concurrent.futures import ThreadPoolExecutor
O=sys.argv[1]; S=boto3.client('s3',region_name='us-east-1'); B='justhodl-dashboard-live'
K=[k for k in open('lab/keys.txt').read().split() if k]
E=D.date(1970,1,1)
def day(x):
    if isinstance(x,str):
        m=re.match(r'^((?:19|20)\d\d)-(\d\d)(?:-(\d\d))?',x)
        if m:
            try: return (D.date(int(m[1]),int(m[2]),int(m[3] or 28))-E).days
            except ValueError: return None
    if isinstance(x,(int,float)) and not isinstance(x,bool):
        if 3000<x<22000 and x==int(x): return int(x)
        if 1e8<x<2e9: return int(x//86400)
        if 1e11<x<2e12: return int(x//86400000)
num=lambda v: isinstance(v,(int,float)) and not isinstance(v,bool)
def add(out,p,d,v):
    q=[(a,float(b)) for a,b in zip(d,v) if a is not None and num(b)]
    if len(q)<100: return
    q.sort(); 
    if q[-1][0]-q[0][0]<8*365 or q[-1][0]<20400: return
    w={}
    for a,b in q: w[(a+5)//7]=(a,b)
    x=list(w.values()); 
    if len(x)<96: return
    out[p]=(np.array([a for a,_ in x],np.int32),np.array([b for _,b in x],np.float32))
def walk(o,p,out,dep=0):
    if dep>7 or len(out)>400: return
    if isinstance(o,list):
        if len(o)>=96:
            f=o[len(o)//2]
            if isinstance(f,dict):
                dk=next((k for k in ('date','d','day','t','as_of','month','week','ts','time') if day(f.get(k)) is not None),None)
                if dk:
                    d=[day(r.get(dk)) if isinstance(r,dict) else None for r in o]
                    cols={k for r in (o[len(o)//2],o[-1]) if isinstance(r,dict) for k,v in r.items() if num(v) and k!=dk}
                    for k in list(cols)[:40]: add(out,p+'[].'+k,d,[r.get(k) if isinstance(r,dict) else None for r in o])
                return
            if isinstance(f,list) and f and day(f[0]) is not None:
                d=[day(r[0]) if isinstance(r,list) and r else None for r in o]
                for c in range(1,min(12,len(f))): add(out,p+'[].%d'%c,d,[r[c] if isinstance(r,list) and len(r)>c else None for r in o])
            return
        for i,x in enumerate(o[:60]): 
            if isinstance(x,(dict,list)): walk(x,p+'[%d]'%i,out,dep+1)
    elif isinstance(o,dict):
        ds=[k for k,v in o.items() if isinstance(v,list) and len(v)>=96 and day(v[0]) is not None and day(v[-1]) is not None and day(v[-1])>day(v[0]) and (isinstance(v[0],str) or k in('d','dates','days','t','x'))]
        if ds:
            d=[day(x) for x in o[ds[0]]]
            def cols(q,pp,n=0):
                for k,v in q.items():
                    if k==ds[0]: continue
                    if isinstance(v,list) and len(v)==len(d): add(out,pp+'.'+k,d,v)
                    elif isinstance(v,dict) and n<2: cols(v,pp+'.'+k,n+1)
            cols(o,p); 
        ks=[k for k in o if day(k) is not None and isinstance(k,str)]
        if len(ks)>=96 and len(ks)>.9*len(o):
            if num(o[ks[0]]): add(out,p,[day(k) for k in ks],[o[k] for k in ks])
            elif isinstance(o[ks[-1]],dict):
                for c in [c for c,v in o[ks[-1]].items() if num(v)][:40]: add(out,p+'.*.'+c,[day(k) for k in ks],[(o[k] or {}).get(c) if isinstance(o[k],dict) else None for k in ks])
            return
        for k,v in o.items():
            if isinstance(v,(dict,list)): walk(v,p+'.'+k,out,dep+1)
def one(k):
    try:
        h=S.head_object(Bucket=B,Key=k); 
        if h['ContentLength']>40e6: return k,'big %d'%h['ContentLength'],{}
        x=S.get_object(Bucket=B,Key=k)['Body'].read(); x=gzip.decompress(x) if x[:2]==b'\x1f\x8b' else x
        if len(x)>250e6: return k,'big',{}
        out={}; walk(json.loads(x),'',out); return k,str(h['LastModified'])[:16],out
    except Exception as e: return k,type(e).__name__+str(e)[:80],{}
R={}
with ThreadPoolExecutor(4) as ex:
    for k,m,o in ex.map(one,K):
        print(k,m,len(o),flush=True)
        if o: R[k]=o
pickle.dump(R,open(O+'/series.pkl','wb')); print('docs',len(R),'series',sum(map(len,R.values())))
