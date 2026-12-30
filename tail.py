"""the days after the record: cut the packed closes 13 sessions back, add those sessions from the day files, compare with the whole pack"""
import sys,json,statistics as st
sys.path.insert(0,"aws/lambdas/justhodl-explosive/source")
import boto3, lambda_function as L, xp_build as B
s3=boto3.client("s3",region_name="us-east-1"); K=13
head,live=B.unpack(L.raw(s3,L.BANK+"live.bin.gz")); days=head["days"]; cut=days[-1-K]; new=days[-K:]
print("cut",cut,"new",new[0],new[-1],L.newer(s3,"sep",cut)==new,L.newer(s3,"sfp",cut)==new)
g=lambda k,d: json.loads(L.raw(s3,"sharadar-bank/%s/d/%s/%s.json.gz"%(k,d[:4],d)))
base={**g("sep",cut),**g("sfp",cut)}; tail={d:{**g("sep",d),**g("sfp",d)} for d in new}
act=json.loads(L.raw(s3,"sharadar-bank/actions.json.gz"))["rows"]; sp,pay,ren=L.since(act,cut,new[-1]); print("splits",len(sp),"paid",len(pay),"renamed",len(ren))
old={v:k for k,v in ren.items()}; full={t:(list(c),r["n"]) for t,(r,c,d) in live.items()}; short={}
for t,(r,c,d) in live.items():
    b=base.get(t) or base.get(ren.get(t))
    if r["n"]<K+61 or not b: continue
    name=ren.get(t,t); short[name]=[dict(r,t=name,n=r["n"]-K,all=r["all"]-K,p=(b[6] if len(b)>6 and b[6] else b[3])),c[:-K],d[:-K]]
n0=len(short); B.extend(short,new,tail,sp,pay,ren); off=[]; mx=[]
for t,(r,c,d) in short.items():
    f=full.get(t)
    if not f: off.append((t,"missing")); continue
    e=max(abs(a/b-1) for a,b in zip(c[-K:],f[0][-K:])); mx.append(e)
    if e>.004: off.append((t,round(e,4),t in sp,t in pay,t in ren.values() or t in ren))
print("names",n0,"median gap",st.median(mx),"over 0.4%:",len(off)); print(off[:60])
for t in ("CABO","CRIS","IRDM","CHMI","TANH","STEM","GLDW"):
    print(t,[round(x,3) for x in short[t][1][-15:]],"| pack",[round(x,3) for x in full[t][0][-15:]],"| files",[(d[5:],tail[d].get(t) and (tail[d][t][3],tail[d][t][5],tail[d][t][6],round(tail[d][t][3]*tail[d][t][4]/1e6,1))) for d in new],[a for a in act if a[2]==t and a[0]>"2026-11-25"])
