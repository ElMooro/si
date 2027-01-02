import sys,json,csv,io,datetime as dt
sys.path.insert(0,"/home/claude/si/aws/lambdas/justhodl-spx-options-volume/source"); sys.path.insert(0,"/home/claude/si/aws/shared")
import ov_core as O, copp_gate as G
D="/home/claude/out/o3/"
def iso(x): m,d,y=x.split("/"); return "%s-%02d-%02d"%(y,int(m),int(d))
def rd(f,c,p):
    out={}
    for r in csv.reader(open(D+f)):
        try: out[iso(r[0].strip())]=(int(r[c]),int(r[p]))
        except Exception: pass
    return out
I=rd("indexpcarchive.csv",1,2); S=rd("spxpc.csv",3,2); N=json.load(open(D+"daily.json"))
L={}
for k,v in N.items():
    if v:
        q=next((v[z] for z in v if z.startswith("SPX")),None)
        if q: L[k]=(q[0]["call"],q[0]["put"])
print(len(I),min(I),max(I),len(S),len(L))
rows=[[d,*I[d],"i"] for d in sorted(I) if d<"2010-10-01"]+[[d,*S[d],"s"] for d in sorted(S) if "2010-10-01"<=d<"2019-10-07"]+[[d,*L[d],"s"] for d in sorted(L)]
# warm-up of the second series
warm=[[d,*S[d],"s"] for d in sorted(S) if d<"2010-10-01"]
px=json.load(open("/home/claude/out/s2/GSPC-live.json")); px=px if isinstance(px,list) else px.get("bars") or px.get("rows")
def nd(x): return x if isinstance(x,str) else (dt.date(1970,1,1)+dt.timedelta(days=int(x if x<1e6 else x//86400))).isoformat()
closes={nd(r[0] if isinstance(r,list) else r["time"]):(r[1] if isinstance(r,list) else r["close"]) for r in px}
print(len(closes),max(closes))
M=O.measure(rows,closes)
print(len(M),sum(m["huge"] for m in M)); print(M[-1]); print([ (m["d"],m["adj"],m["place"],m["kind"],m["move"]) for m in M if m["huge"]][-25:])
for lab,a,b in (("2005-2012","2003","2012-12-31"),("2013-2019","2013","2019-12-31"),("2020-","2020","2099"),("early","2003","2014-12-31"),("late","2015","2099"),("2008","2007-10-09","2009-03-09"),("covid","2019-09-16","2020-03-23")):
    s=O.study(M,closes,a,b); print("==",lab)
    for k,v in s.items(): print("  %-11s"%k,v)
c=G.copp(G.weekly(sorted(closes.items()))); st=dict(zip([d for d,_ in c],G.states([v for _,v in c])))
def cp(d): m=G.monday(G.day_number(d))-7; return st.get(m)
for w in "rf":
    print("== copp",w); [print("  %-11s"%k,v) for k,v in O.study(M,closes,copp=cp,want=w).items()]
