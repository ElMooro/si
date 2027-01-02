from common import *
import re
def short(x,d=0):
    if isinstance(x,dict): return {k:(short(v,d+1) if d<1 else type(v).__name__) for k,v in list(x.items())[:26]}
    if isinstance(x,list): return "[%d]"%len(x)
    return x[:50] if isinstance(x,str) else x
for k in "risk-reward risk-reward/picks stat-arb industry-rotation event-desk ways-in/one ways-in/t/CCC season/live options-confluence options-analytics pump-mechanics correlation-break-trades trade-tickets stock-signals earnings-confluence cross-asset-confirm spx-beaters attention-signals risk-sizer canary-warroom season desk-allocator portfolio-builder".split():
    try: d=json.loads(raw("data/%s.json"%k))
    except Exception as e: print("\n### %s MISSING"%k); continue
    print("\n### %s %s"%(k,json.dumps(short(d),default=str)[:600]))
    n=[0]
    def rr(x,p,dd=0):
        if isinstance(x,dict):
            for kk,v in list(x.items())[:60]: rr(v,p+"."+kk,dd+1) if dd<4 else None
        elif isinstance(x,list) and x and isinstance(x[0],dict) and n[0]<14: n[0]+=1; print("   %s[%d] %s"%(p,len(x),json.dumps({a:(str(b)[:22]) for a,b in list(x[0].items())[:14]},default=str)[:330]))
    rr(d,"")
ks=[o["Key"] for o in s3.list_objects_v2(Bucket=B,Prefix="data/ways-in/",MaxKeys=8).get("Contents",[])]; print(ks)
