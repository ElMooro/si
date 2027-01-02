from common import *
import re
B_=re.compile(r"\b(buy|accumulate|overweight|long|enter|ready|actionable)\b",re.I)
def short(x,d=0):
    if isinstance(x,dict): return {k:(short(v,d+1) if d<1 else type(v).__name__) for k,v in list(x.items())[:22]}
    if isinstance(x,list): return "[%d]"%len(x)
    return x[:60] if isinstance(x,str) else x
def walk(x,p,acc,n=0):
    if n>7: return
    if isinstance(x,dict):
        for k,v in x.items(): walk(v,p+"."+str(k)[:30],acc,n+1)
    elif isinstance(x,list):
        for v in x[:400]: walk(v,p+"[]",acc,n+1)
    elif isinstance(x,str) and B_.search(x): acc.setdefault(p,[0,x[:130]]); acc[p][0]+=1
for k in "best-ideas convergence-radar earnings-whisper sequence-alpha quantum-desk readthrough supply-chain-graph ways-in risk-sizer hot-stocks-digest debate pm-decision sector-rotation sector-tilt smart-money-13f event-desk theme-momentum momentum-breakout early-movers allocator portfolio-builder pump-radar-summary master-allocation fed-pivot-factor-trades regime-conditional-router put-call-extreme trend-reversal asset-discovery boom-stage engine-recommendations rotation-dashboard industry-boom alpha-compass macro-sector-playbook explosive ticker-views/index tool-verdicts live-scorecard data/report".split():
    try: d=json.loads(raw("data/%s.json"%k))
    except Exception as e: print("\n### %s MISSING"%k); continue
    print("\n### %s %s"%(k,json.dumps(short(d),default=str)[:420]))
    def rr(x,p,n=0):
        if isinstance(x,dict):
            for kk,v in list(x.items())[:60]: rr(v,p+"."+kk,n+1) if n<4 else None
        elif isinstance(x,list) and x and isinstance(x[0],dict) and any(q in x[0] for q in ("ticker","symbol","t","sym","etf")): print("   %s[%d] %s"%(p,len(x),json.dumps(short(x[0],1),default=str)[:230]))
    rr(d,"")
    acc={}; walk(d,"",acc)
    for p,(n,s) in sorted(acc.items(),key=lambda a:-a[1][0])[:6]: print("   ~ %s x%d: %s"%(p,n,s))
for k in ("screener/data.json","equity-research/AAPL.json"):
    try: d=json.loads(raw(k)); print("\n###",k,json.dumps(short(d),default=str)[:900]); acc={}; walk(d,"",acc); print(list(acc.items())[:12])
    except Exception as e: print(k,e)
