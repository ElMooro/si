from common import *
import re
B_=re.compile(r"\b(buy|accumulate|overweight|go long|lever|load)\b",re.I)
def walk(x,p,acc,n=0):
    if n>9: return
    if isinstance(x,dict):
        for k,v in x.items(): walk(v,p+"."+(str(k)[:26] if len(x)<60 else "*"),acc,n+1)
    elif isinstance(x,list):
        for v in x[:400]: walk(v,p+"[]",acc,n+1)
    elif isinstance(x,str) and B_.search(x): acc.setdefault(p,[0,[]]); acc[p][0]+=1; len(acc[p][1])<3 and acc[p][1].append(x[:140])
for k in "data/report.json intelligence-report.json data/intelligence.json data/ai.json data/ai/verdict.json data/ai/market.json data/ai-student-desk.json data/analyst-actions.json data/estimate-revisions.json data/supply-chain-graph.json data/canary-warroom.json data/position-monitor.json data/pm-decision.json data/my-brief-public.json data/ai-brief.json data/calls.json data/portfolio-engine.json data/ticker-views/A.json data/investor-lenses.json data/start-of-day.json data/final-decisions.json data/strategist.json data/weekly-ai-review.json data/devils-advocate.json data/basket-var.json data/firm-book.json data/signal-portfolio.json data/strategy-portfolio.json data/leadlag-graph.json".split():
    try: d=json.loads(raw(k))
    except Exception as e: print("\n### %s MISSING"%k); continue
    print("\n###",k,list(d)[:40] if isinstance(d,dict) else len(d)); acc={}; walk(d,"",acc)
    for p,(n,s) in sorted(acc.items(),key=lambda a:-a[1][0])[:14]: print("   ~ %s x%d: %s"%(p,n,s[:2]))
    if isinstance(d,dict):
      for q in ("top_picks",): print("   tp",json.dumps(d.get(q))[:500] if d.get(q) else None)
