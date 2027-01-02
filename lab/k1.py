from common import *
import re,sys
K="""best-trades best-setups buy-check/screener combined-score combined-score/stocks secretary-latest katlin bottom firm-book sizing finviz-signals investor-styles investor-styles/trades patent-velocity
post-earnings-mean-rev buyback-yield-ranking skew-tail-hedging asset-compass asset-picker asset-picker/ideas pick-models pick-models/stocks fortress opportunities boom-radar boom-signs chokepoint cyclical-bagger 52wk-quality-breakout
ai-infra-stack ai-rerating-radar cef-discount reit-nav-discount resilience sector-emergence predictability earnings earnings-cascade dislocations deep-value-overlap deep-value nobrainers precatalyst-vol-expansion pre-pump-signals
pead-signals quality-on-sale spinoff-desk theme-rotation theme-second-wave theme-heat theme-tiers rotation-chains starmine magic-formula stat-arb pairs-arb industry-rotation floor-audit decision-desk trend-engine paper-book fast-filings
ma-reversion insider-buys-enriched merger-arb-risk market-map stock-valuations regime-board regime-conditional-router fed-pivot-factor-trades master-ranker smart-beta beta-laggards bagger-engine stealth-accumulation upside-radar
opportunity-finder attention-signals buzz-velocity event-desk conviction alpha-council whats-hot leaders stock-buying accumulation-radar stock-xray sell-signals risk-reward portfolio-builder asset-picker/board crypto-etf-arb index-recon
merger-arb capture-gap bottleneck-boom supply-inflection canary-warroom strategist ai-brief digest-trends market-ai equity-confluence multi-tf-convergence pm-decision financial-secretary options-confluence squeeze-pretrigger theses upside-theses
nobrainers-rationale quantum-desk wyckoff-desk debate watchlist-debate explosive fallen-giants where-to-hide season sector-tilt desk-allocator hidden-gems sell-rules khalid-candidates strength momentum-scanner failed-pattern-reversal gap-fill-confirm""".split()
B_=re.compile(r"\b(buy|buys|buying|accumulate|overweight|long|enter|ready|actionable|own)\b",re.I)
def short(x,d=0):
    if isinstance(x,dict): return {k:(short(v,d+1) if d<1 else type(v).__name__) for k,v in list(x.items())[:26]}
    if isinstance(x,list): return "[%d]"%len(x)
    return x[:70] if isinstance(x,str) else x
def walk(x,p,acc,n=0):
    if n>7: return
    if isinstance(x,dict):
        for k,v in x.items(): walk(v,p+"."+str(k)[:30],acc,n+1)
    elif isinstance(x,list):
        for v in x[:400]: walk(v,p+"[]",acc,n+1)
    elif isinstance(x,str) and B_.search(x): acc.setdefault(p,[0,x[:160]]); acc[p][0]+=1
for k in K:
    try: d=json.loads(raw("data/%s.json"%k))
    except Exception as e: print("\n### %s MISSING %s"%(k,type(e).__name__)); continue
    print("\n### %s  %s"%(k,json.dumps(short(d),default=str)[:900]))
    if isinstance(d,dict):
        for kk,v in d.items():
            r=v[0] if isinstance(v,list) and v and isinstance(v[0],dict) else None
            if r and any(q in r for q in ("ticker","symbol","t","sym")): print("  %s[%d] %s"%(kk,len(v),json.dumps(short(r),default=str)[:600]))
        acc={}; walk(d,"",acc)
        for p,(n,s) in sorted(acc.items(),key=lambda a:-a[1][0])[:14]: print("   ~ %s x%d: %s"%(p,n,s))
