from common import *
def s(x,d=0):
    if isinstance(x,dict): return {k:(s(v,d+1) if d<3 else type(v).__name__) for k,v in list(x.items())[:14]}
    if isinstance(x,list): return [s(x[0],d+1),len(x)] if x and d<4 else len(x)
    return x[:40] if isinstance(x,str) else x
for k,ps in {"buy-check":[""],"buy-check/screener":["head"],"regime-board":["tables"],"opportunity-finder":["columns","rows","live","setups"],"pairs-arb":["pairs"],"upside-theses":[""],"stat-arb":["rows","setups"],"risk-reward":["columns","rows"],"where-to-hide":["rows"],"decision-desk":["conclusion"],"investor-styles":["styles"],"portfolio-builder":["hedge"],"strategist":[""],"alerts":[""],"stock-xray":["cards"],"industry-rotation":["leaders"],"market-ai":["stocks"]}.items():
    try: d=json.loads(raw("data/%s.json"%k))
    except Exception as e: print(k,"ERR",e); continue
    print("\n#",k,list(d)[:40])
    for p in ps:
        v=d.get(p) if p else d
        if isinstance(v,dict) and k in("stock-xray","investor-styles"): v=dict(list(v.items())[:1])
        print("  ",p,json.dumps(s(v),default=str)[:1900])
