from common import *
d=json.loads(raw("data/market-ai.json"))
def s(x,d=0):
    if isinstance(x,dict): return {k:(s(v,d+1) if d<4 else type(v).__name__) for k,v in list(x.items())[:8]}
    if isinstance(x,list): return [s(x[0],d+1),len(x)] if x and d<5 else len(x)
    return x[:30] if isinstance(x,str) else x
print(json.dumps(s(d["funds"]))[:3000]); print(json.dumps(s(d.get("read")))[:800]); print(d["call_file"]); print(json.dumps(s(d["assets"][0]))[:900])
