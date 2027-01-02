from common import *
for k in ("data/khalid.json","data/khalid-engine.json"):
    try: d=json.loads(raw(k))
    except Exception as e: print(k,type(e).__name__); continue
    print(k,d.get("generated_at"),d.get("stance"),json.dumps(d.get("decision"))[:500]); print([ (a,type(b).__name__,len(b) if hasattr(b,'__len__') else b) for a,b in d.items()])
    for a,b in d.items():
        if isinstance(b,list) and b and isinstance(b[0],dict): print("  ",a,len(b),{x:str(b[0].get(x))[:60] for x in list(b[0])[:14]})
    t=json.dumps(d); import re; print(sorted({m.group(0) for m in re.finditer(r"[A-Z_]*(?:BUY|READY|SNIPE|ACCUM)[A-Z_]*",t)}))
