import sys,os,json,time,urllib.request
sys.path[:0]=[os.getcwd()+"/scripts/new_orders",os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/aws/shared"]
import store as S, sources as X, jh_pass
from concurrent.futures import ThreadPoolExecutor
def one(kv):
    k,sym=kv
    try:
        d=json.loads(S.web("https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?symbol=%s&range=max&interval=%s"%(urllib.request.quote(sym),"1d" if k.startswith("sp") else "1mo"),90,tries=2))
        b=d["bars"]; f=lambda t: time.strftime("%y-%m-%d %H:%M",time.gmtime(t))
        return k,{q:v for q,v in d.items() if q!="bars" and not isinstance(v,(list,dict))},len(b),[f(x["time"]) for x in b[-4:]],[f(x["time"]) for x in b[len(b)//2:len(b)//2+2]],[x["close"] for x in b[-3:]] if k=="sp" else 0
    except Exception as e: return k,str(e)[:80]
with ThreadPoolExecutor(8) as p:
    for r in p.map(one,dict(X.INDEX,sp="^GSPC",sptr="^SP500TR").items()): print(*r)
