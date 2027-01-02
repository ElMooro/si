from common import *
import urllib.request, urllib.parse, jh_pass, time
from concurrent.futures import ThreadPoolExecutor
P="https://justhodl-data-proxy.raafouis.workers.dev"
def get(u,t=90):
    r=urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"Mozilla/5.0"}),timeout=t); b=r.read(); return json.loads(gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b)
S={}
def one(s):
    for k in range(3):
        try: return s,get(P+"/series?id="+urllib.parse.quote("FRED:"+s))
        except Exception as e: er=repr(e)[:150]; time.sleep(3)
    return s,{"err":er}
ids="BAMLH0A3HYC BAMLH0A3HYCSYTW BAMLH0A3HYCEY SOFR SOFR99 DFEDTAR DFEDTARU DFEDTARL IORB IOER DFF DTB3 TB3MS DTWEXBGS DTWEXM OBFR".split()
with ThreadPoolExecutor(6) as ex:
    for s,d in ex.map(one,ids):
        o=d.get("obs") or []; S[s]=d; print(s,len(o),o[:1],o[-2:],{k:v for k,v in d.items() if k!="obs"})
Y={}
for s in ("DX-Y.NYB","^GSPC","^SP500TR","BIL"):
    for q in ("","&nowarehouse=1"):
        try: d=get(P+"/yf-ohlc?symbol="+urllib.parse.quote(s)+"&range=max&interval=1d"+q); Y[s+q]=d; print(s,q,{k:v for k,v in d.items() if k!="bars"},len(d["bars"]),d["bars"][0],d["bars"][-2:])
        except Exception as e: print(s,q,repr(e)[:200])
json.dump({"S":S,"Y":Y},open(OUT+"/in.json","w"))
for k in ("data/repo-history/GC_SURVEY.json","data/risk-on-off.json","data/money-markets.json","data/plumbing-gauges.json","data/canary-record.json","data/crisis-score.json","data/repo-market.json","data/alarm-board.json","data/regime-verdict.json","data/final-decisions.json","data/cash-rates.json","data/copp-gate.json","data/bofa-heat.json","data/quant-tools/spx.json"):
    try: b=raw(k); open(OUT+"/"+k.replace("/","__"),"wb").write(b); print("== ",k,len(b)); print(shape(json.loads(b))[:1500])
    except Exception as e: print(k,repr(e)[:100])
for p in ("money-markets-bank/v1/","data/repo-history/","data/warm/nyfed/","risk-on-off-bank/","data/plumbing-gauges/"): print(p,ls(p,60,"/"))
