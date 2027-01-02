from common import *
import urllib.request, urllib.parse, jh_pass, time, sys
sys.path[:0]=["main/scripts/spx_direction","main/scripts/market_ai"]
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
ids="""HQMCB10YRP HQMCB10YR HQMCB5YRP HQMCB30YRP BOGMBASE TOTRESNS M2SL M2NS WALCL WTREGEN WRESBAL RRPONTSYD NFCI ANFCI NFCICREDIT NFCILEVERAGE STLFSI4 DFF USREC DGS10 GS10 GS2 TB3MS AAA BAA DAAA DBAA CPIAUCSL
 BORROW BAMLC0A1CAAAEY BAMLC0A0CMEY BAMLC0A2CAAEY BAMLC0A0CM BAMLC7A0C1015YEY TOTBKCR TLAACBW027SBOG MZMSL DTWEXBGS""".split()
with ThreadPoolExecutor(6) as ex:
    for s,d in ex.map(one,ids):
        o=d.get("obs") or []; S[s]=d; print(s,len(o),o[:1],o[-2:],{k:v for k,v in d.items() if k!="obs"})
Y={}
for s in ("^GSPC",):
    try: d=get(P+"/yf-ohlc?symbol="+urllib.parse.quote(s)+"&range=max&interval=1d"); Y[s]=[(b["time"],b["close"]) for b in d["bars"]]; print(s,len(d["bars"]),d["bars"][0],d["bars"][-2:])
    except Exception as e: print(s,repr(e)[:200])
import sources
key=sources.fred_key(); V={}
for s in ("HQMCB10YRP","BOGMBASE","M2SL"):
    try:
        V[s]=[(o["date"],o["realtime_start"],o["realtime_end"],o["value"]) for o in sources.fred(s,key,realtime_start="1990-01-01",realtime_end="9999-12-31",observation_start="1984-01-01")]
        print("vint",s,len(V[s]),V[s][0],V[s][-3:])
    except Exception as e: print("vint",s,repr(e)[:200])
def api(path,**q):
    q.update(api_key=key,file_type="json"); return json.loads(urllib.request.urlopen("https://api.stlouisfed.org/fred/"+path+"?"+urllib.parse.urlencode(q),timeout=60).read())
try:
    print(api("series",series_id="HQMCB10YRP")["seriess"]); r=api("series/release",series_id="HQMCB10YRP")["releases"]; print(r)
    print(api("series/vintagedates",series_id="HQMCB10YRP",sort_order="desc",limit=40)["vintage_dates"])
except Exception as e: print("meta",repr(e)[:200])
json.dump({"S":S,"Y":Y,"V":V},open(OUT+"/in.json","w"))
for k in ("data/regime-verdict.json","data/copp-gate.json","data/crisis-alarm.json","data/liquidity-history.json","data/sp500-direction.json","data/liquidity-inflection.json","data/bofa-heat.json","data/decision-desk.json","data/moves/board.json"):
    try: b=raw(k); open(OUT+"/"+k.replace("/","__"),"wb").write(b); print("== ",k,len(b))
    except Exception as e: print(k,repr(e)[:100])
for p in ("data/moves/","data/moves/credit/","ice-bofa","data/ice","data/warm/ice","data/bofa","data/liquid","data/warm/fred"): print(p,ls(p,60,"/"))
