from common import *
import urllib.request, urllib.parse, jh_pass, time, re
from managed_secret import managed_secret
from concurrent.futures import ThreadPoolExecutor
P="https://justhodl-data-proxy.raafouis.workers.dev"
KEY=managed_secret(("FRED_API_KEY",),("/justhodl/fred/api-key",)).strip()
def get(u,t=60):
    r=urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"Mozilla/5.0"}),timeout=t); b=r.read(); return json.loads(gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b)
F="""WALCL TREAST WSHOBL WSHONBNL WSHONBIIL WSHOICL WSHOMCB WSHOFADSL WSHOSHO WRESBAL WTREGEN RRPONTSYD TOTRESNS TLAACBW027SBOG GDP BOGMBASE
DGS30 DGS20 DGS10 DGS5 DGS2 DTB3 DFF DFEDTAR DFEDTARU DFEDTARL SOFR SOFR99 SOFR75 IORB IOER EFFR MORTGAGE30US T5YIFR T10YIE T5YIE BAA10Y AAA10Y DBAA
VIXCLS NFCI ANFCI STLFSI4 ICSA CCSA SAHMREALTIME UNRATE USREC PAYEMS INDPRO DTWEXBGS DTWEXM TEDRATE PCEPILFE CPIAUCSL MICH DRTSCILM UMCSENT SWPT WLCFLPCL WLCFLL WORAL RPONTSYD
ECBASSETSW JPNASSETS UKASSETS BORROW TOTBORR DISCBORR HQMCB10YRP CPFF DRSFRMACBS TREAS10Y TREAS5T10 TREAS1T5""".split()
S={}
def one(s):
    er=""
    for k in range(3):
        try:
            d=get("https://api.stlouisfed.org/fred/series/observations?file_type=json&observation_start=1950-01-01&series_id=%s&api_key=%s"%(s,KEY))
            return s,{o["date"]:float(o["value"]) for o in d["observations"] if o["value"] not in (".","")}
        except Exception as e: er=re.sub(re.escape(KEY),"",repr(e))[:100]; time.sleep(4)
    return s,er
with ThreadPoolExecutor(4) as ex:
    for s,d in ex.map(one,F):
        if isinstance(d,str): print("FAIL",s,d); continue
        S[s]=d; k=sorted(d); print(s,len(k),k[0],k[-1],d[k[-1]])
def px(s):
    try: return s,get(P+"/series?id="+urllib.parse.quote("FRED:"+s)).get("obs") or []
    except Exception as e: return s,repr(e)[:90]
with ThreadPoolExecutor(6) as ex:
    for s,o in ex.map(px,"BAMLH0A0HYM2 BAMLH0A3HYC BAMLC0A0CM BAMLC0A4CBBB BAMLH0A3HYCSYTW".split()):
        if isinstance(o,str): print("FAIL",s,o); continue
        S["W:"+s]={a:b for a,b in o if b is not None}; print("W",s,len(o),o[:1],o[-1:])
def yf(s):
    try: return s,get(P+"/yf-ohlc?symbol="+urllib.parse.quote(s,safe="")+"&range=max&interval=1d&nowarehouse=1")["bars"]
    except Exception as e: return s,repr(e)[:90]
with ThreadPoolExecutor(6) as ex:
    for s,b in ex.map(yf,"^GSPC ^SP500TR DX-Y.NYB ^BKX ^MOVE GC=F ^TYX ^TNX KRE ^NDX TLT BTC-USD".split()):
        if isinstance(b,str): print("FAIL",s,b); continue
        S["Y:"+s]={time.strftime("%Y-%m-%d",time.gmtime(x["time"])):x["close"] for x in b if x.get("close")}; k=sorted(S["Y:"+s]); print("Y",s,len(k),k[0],k[-1],S["Y:"+s][k[-1]])
json.dump(S,open(OUT+"/S.json","w"))
D="""data/fed-buying.json data/fed-buying/history.json data/fed-buying/money.json data/fed-buying/money-history.json data/fed-buying/loans.json data/repo-history/GC_SURVEY.json
data/auction-desk.json data/auction-desk/history.json data/fed-speak.json data/cb-tone.json data/cb-tone/history.json data/fed-nlp.json data/plumbing-gauges.json data/plumbing-gauges/history.json data/money-markets.json data/risk-on-off.json data/regime-verdict.json
data/final-decisions.json data/global-liquidity.json data/liquidity-reversal.json data/liquidity-pulse.json data/liquidity-inflection.json data/fedwatch-rate-probability.json data/fedwatch.json data/central-banks.json data/asset-returns.json data/moves/fedrepo.json data/moves/fedbuy.json data/securities-held-outright.json data/copp-gate.json data/fred-desk-heat/soma.json""".split()
for k in D:
    try: b=raw(k); open(OUT+"/"+k.replace("/","__"),"wb").write(b); print("==",k,len(b)); 
    except Exception as e: print("--",k,repr(e)[:80])
for p in ("data/auction","data/fed","data/cb-","data/liquid","data/moves/","data/global-liq","data/central","data/soma","data/h41","data/plumbing","data/qe"): print(p,[x for x in ls(p,80,"/")][:60])
