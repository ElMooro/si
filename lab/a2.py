from common import *
import urllib.request, csv, io
def get(u,h={}):
    try:
        r=urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"Mozilla/5.0","Accept-Encoding":"gzip",**h}),timeout=90); b=r.read(); return gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b
    except Exception as e: return ("ERR "+repr(e)[:120]).encode()
b=get("https://stats.bis.org/api/v1/data/WS_CBTA/all/all?detail=dataonly&format=csv"); print("cbta",len(b),b[:400]); open(OUT+"/cbta.csv","wb").write(b)
for u in ("https://data-api.ecb.europa.eu/service/data/ILM/W.U2.C.A070100.U2.EUR?format=csvdata&detail=dataonly","https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/2006&Dateto=now&SeriesCodes=YWWB9T9,RPWB55A&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N"):
    b=get(u); print(u[:60],len(b),b[:200],b[-200:])
for k in ("data/treasury-noise.json","data/cb-injection.json","data/cb-stance.json","data/fed-nlp.json","data/primary-dealers.json","data/nyfed-pd.json","data/soma-heat.json","data/fed-nlp-history.json","data/plumbing-history.json","data/liquidity-history.json","data/market-regime.json","data/macro-regime.json","data/regime-board.json","data/auction-grades.json","data/launcher.json"):
    try: b=raw(k); open(OUT+"/"+k.replace("/","__"),"wb").write(b); print("==",k,len(b))
    except Exception as e: print("--",k,repr(e)[:60])
for p in ("data/cb-tone/","data/auction-desk","data/treasury-noise","data/warm/auction","data/regime","data/warm/bis","data/fed-buying/","data/nyfed","data/primary","auction","data/soma-heat","data/warm/nyfed-pd/"): print(p,ls(p,40,"/")[:25])
