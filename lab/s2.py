"""S&P 500 bars as the chart reads them, sector funds, and what options volume is stored"""
from common import *
import urllib.request, urllib.parse, jh_pass, sys
P="https://justhodl-data-proxy.raafouis.workers.dev"
def get(u):
    try:
        r=urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"Mozilla/5.0"}),timeout=60); b=r.read(); return json.loads(gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b)
    except Exception as e: print("fail",u,repr(e)[:200]); return None
for s in ["^GSPC","SPY","XLK","XLF","XLE","XLV","XLI","XLY","XLP","XLU","XLB","XLRE","XLC"]:
    for nm,q in (("live","&range=max&interval=1d&nowarehouse=1"),("bank","&range=max&interval=1d")):
        if nm=="bank" and s!="^GSPC": continue
        d=get(P+"/yf-ohlc?symbol="+urllib.parse.quote(s)+q)
        if d: json.dump(d,open(OUT+"/%s-%s.json"%(s.strip("^"),nm),"w")); print(s,nm,[ (k,(len(v) if hasattr(v,"__len__") else v)) for k,v in d.items()][:14])
print("---- explosive-bank"); 
for x in ls("explosive-bank/",50): print(x)
print("---- asset-returns-bank"); print(len(ls("asset-returns-bank/",200)), ls("asset-returns-bank/",80))
for p in ("data/warm/occ/","data/warm/occ-volume/","data/warm/cboe/","gamma-vol-bank/","options-bank/","data/warm/options/","spx-direction/","sharadar-bank/m/","data/warm/asset-returns/"):
    print("----",p); print(ls(p,40,"/"))
