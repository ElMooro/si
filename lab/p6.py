"""the daily run's inputs as they lie in the store, to write it against real files"""
import sys,os; sys.path[:0]=["lab"]
from common import *
from concurrent.futures import ThreadPoolExecutor
K=["data/stock-order.json","data/world-indices.json","crypto-lab-bank/v1/binance.json.gz","sharadar-bank/_state.json","sharadar-bank/tickers.json.gz","sharadar-bank/actions.json.gz","data/smart-money-footprints/etfs.json","data/commodity-monitor.json","data/crypto-map.json","market-cycle-bank/v1/live-SPX.json.gz","data/copp-gate.json","data/best-trades.json"]
for p in ("sharadar-bank/sep/d/2026/","sharadar-bank/sfp/d/2026/"): K+=[k for k,*_ in ls(p,400)][-14:]
def page(p):
    o=[]
    for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B,Prefix=p): o+=[x["Key"] for x in pg.get("Contents") or []]
    return o
for p in ("sharadar-bank/sep/d/2026/","sharadar-bank/sfp/d/2026/"): K+=page(p)[-14:]
for p in ("data/warm/etf-bank/ledger/","asset-returns-bank/","market-cycle-bank/v1/","world-indices-bank/","data/warm/commodity-monitor/"): K+=page(p)
def get(k):
    try: b=s3.get_object(Bucket=B,Key=k)["Body"].read()
    except Exception as e: print(k,repr(e)[:80]); return
    f=OUT+"/s3/"+k; os.makedirs(os.path.dirname(f),exist_ok=True); open(f,"wb").write(b)
K=sorted(set(K)); 
with ThreadPoolExecutor(16) as ex: list(ex.map(get,K))
print(len(K)); print([ (p,page(p)[-4:]) for p in("sharadar-bank/daily/d/2026/","data/etf-universe")])
