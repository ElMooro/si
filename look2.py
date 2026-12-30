import json,collections
from pack import raw
A=json.loads(raw("sharadar-bank/actions.json.gz"));r=A["rows"]
print(len(r),A.get("columns"),collections.Counter(x[1] for x in r))
for a in ("tickerchangefrom","tickerchangeto","dividend","spinoffdividend","split","delisted","spinoff"):
    print(a,[x for x in r if x[1]==a and x[0]>="2026-12-01"][-4:], "future", sum(1 for x in r if x[1]==a and x[0]>"2026-12-29"))
print(json.loads(raw("sharadar-bank/_state.json")).keys())
import re
for k in ("data/stock-order.json","data/smart-money-footprints/etfs.json"):
    d=json.loads(raw(k)); print(k,{a:(type(b).__name__,len(b) if hasattr(b,'__len__') else b, str(b)[:200]) for a,b in d.items()})
from pack import s3,BUCKET
for p in ("sharadar-bank/","data/sp500","data/spx"):
    print([ (o["Key"],o["Size"]) for o in s3().list_objects_v2(Bucket=BUCKET,Prefix=p,Delimiter="/").get("Contents",[])])
