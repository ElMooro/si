import json,gzip,base64
from pack import raw
r=json.loads(raw("sharadar-bank/actions.json.gz"))["rows"]
print([(x[0],x[4]) for x in r if x[2]=="AAPL" and x[1]=="dividend" and x[0]<"2014-12"][-10:],[(x[0],x[4]) for x in r if x[2]=="NVDA" and x[1]=="dividend" and "2023"<x[0]<"2025"])
for k in ("data/explosive.json","data/explosive/record.json","data/explosive/m/9.json"):
    print("@@"+k+" "+base64.b64encode(gzip.compress(raw(k))).decode())
