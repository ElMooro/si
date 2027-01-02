import sys,os; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__))+"/src")
from common import *
import lambda_function as F
doc,hist,days=F.run(s3,write=False)
json.dump(doc,open(OUT+"/doc.json","w")); json.dump(hist,open(OUT+"/hist.json","w")); json.dump(days,open(OUT+"/days.json","w"))
print(doc["level"],doc["since"],doc["same_as_switch"],doc["copies"],doc["seconds"])
for r in doc["readings"]: print(r)
print(doc["others"]); print(doc["notices"])
try: g=js("data/copp-gate.json"); print({k:v for k,v in g["market"]["dxy"].items() if k!="hist"})
except Exception as e: print(repr(e))
