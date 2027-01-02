import sys; sys.path[:0]=["main/aws/shared","main/aws/lambdas/justhodl-spx-options-volume/source"]
from common import *
import lambda_function as L
d=L.run(s3,write=len(sys.argv)>1 and sys.argv[1]=="write"); json.dump(d,open(OUT+"/doc.json","w")); print(d["today"]); print(d["say"]); print(d["kinds"]); print(d["days"],d["first"],d["asked"],d["seconds"],len(json.dumps(d))); print(d["huge"][-12:])
