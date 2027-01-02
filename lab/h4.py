from common import *
import boto3,glob
fn=boto3.client("lambda",region_name="us-east-1"); L={}
for pg in fn.get_paginator("list_functions").paginate(): L.update({f["FunctionName"]:f["LastModified"][:19] for f in pg["Functions"]})
W=sorted(p.split("/")[-3] for p in glob.glob("main/aws/lambdas/*/source/lambda_function.py") if "copp_gate" in open(p).read())
new=[w for w in W if L.get(w,"")>="2027-01-02T04:05"]; print(len(W),"new",len(new),"last",max(L[w] for w in new) if new else None,"first",min(L[w] for w in new) if new else None); print("left",[w[9:] for w in W if w not in new]); print("missing",[w for w in W if w not in L])
t=sorted(L[w] for w in new); print(t[::12])
