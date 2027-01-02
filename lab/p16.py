import sys; sys.path[:0]=["lab"]
from common import *
p=s3.get_paginator("list_objects_v2"); n=0
for pg in p.paginate(Bucket=B,Prefix="data/desktop/e2e/"):
    for o in pg.get("Contents",[]):
        k=o["Key"]
        if any(x in k for x in("00j20c","00b-","00a1-")): print(k,o["Size"],o["LastModified"]); open(OUT+"/"+k.split("/")[-1],"wb").write(s3.get_object(Bucket=B,Key=k)["Body"].read())
