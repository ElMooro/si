import boto3, gzip, json, os
from botocore.config import Config
B="justhodl-dashboard-live"; OUT=os.environ.get("OUT","/tmp")
s3=boto3.client("s3",region_name="us-east-1",config=Config(max_pool_connections=64,retries={"max_attempts":6}))
def raw(k):
    b=s3.get_object(Bucket=B,Key=k)["Body"].read()
    return gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b
def js(k): return json.loads(raw(k))
def ls(p,n=60,d=None):
    r=s3.list_objects_v2(Bucket=B,Prefix=p,MaxKeys=n,**({"Delimiter":d} if d else {}))
    return [(o["Key"],o["Size"],str(o["LastModified"])[:16]) for o in r.get("Contents",[])]+[x["Prefix"] for x in r.get("CommonPrefixes",[])]
def shape(x,depth=0,k=12):
    pad="  "*depth
    if isinstance(x,dict):
        return "{\n"+"".join(pad+"  "+str(a)[:60]+": "+(shape(v,depth+1,k) if depth<3 else str(v)[:120])+"\n" for a,v in list(x.items())[:k if depth else 60])+pad+("  ... %d keys\n"%len(x) if len(x)>k else "")+pad+"}"
    if isinstance(x,list):
        return "[%d] "%len(x)+(shape(x[0],depth+1,40) if x else "")
    return repr(x)[:160]
