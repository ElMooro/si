import boto3,gzip,json,collections
s3=boto3.client("s3",region_name="us-east-1"); B="justhodl-dashboard-live"
n=0; M=collections.Counter(); N=set(); last=collections.Counter()
for i in range(64):
    d=json.loads(gzip.decompress(s3.get_object(Bucket=B,Key="data/signal-grades/t/%02d.json"%i)["Body"].read()))
    for t,rows in d["t"].items():
        N.add(t)
        for r in rows: n+=1; M[r[0][:7]]+=1
print("rows",n,"names",len(N)); print(sorted(M.items()))
