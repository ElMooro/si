import boto3,gzip,json,collections
s3=boto3.client("s3",region_name="us-east-1"); B="justhodl-dashboard-live"; M=collections.Counter()
for i in range(64):
    d=json.loads(gzip.decompress(s3.get_object(Bucket=B,Key="data/signal-grades/t/%02d.json"%i)["Body"].read()))
    for t,rows in d["t"].items():
        for r in rows: M[d["types"][r[1]]]+=1
print("TYPES "+" ".join("%s=%d"%x for x in M.most_common()))
