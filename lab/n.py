import boto3, json, gzip
s=boto3.client("s3","us-east-1"); o=s.get_object(Bucket="justhodl-dashboard-live",Key="data/ways-in.json"); b=o["Body"].read()
d=json.loads(gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b)
print(o["LastModified"], d.get("version"), d.get("generated_at"), d.get("counts")); print([(l["id"],l["ids"]) for l in d["scan"]["lists"]])
