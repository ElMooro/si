import sys,json,os; sys.path[:0]=["main/aws/shared","main/aws/lambdas/justhodl-copp-gate/source"]
import boto3, lambda_function as L
s3=boto3.client("s3",region_name="us-east-1")
doc,names=L.run(s3,write=sys.argv[1:]==["write"])
json.dump(doc,open(os.environ["OUT"]+"/doc.json","w")); json.dump(names,open(os.environ["OUT"]+"/names.json","w"))
print(doc["week"],doc["good_until"],doc["now"],doc["counts"],doc["seconds"],"names bytes",len(json.dumps(names,separators=(",",":"))))
for x in [doc["market"]["spx"],doc["market"]["dxy"]]+doc["sectors"]: print({k:v for k,v in x.items() if k not in("hist","turns")})
