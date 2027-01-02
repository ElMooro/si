from common import *
import boto3,io,json,zipfile,urllib.request
fn=boto3.client("lambda",region_name="us-east-1"); s3=boto3.client("s3"); B="justhodl-dashboard-live"; N="justhodl-khalid"
c=fn.get_function(FunctionName=N); print(c["Configuration"]["LastModified"],c["Configuration"]["LastUpdateStatus"]); print("aliases",[(a["Name"],a["FunctionVersion"]) for a in fn.list_aliases(FunctionName=N)["Aliases"]])
sc=boto3.client("scheduler",region_name="us-east-1").get_schedule(Name="justhodl-khalid-hourly"); print(sc["State"],sc["ScheduleExpression"],sc["Target"]["Arn"].split("function:")[1])
z=zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(c["Code"]["Location"]).read())); print("door",z.read("lambda_function.py").decode().count("copp_gate_docs.install()"),"shared",[n for n in z.namelist() if "copp" in n])
def doc(): return json.loads(s3.get_object(Bucket=B,Key="data/khalid.json")["Body"].read())
def say(d):
    R=[r for k in ("selected","opportunity_radar","biggest_opportunities","building_bases") for r in d.get(k) or []]
    print(d.get("generated_at"),d.get("status"),d.get("stance"),"| selected",len(d.get("selected") or []),d["decision"].get("selected_count"),"| ready",[r.get("ticker") for r in R if r.get("action")=="READY_TO_SNIPE" ],"| held",sum((r.get("copp") or {}).get("open") is False for r in R)); print({k:v for k,v in (d.get("copp") or {}).items() if k!="was"}); print("was",sorted(((d.get("copp") or {}).get("was") or {}).keys()),"| headline",d.get("headline") or d["decision"].get("headline"))
say(doc()); t=s3.head_object(Bucket=B,Key="data/khalid.json")["LastModified"]
r=fn.invoke(FunctionName=sc["Target"]["Arn"],Payload=b"{}"); print("run",r["StatusCode"],r.get("FunctionError"),r["Payload"].read()[:300])
h=s3.head_object(Bucket=B,Key="data/khalid.json"); print("written",t,"->",h["LastModified"]); say(doc())
