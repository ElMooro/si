import boto3,json,time
from botocore.config import Config
l=boto3.client("lambda",region_name="us-east-1",config=Config(read_timeout=300,retries={"max_attempts":0}))
try: c=l.get_function_configuration(FunctionName="justhodl-explosive"); print(c["LastModified"],c["Architectures"],c["MemorySize"],c["State"])
except Exception as e: print("not there yet",type(e).__name__); raise SystemExit
r=l.invoke(FunctionName="justhodl-explosive",Payload=b"{}",LogType="Tail"); import base64
print(r["StatusCode"],r.get("FunctionError"),r["Payload"].read().decode()[:600]); print(base64.b64decode(r["LogResult"]).decode()[-400:])
s=boto3.client("scheduler",region_name="us-east-1").get_schedule(Name="justhodl-explosive-daily"); print(s["ScheduleExpression"],s["State"],s["Target"]["Arn"][-30:])
