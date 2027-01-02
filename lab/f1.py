import sys,time,json
from common import *
fn=boto3.client("lambda",region_name="us-east-1",config=Config(read_timeout=600,retries={"max_attempts":0}))
def go(n):
    for _ in range(30):
        c=fn.get_function_configuration(FunctionName=n)
        if c["State"]=="Active" and c.get("LastUpdateStatus")=="Successful": break
        time.sleep(5)
    t=time.time(); x=fn.invoke(FunctionName=n,Payload=b"{}"); print(n,c["LastModified"],round(time.time()-t,1),x.get("FunctionError"),x["Payload"].read().decode()[:700],flush=True)
for n in sys.argv[1:]: go(n)
d=js("data/liquidity-turn.json"); print({k:d.get(k) for k in ("state","since","copp","yield","generated_at","weight","use")}, d["line"])
v=js("data/regime-verdict.json"); s=json.dumps(v)
print("verdict",v.get("version"),v.get("generated_at"))
def find(x,p=""):
    if isinstance(x,dict):
        if "hqm_turn" in str(x.get("id",""))+str(x.get("key","")) or "Liquidity turn line" in str(x.get("engine","")): print(p,json.dumps(x)[:600])
        for k,y in x.items():
            if k=="hqm_turn": print(p+"/"+k,json.dumps(y)[:600])
            else: find(y,p+"/"+k)
    elif isinstance(x,list):
        for i,y in enumerate(x): find(y,p+"/%d"%i)
find(v)
k=js("data/decision-desk.json") if ls("data/decision-desk.json",1) else {}
print("desk",k.get("generated_at"),"Liquidity turn line" in json.dumps(k)); find(k)
