import sys,json,time
sys.path.insert(0,"aws/lambdas/justhodl-explosive/source")
import boto3, lambda_function as L
d=L.run(boto3.client("s3",region_name="us-east-1")); print(d["as_of"],d["counts"],d["seconds"],len(json.dumps(d))); F=d["fields"]
R=[dict(zip(F,r)) for r in d["rows"]]; q=lambda x:"%5.1f %-6s %-26s cap %s $%.0fM pump %s dump %s n %s/%s top %s %s | %s %s yr %s ago %s now %s %s %s last %s %s"%(x["score"] or -1,x["t"],(x["name"] or "")[:26],x["cap"],x["dollars"],x["pump"],x["dump"],x["pumps"],x["dumps"],x["top_pump"],x["top_pump_day"],x["top_dump"],x["top_dump_day"],x["year"],x["year_ago"],x["now"],x["now_size"],x["now_start"],x["last_size"],x["last_day"])
S=[x for x in R if x["kind"]=="stock" and x["dollars"]>=10 and (x["cap"] or 0)>=300 and x["score"]]; print("tradable",len(S)); [print(q(x)) for x in S[:30]]
print("big"); [print(q(x)) for x in [x for x in S if x["cap"]>=10000][:25]]
for k in ("etf","geared"):
    S=[x for x in R if x["kind"]==k and x["dollars"]>=10 and x["score"]]; print(k,len(S)); [print(q(x)) for x in S[:30]]
print([q(x) for x in R if x["t"] in ("SPY","LALT","NVDA","MSTR","CVNA","GME")]); print(d["months"][-4:],d["months"][:2]); print("new",[(x["t"],x["pump"],x["dump"],x["sessions"]) for x in R if x["score"] is None and x["dollars"]>=50][:20])
