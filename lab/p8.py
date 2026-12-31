import sys,os,json,time
sys.path[:0]=[os.getcwd()+"/scripts/new_orders",os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/aws/shared"]
import sources as X
O=sys.argv[1]; os.makedirs(O,exist_ok=True)
t=time.time(); D,st,f=X.everything(write=False)
json.dump({"D":D,"state":st,"freq":f},open(O+"/all.json","w")); print(len(D),"series %.0f s"%(time.time()-t)); print(json.dumps(st)[:1500])
import store as S,io,zipfile
import numpy as np
try:
    z=np.load(io.BytesIO(S.s3().get_object(Bucket=X.PRIVATE,Key="watch-barometers/v1/bank.npz")["Body"].read()),allow_pickle=False)
    d=json.loads(bytes(z["meta"]).decode()); ids=d["ids"]; tv=S.doc("data/tv-watchlists.json"); print(type(tv),list(tv)[:8] if isinstance(tv,dict) else len(tv))
    keep={}
    for i,s in enumerate(ids):
        if s.split(":")[0] in("ECONOMICS","FRED") and (s.endswith(("NO","FO","NORDI","NORD","MTO","MO","CORD")) or "ORDER" in s): keep[s]={"d":[int(x) for x in z["day"][z["off"][i]:z["off"][i+1]]],"v":[float(x) for x in z["val"][z["off"][i]:z["off"][i+1]]],"m":d["m"].get(s)}
    json.dump(keep,open(O+"/bank.json","w")); json.dump(tv,open(O+"/tv.json","w")); print(len(keep))
except Exception as e: print("bank",str(e)[:200])
