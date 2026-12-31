import sys,os,json
sys.path[:0]=[os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/aws/shared"]
import store as S
O=sys.argv[1]; os.makedirs(O,exist_ok=True); out={}
for i in "PCU331331 PCU332332 PCU333333 PCU334334 PCU335335 PCU336336 PCU337337 PCU339339 PCU327327 PCU324324 WPSFD41312 PCUOMFGOMFG PCU311311 PCU325325".split():
    try:
        o=S.fred("series/observations",series_id=i,observation_start="1980-01-01")["observations"]; out[i]={x["date"][:7]:float(x["value"]) for x in o if x["value"] not in(".","")}
    except Exception as e: print(i,str(e)[:60])
json.dump(out,open(O+"/ppi.json","w"))
for k,v in out.items(): m=max(v); a="%d%s"%(int(m[:4])-1,m[4:]); print(k,min(v),m,v[m],round(100*(v[m]/v[a]-1),1))
