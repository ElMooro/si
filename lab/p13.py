import sys,os,subprocess,json,time
sys.path[:0]=[os.getcwd()+"/scripts/new_orders",os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/aws/shared"]
O=sys.argv[1]; os.makedirs(O,exist_ok=True)
p=subprocess.Popen("pip install -q playwright && python3 -m playwright install --with-deps chromium >/dev/null 2>&1",shell=True)
import store as S, sources as X, run as R
from concurrent.futures import ThreadPoolExecutor
D,state,freq={}, {}, {}
with ThreadPoolExecutor(8) as q: got=dict(zip(X.FEEDS,q.map(X.load,X.FEEDS)))          # yesterday's kept answers: nothing is asked again
def fake(n): return lambda old: got[n]
F={n:(fake(n),)+X.FEEDS[n][1:] for n in X.FEEDS}; X.FEEDS.update(F)
D,state,freq=X.everything(lambda *a:None,write=False)
doc,h,i=R.build(D,state,freq,S.doc("data/tv-watchlists.json"),X.barometer,S.doc("data/forward-orders.json"),R.stocks)
d="/tmp/d/data/new-orders"; os.makedirs(d,exist_ok=True)
for k,v in ((".json",doc),("/history.json",h),("/industries.json",i)): json.dump(v,open(d+k,"w"),allow_nan=False)
json.dump(doc,open(O+"/doc.json","w"))
b=S.doc("data/boom-signs.json"); print({x["n"]:x["r"]["m6"] for x in b["industries"] if x["n"] in("Semiconductor Equipment & Materials","Steel","Aluminum","Semiconductors")})
p.wait(); import look; print("bad",look.main("/tmp/d",O))
