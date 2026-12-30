import sys,json,gzip,urllib.request,urllib.parse,time
from pathlib import Path
R=Path(__file__).resolve().parent/"si"
sys.path[:0]=[str(R/"aws/shared"),str(R/"aws/ops")]
from managed_secret import managed_secret
key=managed_secret(("FMP_KEY","FMP_API_KEY"),("/justhodl/fmp/api-key",))
out={}
for s in ("VEIEX","FNMIX","VWLTX","FRESX","VUSTX"):
    rows={}
    for a,b in (("1980-01-01","1989-12-31"),("1990-01-01","2001-12-31"),("2002-01-01","2013-12-31"),("2014-01-01","")):
        u="https://financialmodelingprep.com/stable/historical-price-eod/dividend-adjusted?symbol=%s&from=%s%s&apikey=%s"%(s,a,"&to="+b if b else "",key)
        try:
            for x in json.loads(urllib.request.urlopen(u,timeout=60).read()):
                if x.get("adjClose"): rows[x["date"]]=x["adjClose"]
        except Exception as e: print(s,a,type(e).__name__,getattr(e,"code",""))
    out[s]=sorted(rows.items()); print(s,len(rows),out[s][:1],out[s][-1:],flush=True)
Path("out/adj.json.gz").write_bytes(gzip.compress(json.dumps(out).encode()))
