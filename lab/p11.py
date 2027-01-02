import time,json,urllib.request,urllib.error
UA={"User-Agent":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36"}
t0=time.time()
for iv in("1mo","1d"):
  for h in("query1","query2"):
    for t in("KO","GE","IBM","PG","XOM","MMM"):
        u="https://%s.finance.yahoo.com/v8/finance/chart/%s?period1=0&period2=1104537600&interval=%s&events=split"%(h,t,iv)
        try:
            b=urllib.request.urlopen(urllib.request.Request(u,headers=UA),timeout=20).read(); r=json.loads(b)["chart"]["result"][0]; print(iv,h,t,200,len(b),time.strftime("%Y-%m",time.gmtime(r["timestamp"][0])),len(r["timestamp"]),"%.1f"%(time.time()-t0))
        except urllib.error.HTTPError as e: print(iv,h,t,e.code,e.headers.get("Retry-After"),"%.1f"%(time.time()-t0))
        except Exception as e: print(iv,h,t,repr(e)[:120],"%.1f"%(time.time()-t0))
        time.sleep(.5)
