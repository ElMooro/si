from common import *
import urllib.request, csv, io, zipfile, time
def get(u,h={},t=60):
    for k in range(2):
        try:
            r=urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"Mozilla/5.0 (Windows NT 10.0) Chrome/131.0","Accept-Encoding":"gzip",**h}),timeout=t); b=r.read(); return gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b
        except Exception as e: er=("ERR "+repr(e)[:140]).encode(); time.sleep(2)
    return er
U={"bulk":"https://data.bis.org/static/bulk/WS_CBTA_csv_flat.zip","bulkc":"https://data.bis.org/static/bulk/WS_CBTA_csv_col.zip","v2":"https://stats.bis.org/api/v2/data/dataflow/BIS/WS_CBTA/1.0/*?format=csv","v1":"https://stats.bis.org/api/v1/data/WS_CBTA/M.JP....?format=csv&detail=dataonly","struct":"https://stats.bis.org/api/v2/structure/dataflow/BIS/WS_CBTA/1.0?references=none",
"boj":"https://www.stat-search.boj.or.jp/api/v1/getMetadata?format=csv&lang=en&db=BS01",
"boe":"https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/2006&Dateto=now&SeriesCodes=YWWB9T9,RPWB55A,RPWZ4TJ,RPWZOQ4,YWWB8R6&CSVF=TT&UsingCodes=Y&VPD=Y&VFD=N",
"boeap":"https://www.bankofengland.co.uk/-/media/boe/files/markets/asset-purchase-facility/gilt-purchase-operational-results.xlsx",
"snb":"https://data.snb.ch/api/cube/snbbipo/data/csv/en","boc":"https://www.bankofcanada.ca/valet/observations/V36610,V36613/json?start_date=2007-01-01"}
for k,u in U.items():
    b=get(u); open(OUT+"/w_"+k,"wb").write(b); print("##",k,len(b),b[:260] if b[:2]!=b"PK" else "zip")
    if b[:2]==b"PK" and "bulk" in k:
        z=zipfile.ZipFile(io.BytesIO(b)); n=z.namelist()[0]; q=z.read(n); open(OUT+"/cbta_"+k+".csv","wb").write(q); print(n,len(q),q[:500])
    if k=="boj":
        for ln in b.decode("utf-8","replace").splitlines():
            if "overnment" in ln or "Total" in ln: print("   ",ln[:200])
