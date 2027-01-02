"""every day's shares outstanding of the industry, sector and size funds since each fund's first day, from the issuers' own files"""
import sys,os,time,json,gzip,urllib.request
sys.path[:0]=["lab","main/aws/shared"]
import common, eb_parse as E, industry_etf_catalog as C
from common import *
UA="Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
SC="https://www.ishares.com/us/product-screener/product-screener-v3.1.jsn?dcrPath=/templatedata/config/product-screener-v3/data/en/us-ishares/ishares-product-screener-backend-config&siteEntryPassthrough=true"
WB="https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v1/get-fund-document?appSubType=ISHARES&appType=PRODUCT_PAGE&component=fundDownload&locale=en_US&portfolioId=%s&targetSite=us-ishares&userType=individual"
SS="https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/navhist-us-en-%s.xlsx"
def http(u):
    for a in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":UA,"Accept":"*/*","Accept-Encoding":"gzip"}),timeout=90) as r:
                b=r.read(); return r.status,gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b
        except Exception as e: err=repr(e)[:120]; time.sleep(2)
    return err,b""
want=set(C.all_etfs())|{"IWM","IJR","IJH","IWC","IWB","IWF","IWD","IWN","IWO","MDY","SPY","EEM","EFA","EWZ","EWJ","EWY","EWT","EWW","EWG","EWU","EWC","EWA","EWH","EWS","FXI","MCHI","INDA","TUR","EZA","EIDO","THD","EPOL","ECH","EPU","GLD","SLV","IAU","TLT","IEF","SHY","LQD","HYG","JNK","EMB","IBIT","ETHA","SPSM","MDYV","SPMD"}
st,b=http(SC); cat=E.ishares_screener(b.decode("utf-8","replace")); print("ishares",st,len(cat),list(cat.items())[:1])
H={}; from concurrent.futures import ThreadPoolExecutor
def ish(t):
    st,b=http(WB%cat[t]["pid"])
    try: return t,"ishares",sorted([r[0],r[1],r[2]] for r in E.ishares_workbook(b)["history"]),st
    except Exception as e: return t,"ishares",[],"%s %r"%(st,e)
def ssg(t):
    st,b=http(SS%t.lower())
    try: return t,"ssga",sorted([r[0],r[1],r[2]] for r in E.ssga_history(b,t)[1]),st
    except Exception as e: return t,"ssga",[],"%s %r"%(st,repr(e)[:80])
with ThreadPoolExecutor(4) as ex:
    for t,src,h,why in list(ex.map(ish,sorted(want&set(cat))))+list(ex.map(ssg,sorted(want-set(cat)))):
        print(t,src,len(h),h[0] if h else why,h[-1] if h else "")
        if h: H[t]={"src":src,"h":h}
b=gzip.compress(json.dumps(H,separators=(",",":")).encode()); open(OUT+"/funds.json.gz","wb").write(b); s3.put_object(Bucket=B,Key="khalid-base-bank/v1/funds.json.gz",Body=b,CacheControl="no-store"); print(len(H),len(b))
