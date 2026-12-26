import sys,os,json,requests,concurrent.futures as F
O=sys.argv[1]; H={'User-Agent':'Mozilla/5.0 (X11; Linux x86_64) research'}
c={**H,'Accept':'application/vnd.sdmx.data+csv;version=1.0.0','Accept-Encoding':'gzip'}
I='https://api.imf.org/external/sdmx/2.1/data/'
J={('imf_'+f):(I+f+'/all?startPeriod=2024-10&detail=dataonly',c) for f in ('MFS_IR','MFS_MA','MFS_CBS','PI','LS','PPI','ITG','CPI','QNEA','IL','MFS_DC','MFS_FMP','NSDP')}
J.update({
 'bcrpj':('https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PD31893DD/json/2026-10-1/2026-12-20',{'User-Agent':'python-requests/2.32'}),
 'bcrpj2':('https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PD31893DD/csv',H),
 'ecb_ras':('https://data-api.ecb.europa.eu/service/data/RAS?lastNObservations=1&format=csvdata&detail=dataonly',H),
 'ecb_m2':('https://data-api.ecb.europa.eu/service/data/BSI/M..N.V.M20.X.1.U2.2300.Z01.E?startPeriod=2026-06&format=csvdata',H),
 'ecb_ratings':('https://data-api.ecb.europa.eu/service/data/BSI/M.AT+DE+ES+FR+GR+IT.N.A.L22+L23+M20+M30.X.1.U2.2300.Z01.E?startPeriod=2026-06&format=csvdata',H),
 'abo_data':('https://asianbondsonline.adb.org/data-portal/',H),
 'tw10':('https://cpx.cbc.gov.tw/API/DataAPI/Get?FileName=EG2AM01',H),'twlist':('https://data.gov.tw/api/v2/rest/dataset/6028',H),
 'usdc':('https://stablecoins.llama.fi/stablecoins?includePrices=false',H),
 'defi':('https://api.llama.fi/protocols',H),
 'dbn_tw':('https://api.db.nomics.world/v22/search?q=taiwan%20interbank%20rate&limit=20',H),
 'casa':('https://www.casablanca-bourse.com/robots.txt',H)})
def go(k):
    u,h=J[k]
    try:
        r=requests.get(u,headers=h,timeout=240); open(O+'/%s.txt'%k,'wb').write(r.content[:60_000_000]); return k,r.status_code,len(r.content),r.content[:110]
    except Exception as e: return k,'ERR',str(e)[:160]
with F.ThreadPoolExecutor(8) as ex:
    for x in ex.map(go,J): print(*x,flush=True)
