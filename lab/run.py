import sys,os,json,requests,concurrent.futures as F
O=sys.argv[1]; H={'User-Agent':'Mozilla/5.0 (X11; Linux x86_64) research'}
csvh={**H,'Accept':'application/vnd.sdmx.data+csv;version=1.0.0'}; xmlh={**H,'Accept':'application/vnd.sdmx.structure+json;version=1.0'}
I='https://api.imf.org/external/sdmx/2.1/'
J={
 'imf_flows':(I+'dataflow/all/all/latest?detail=allstubs',xmlh),
 'imf_flows2':(I+'dataflow',H),
 'imf_mfsir':(I+'data/MFS_IR/all?startPeriod=2026-01',csvh),'imf_mfsir2':(I+'data/IMF.STA,MFS_IR/.?startPeriod=2026-01',csvh),
 'imf3_ir':('https://api.imf.org/external/sdmx/3.0/data/dataflow/IMF.STA/MFS_IR/+/*?c[TIME_PERIOD]=ge:2026-01&attributes=none',{**H,'Accept':'application/vnd.sdmx.data+csv;version=2.0.0'}),
 'imf3_flows':('https://api.imf.org/external/sdmx/3.0/structure/dataflow/all/*/+?detail=allstubs',{**H,'Accept':'application/json'}),
 'abo':('https://asianbondsonline.adb.org/data-portal/',H),'abo2':('https://asianbondsonline.adb.org/economy/?economy=PH',H),
 'bcrp':('https://estadisticas.bcrp.gob.pe/estadisticas/series/metadata',H),
 'bcrp10':('https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PD31895DD/csv/2026-1-1/2026-12-20/ing',H),
 'cbc':('https://cpx.cbc.gov.tw/API/DataAPI/Get?FileName=EG28D01',H),
 'tpex':('https://www.tpex.org.tw/openapi/swagger.json',H),
 'moex':('https://iss.moex.com/iss/history/engines/stock/markets/index/securities/IMOEX.json?from=2026-12-01',H),
 'moexz':('https://iss.moex.com/iss/history/engines/stock/zcyc.json?iss.meta=off&date=2026-12-18',H),
 'casa':('https://www.casablanca-bourse.com/fr/live-market/indices/MASI',H),'casarob':('https://www.casablanca-bourse.com/robots.txt',H),
 'bitmex':('https://www.bitmex.com/api/v1/trade/bucketed?binSize=1d&symbol=.BVOL&count=500&reverse=true',H),
 'bfx':('https://api-pub.bitfinex.com/v2/stats1/pos.size:1m:tBTCUSD:long/hist?limit=5&end=1700000000000',H),
 'dvol':('https://www.deribit.com/api/v2/public/get_volatility_index_data?currency=BTC&start_timestamp=1600000000000&end_timestamp=1790000000000&resolution=86400',H),
 'llama':('https://stablecoins.llama.fi/stablecoincharts/all?stablecoin=2',H),
 'llamat':('https://api.llama.fi/v2/historicalChainTvl',H),
 'ecb_m3':('https://data-api.ecb.europa.eu/service/data/BSI/M..N.V.M30.X.1.U2.2300.Z01.E?startPeriod=2026-06&format=csvdata',H),
 'ecb_gold':('https://data-api.ecb.europa.eu/service/data/RAS/M.N.U2.W1.S121.S1.LE.A.FA.R.F11..?startPeriod=2026-06&format=csvdata',H),
 'ecb_gold2':('https://data-api.ecb.europa.eu/service/data/RA6/M.N.U2.W1.S121.S1.LE.A.FA.R.F11..?startPeriod=2026-06&format=csvdata',H),
 'finra':('https://cdn.finra.org/equity/regsho/daily/CNMSshvol20220805.txt',H),'finra19':('https://cdn.finra.org/equity/regsho/daily/CNMSshvol20190807.txt',H),
 'mas':('https://eservices.mas.gov.sg/apimg-gw/server/monthly_statistical_bulletin_non610mssql/domestic_interest_rates_daily/views/domestic_interest_rates_daily',H),
 'cbr':('https://www.cbr.ru/eng/hd_base/zcyc_params/?UniDbQuery.Posted=True&UniDbQuery.From=01.12.2026&UniDbQuery.To=20.12.2026',H),
 'unido':('https://stat.unido.org/portal/api/',H),
}
def go(k):
    u,h=J[k]
    try:
        r=requests.get(u,headers=h,timeout=70); open(O+'/%s.txt'%k,'wb').write(r.content[:30_000_000]); return k,r.status_code,len(r.content),r.headers.get('content-type','')[:50],r.content[:160]
    except Exception as e: return k,'ERR',str(e)[:160]
with F.ThreadPoolExecutor(12) as ex:
    for x in ex.map(go,J): print(*x,flush=True)
