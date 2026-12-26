import boto3,sys,json,gzip,os,time,urllib.request,urllib.parse,csv,io,collections
from botocore.config import Config
O=sys.argv[1]; J=json.load(open('lab/in3.json'))
UA={'User-Agent':'JustHodl-WatchBarometers/1.0','Accept-Encoding':'identity'}
def get(u,t=90): return urllib.request.urlopen(urllib.request.Request(u,headers=UA),timeout=t).read()
def show(name,u,cols=None,t=90,keep=None):
    try:
        b=get(u,t); s=b.decode('utf-8-sig','replace'); L=s.split('\n'); print('==',name,len(b),len(L)); print(L[0][:300]); print(L[1][:300] if len(L)>1 else '')
        if keep: open(O+'/'+keep,'wb').write(gzip.compress(b))
        return s
    except Exception as e: print('==',name,'ERR',e,getattr(e,'read',lambda:b'')()[:200]); return None
ES='https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/%s?format=SDMX-CSV'
for k in ('sts_inpi_m','ei_bsin_q_r2','ei_bsin_m_r2/M.BS-IOB.SA.BAL.?','une_rt_m/M.SA.TOTAL.THS_PER.T.','ei_bsco_m','namq_10_gdp/Q.CP_MEUR+CLV_PCH_PRE+CLV20_MEUR.SCA.B1GQ+P3_S13+P52.','ext_st_ea/','lc_lci_r2_q'):
    k=k.replace('?',''); s=show(k,ES%k)
    if s:
        R=list(csv.DictReader(io.StringIO(s))); print({c:collections.Counter(r[c] for r in R).most_common(12) for c in R[0] if c not in('OBS_VALUE','TIME_PERIOD','LAST UPDATE','DATAFLOW','OBS_FLAG','CONF_STATUS')} if R else None)
OE='https://sdmx.oecd.org/public/rest/data/%s?startPeriod=%s&dimensionAtObservation=AllDimensions&format=csvfile'
for n,k in (('bds','OECD.SDD.TPS,DSD_TIMELY_BDS@DF_TIMELY_BDS,/all'),('bds2','OECD.SDD.TPS,DSD_BDS_TIMELY@DF_BDS_TIMELY,/all'),('qna','OECD.SDD.NAD,DSD_NAMAIN1@DF_QNA_EXPENDITURE_GROWTH_OECD,/all'),('qna2','OECD.SDD.NAD,DSD_NAMAIN1@DF_QNA_EXPENDITURE_GROWTH_G20,/all'),('bts','OECD.SDD.STES,DSD_STES@DF_BTS,/.M..OB...')):
    s=show(n,OE%(k,'2024-Q1' if n!='bts' else '2025-01'))
    if s:
        R=list(csv.DictReader(io.StringIO(s))); print({c:collections.Counter(r[c] for r in R).most_common(10) for c in R[0] if c not in('OBS_VALUE','TIME_PERIOD')} if R else None)
s=show('flows','https://sdmx.oecd.org/public/rest/dataflow/all/all/latest?detail=allstubs')
if s:
    import re
    print([m for m in re.findall(r'id="(DS[^"]*)"[^>]*agencyID="([^"]*)"',s) if re.search('BDS|BANK|BTS|TIMELY|QNA',m[0],re.I)][:80])
E='https://data-api.ecb.europa.eu/service/data/%s?format=csvdata&detail=dataonly'
for k in ('BSI/M.U2.Y.V.M10.X.1.U2.2300.Z01.E','BSI/M.U2.Y.V.M20.X.1.U2.2300.Z01.E','BSI/M.U2.Y.V.M30.X.1.U2.2300.Z01.E','BSI/M.U2.Y.U.A20T.A.I.U2.2240.Z01.A','BSI/M.U2.Y.U.A20T.A.I.U2.2250.Z01.A','BSI/M.U2.Y.U.A20.A.1.U2.2240.Z01.E','FM/M.U2.EUR.RT.MM.EURIBOR3MD_.HSTA','FM/D.U2.EUR.4F.KR.MLFR.LEV','FM/B.U2.EUR.4F.KR.MLFR.LEV','MIR/M.U2.B.A2A.A.R.A.2240.EUR.N','ILM/W.U2.C.A010.Z5.EUR','BSI/M.U2.N.V.L10.X.1.U2.2300.Z01.E','RESH/Q.I9._T.N._TR.TVAL.4D0.TB.N.IX','RPP/Q.I8.N.TD.00.3.00'):
    show(k,E%k,t=40)
show('boe','https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/1997&Dateto=now&SeriesCodes=IUDSOIA&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N',t=40)
show('fao','https://www.fao.org/media/docs/worldfoodsituationlibraries/default-document-library/food_price_indices_data_csv.csv',t=40)
show('shiller','https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv',keep='shiller.csv.gz')
show('dvol','https://www.deribit.com/api/v2/public/get_volatility_index_data?currency=BTC&start_timestamp=1616544000000&end_timestamp=1798243200000&resolution=43200')
sys.stdout.flush()
lam=boto3.client('lambda',region_name='us-east-1',config=Config(read_timeout=400,retries={'max_attempts':0})); W=J['warm']; res={}
for i in range(0,len(W),130):
    t=time.time()
    try: r=json.loads(lam.invoke(FunctionName='justhodl-symdir',Payload=json.dumps({'mode':'fmp-warm','ids':W[i:i+130],'budget_s':330}).encode())['Payload'].read()); res.update(r.get('results') or {}); print('warm',i,r.get('filled'),r.get('n'),round(time.time()-t),str(r)[:200] if 'results' not in r else '')
    except Exception as e: print('warm',i,'ERR',e)
json.dump(res,open(O+'/warm.json','w'))
