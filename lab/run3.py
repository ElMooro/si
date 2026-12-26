import sys,json,gzip,time,urllib.request,io,csv,re,urllib.parse
from concurrent.futures import ThreadPoolExecutor as T
O=sys.argv[1]; R={}
def get(u,t=75):
    q=urllib.request.Request(u,headers={"User-Agent":"JustHodl-WatchBarometers/1.0","Accept-Encoding":"identity"}); return urllib.request.urlopen(q,timeout=t).read()
E='https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/%s?format=SDMX-CSV&startPeriod=2025-06'
B='https://data-api.ecb.europa.eu/service/data/%s?format=csvdata&detail=dataonly&startPeriod=2025-06'
S='https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/%s'
def table(name,u):
    try:
        d={}
        for r in csv.DictReader(io.StringIO(get(u).decode('utf-8-sig'))):
            v=r.get('OBS_VALUE')
            if v in (None,'',':'): continue
            k='|'.join(str(r[x]) for x in r if x not in('OBS_VALUE','TIME_PERIOD','DATAFLOW','LAST UPDATE','OBS_FLAG','CONF_STATUS'))
            d.setdefault(k,[]).append((r['TIME_PERIOD'],v))
        R[name]={k:sorted(v)[-12:] for k,v in list(d.items())[:6000]}; print(name,len(d))
    except Exception as e:
        R[name]=repr(e)[:120]; print(name,repr(e)[:120])
def js(name,u):
    try:
        j=json.loads(get(u)); ids,size=j['id'],j['size']; lab=[list(sorted(j['dimension'][d]['category']['index'],key=j['dimension'][d]['category']['index'].get)) for d in ids]
        out={}
        for k,v in list(j['value'].items())[:60000]:
            n=int(k); c=[]
            for s,l in zip(size[::-1],lab[::-1]): c.append(l[n%s]); n//=s
            c=c[::-1]; out.setdefault('|'.join(c[:-1]),[]).append((c[-1],v))
        R[name]={'dims':ids,'label':j.get('label'),**out}; print(name,ids,len(out))
    except Exception as e:
        try: b=e.read().decode()[:300]
        except Exception: b=''
        R[name]=repr(e)[:120]+b; print(name,R[name][:300])
J=[]
g=lambda *a:''.join('&geo='+x for x in a)
for a,k in {'ipri':'sts_inpi_m?freq=M&cpa2_1=CPA_B-D&s_adj=NSA&lastTimePeriod=8'+g('BE','BG','CZ','HU','IE','PL','NO','IS'),'ipri2':'sts_inpi_m?freq=M&s_adj=NSA&unit=I21&lastTimePeriod=3'+g('BE','BG','CZ','HU','IE','PL'),
 'cobp':'sts_cobp_m?freq=M&lastTimePeriod=12'+g('FI','ES'),'gasr':'nrg_ti_gasm?freq=M&partner=RU&lastTimePeriod=12'+g('EA21','EA20','EU27_2020'),'gast':'nrg_ti_gasm?freq=M&partner=TOTAL&lastTimePeriod=12'+g('EA21','EA20'),
 'trade':'ext_st_easitc?freq=M&sitc06=TOTAL&lastTimePeriod=8'+g('EA21'),'trade2':'ext_st_easitc?freq=M&lastTimePeriod=1'+g('EA21'),'cag':'ei_bpm6ca_q?bop_item=CA&lastTimePeriod=6'+g('EA21','EA20'),'cag2':'tipsbp20?lastTimePeriod=6','cagm':'ei_bpm6ca_m?lastTimePeriod=6'+g('EA21','EA20'),
 'dti':'nasq_10_ki?lastTimePeriod=4'+g('EA21','EA20'),'dti2':'tec00104?lastTimePeriod=3','dti3':'nasa_10_ki?lastTimePeriod=3'+g('EA21','EA20'),'dpi':'nasq_10_nf_tr?na_item=B6G&sector=S14_S15&lastTimePeriod=4'+g('EA21','EA20'),'expr':'ei_isppe_m?lastTimePeriod=4'+g('FI'),
 'aggi':'sts_inpi_m?freq=M&cpa2_1=CPA_B-D&s_adj=NSA&unit=I21&lastTimePeriod=2'}.items(): J.append((js,a,S%k))
for a,k in {'fim':'BSI/M.FI+IT..V......Z01.E','fim2':'BSI/M.FI...M10+M20+M30+L10+L21+L22+L23.....','itm':'BSI/M.IT...M10+M20+M30+L10+L21+L22+L23.....','cur':'BSI/M.LV+LT+SI+SK+GR+LU+MT+HR+FI+IT...L10.....','ccy':'BSI/M...B00+LT00+L10.....','mirfi':'MIR/M.FI...........','cons':'BSI/M.U2...A21.....','trdx':'BP6/M.N.I9.W1.S1.S1.T..G._Z._Z._Z.EUR._T._X.N','fax':'BP6/M.N.I9.W1.S1.S1.T.N.FA._T.F._Z.EUR._T._X.N','fay':'BPS/M.N.I9.W1.S1.S1.T.N.FA..............','ga':'BPS/M..I9.W1.S1.S1.T...............','ress':'RAS/M.N.U2...............','lps':'BSI/M.IT+DE.N.A.A20.A.1.U2+U5+U6.....E'}.items(): J.append((table,'ecb_'+a,B%k))
with T(8) as p: list(p.map(lambda x:x[0](*x[1:]),J))
b=get('https://www.mof.go.jp/policy/international_policy/reference/itn_transactions_in_securities/week.csv').decode('cp932','replace').splitlines(); R['mof']=b[:22]+b[-24:]
with gzip.open(O+'/outside.json.gz','wt') as g: json.dump(R,g)
