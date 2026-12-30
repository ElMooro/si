pip install -q numpy boto3 2>&1 | tail -1
python3 - <<'P'
import json,urllib.request,datetime,sys,time
sys.path.insert(0,'.')
import numpy as np, io
from pack import raw,ROOT
M=json.loads(raw(ROOT+'meta.json'));D=M['days'];ND=len(D);y0=max(i for i,d in enumerate(D) if d<'2026');print(D[y0],D[-1])
ti=json.loads(raw('sharadar-bank/tickers.json.gz'));C={n:i for i,n in enumerate(ti['columns'])}
ok={r[C['ticker']] for r in ti['rows'] if r[C['table']]=='SEP' and 'Common Stock' in (r[C['category']] or '') and 'Warrant' not in r[C['category']]}
out=[]
for k in range(16):
    z=np.load(io.BytesIO(raw(ROOT+'px-sep-%02d.npz'%k)));at=np.concatenate([[0],np.cumsum(z['n'])]);A=z['a'];V=z['d']
    for j,t in enumerate(z['names']):
        g=int(z['i0'][j]);n=int(z['n'][j]);p=y0-g
        if str(t) not in ok or p<252 or p>=n: continue
        a=A[at[j]:at[j+1]].astype(float)
        if np.median(V[at[j]:at[j+1]][p-62:p+1])<1e7: continue
        out.append((float(np.std(np.diff(np.log(a[p-251:p+1])))),str(t),a[-1]/a[p]-1,g+n>=ND-3))
out.sort(reverse=True);top=out[:len(out)//10]
r=np.array([x[2] for x in top]);print(len(out),len(top),'mean',r.mean(),'median',np.median(r),'alive',sum(x[3] for x in top)); r2=np.array([x[2] for x in out]);print('all',r2.mean(),np.median(r2))
a=[x for x in top if x[3]][::12][:18]
for s,t,x,_ in a:
    try:
        q=json.load(urllib.request.urlopen(urllib.request.Request('https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=1767052800&period2=1798700000&interval=1d'%t,headers={'User-Agent':'Mozilla/5.0'}),timeout=15))['chart']['result'][0]
        d=[datetime.datetime.utcfromtimestamp(v).strftime('%Y-%m-%d') for v in q['timestamp']];c=q['indicators']['adjclose'][0]['adjclose']
        z={u:v for u,v in zip(d,c) if v};b=z[max(u for u in z if u<='2025-12-31')];e=z[max(u for u in z if u<=D[-1])];print(t,round(x,3),'yahoo',round(e/b-1,3))
    except Exception as e: print(t,round(x,3),type(e).__name__)
P
