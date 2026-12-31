import json,gzip,os,sys
exec(open("base.py").read())
S={}
for i in "RIFSPPNA2P2D90NB RIFSPPNAAD90NB RIFSPPFAAD90NB RIFSPPNA2P2D30NB RIFSPPNAAD30NB DPRIME DGS1MO BOGZ1FL073164003Q AMERIBOR OBFR EFFR TGCRRATE BGCRRATE TEDRATE".split():
    try: S["fred:"+i]=fred(i); print(i,len(S["fred:"+i]),S["fred:"+i][0],S["fred:"+i][-1])
    except Exception as e: print(i,e)
for k in ["data/beta-leaders/g/us.json","data/beta-leaders/groups.json","data/aaii-sentiment.json","data/repo-lab.json","data/plumbing-gauges/history.json","data/best-trades/history.json","data/watch-barometers/plug-record.json","data/season.json","data/regime-board/history.json","data/live-scorecard.json"]: print(*doc(k))
os.makedirs("out",exist_ok=True); json.dump(S,gzip.open("out/series2.json.gz","wt"))
