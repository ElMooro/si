from common import *
def show(k,f=None):
    print("\n#####",k)
    try:
        d=js(k); d=f(d) if f else d
        print(shape(d)[:6000])
    except Exception as e: print("ERR",str(e)[:200])
show("data/sp500.json")
show("data/sp500.json",lambda d:{"AAPL":d["members"].get("AAPL") if isinstance(d["members"],dict) else d["members"][0]})
show("data/stock-order.json")
show("data/screen/bars/sp-w.json")
show("data/warm/sec-ratios/latest.json.gz",lambda d:{**{k:v for k,v in d.items() if k!="tickers"},"AAPL":d["tickers"]["AAPL"],"n":len(d["tickers"])})
show("data/warm/fundamentals-history/t/HON.json.gz")
show("data/warm/fundamentals-history/t/HON.json.gz",lambda d:d["items"])
show("data/fundamental-census-matrix.json")
show("data/backlog.json"); show("data/forward-orders.json"); show("data/backlog-mined.json")
show("data/sp500-watch.json"); show("data/ticker-views/A.json",lambda d:d)
show("data/stock-compare/t/NKE.json"); show("explosive-bank/v1/meta.json"); show("data/strength-wide.json")
for p in ("explosive-bank/v1/","data/xbrl-raw/","sharadar-bank/","data/warm/fmp-bank/","data/warm/fmp/","data/warm/history-book/","season-bank/v1/"):
    print("\n==",p); [print(x) for x in ls(p,40,"/")]
