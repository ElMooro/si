import json, collections
from pack import raw
ti = json.loads(raw("sharadar-bank/tickers.json.gz")); c = {n: i for i, n in enumerate(ti["columns"])}
print(ti["columns"], len(ti["rows"]))
cnt = collections.Counter((r[c["table"]], r[c["category"]], r[c["isdelisted"]]) for r in ti["rows"])
for k, v in sorted(cnt.items(), key=str): print(k, v)
for t in ("SPY", "GME", "TQQQ", "MSTR", "SOXL", "ARKK", "GLD", "NVDA"): print([r for r in ti["rows"] if r[c["ticker"]] == t])
ac = json.loads(raw("sharadar-bank/actions.json.gz")); print(ac["columns"], len(ac["rows"]))
print(collections.Counter(r[1] for r in ac["rows"]).most_common(30))
for a in ("split", "tickerchangefrom", "tickerchangeto", "delisted"): print(a, [r for r in ac["rows"] if r[1] == a][-4:])
st = json.loads(raw("sharadar-bank/_state.json")); print(json.dumps(st)[:3000])
import time
for k in ("data/stock-order.json", "data/momentum-map.json", "data/smart-money-footprints/etfs.json", "data/strength-wide.json"):
    try:
        d = json.loads(raw(k)); print(k, list(d)[:40], json.dumps(d)[:900])
    except Exception as e: print(k, repr(e))
