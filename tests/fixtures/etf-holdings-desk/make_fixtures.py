"""Builds the ETF holdings desk page fixtures by running justhodl-etf-holdings itself, in memory, over a small set of
fund files (two dated files per fund, so the engine has something to compare). The documents are the engine's own output;
the holdings in them are a test set, not market data. Run: python tests/fixtures/etf-holdings-desk/make_fixtures.py"""
import gzip
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ENGINE = os.path.join(HERE, "..", "..", "..", "aws", "lambdas", "justhodl-etf-holdings", "source")
sys.path.insert(0, os.path.abspath(ENGINE))
import lambda_function as L  # noqa: E402

store = {}


def get_json(key, default=None):
    body = store.get(key)
    if body is None:
        return default
    return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)


def put(key, body, cache="max-age=300"):
    store[key] = body


L.get_json, L.put = get_json, put
STOCKS = [["AAPL", "Apple", "Technology", 4e12], ["NVDA", "NVIDIA", "Technology", 4.5e12], ["MSFT", "Microsoft", "Technology", 3.8e12],
          ["TSLA", "Tesla", "Consumer Cyclical", 1.2e12], ["XOM", "Exxon Mobil", "Energy", 5e11], ["JPM", "JPMorgan Chase", "Financial Services", 7e11],
          ["COIN", "Coinbase", "Financial Services", 8e10], ["ROKU", "Roku", "Communication Services", 1.4e10]]
FUNDS = [["SPY", "SPDR S&P 500 ETF Trust", "State Street", False, 7e11], ["QQQ", "Invesco QQQ Trust", "Invesco", False, 3.8e11],
         ["ARKK", "ARK Innovation ETF", "ARK", True, 7e9], ["FBCG", "Fidelity Blue Chip Growth ETF", "Fidelity", True, 5e9]]
PRICE = {"AAPL": 250.0, "NVDA": 180.0, "MSFT": 480.0, "TSLA": 400.0, "XOM": 115.0, "JPM": 300.0, "COIN": 300.0, "ROKU": 100.0}
HOLD = {"SPY": ({"AAPL": 7e8, "NVDA": 1.0e9, "MSFT": 3e8, "TSLA": 1e8, "XOM": 2.2e8, "JPM": 1.6e8}, {"AAPL": 7e8, "NVDA": 1.0e9, "MSFT": 3e8, "TSLA": 1e8, "XOM": 2.2e8, "JPM": 1.6e8}),
        "QQQ": ({"AAPL": 3e8, "NVDA": 4.5e8, "MSFT": 1.4e8, "TSLA": 6e7}, {"AAPL": 3e8, "NVDA": 4.5e8, "MSFT": 1.4e8, "TSLA": 6e7}),
        "ARKK": ({"TSLA": 3e6, "COIN": 3e6, "ROKU": 9e6}, {"TSLA": 2.6e6, "COIN": 3.6e6, "NVDA": 2e5}),
        "FBCG": ({"NVDA": 6e6, "AAPL": 5e6, "MSFT": 2e6, "TSLA": 1e6}, {"NVDA": 4.5e6, "AAPL": 5.2e6, "MSFT": 2e6, "JPM": 1e6})}


def lines(t, q, cash):
    rows = [[s, next(x[1] for x in STOCKS if x[0] == s), 0.0, n, n * PRICE[s], "US stocks", 1, s] for s, n in q.items()]
    rows.append([None, "US DOLLAR", 0.0, cash, cash, "Cash", 0, "US DOLLAR"])
    tot = sum(r[4] for r in rows)
    for r in rows:
        r[2] = round(100 * r[4] / tot, 4)
    return sorted(rows, key=lambda r: -r[2])


def universe(day):
    store[L.U_FUNDS] = json.dumps({"columns": ["t", "name", "issuer", "cls", "active", "lev", "aum", "as_of", "current", "n_hold"],
                                   "rows": [[t, n, i, "Equity", a, False, aum, day, True, 5] for t, n, i, a, aum in FUNDS]}).encode()
    store[L.U_STOCKS] = json.dumps({"columns": ["t", "n", "sec", "etf", "out", "cap"], "rows": [[t, n, s, False, c / PRICE[t], c] for t, n, s, c in STOCKS]}).encode()


for k, day in enumerate(["2026-12-14", "2026-12-15"]):
    universe(day)
    for t, *_ in FUNDS:
        q = HOLD[t][1 - k]
        store[L.LINES % t] = gzip.compress(json.dumps({"schema": "etf-universe-lines.v1", "t": t, "as_of": day, "source": "test",
                                                       "columns": ["ticker", "name", "weight_pct", "shares", "value_usd", "class", "us", "key"],
                                                       "rows": lines(t, q, 1e5), "prev": None}).encode())
    out = L.run({}, None)
    assert out["ok"], out

docs = {"head.json.gz": L.HEAD_KEY, "funds.json.gz": L.FUNDS_KEY, "stocks.json.gz": L.OUT + "/stocks.json",
        "f-SPY.json.gz": L.OUT + "/f/SPY.json", "f-ARKK.json.gz": L.OUT + "/f/ARKK.json", "s-NVDA.json.gz": L.OUT + "/s/NVDA.json"}
for name, key in docs.items():
    with open(os.path.join(HERE, name), "wb") as fh:
        fh.write(gzip.compress(json.dumps(get_json(key), sort_keys=True).encode(), mtime=0))
print("wrote", ", ".join(docs))
