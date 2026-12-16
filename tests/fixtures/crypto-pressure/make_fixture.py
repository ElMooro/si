"""Builds the test fixture for tests/crypto-pressure-page.test.js by running the engine
(aws/lambdas/justhodl-crypto-pressure/source/lambda_function.py) with Binance, CoinMarketCap and S3 replaced by fakes
that serve seeded random walks. The fixture is test input only: it never reaches the site.
Run: python3 tests/fixtures/crypto-pressure/make_fixture.py"""
import gzip
import importlib.util
import io
import json
import math
import os
import random
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..", "..", "..")
SRC = os.path.join(ROOT, "aws", "lambdas", "justhodl-crypto-pressure", "source")
sys.path.insert(0, os.path.join(ROOT, "aws", "shared"))
sys.path.insert(0, SRC)
spec = importlib.util.spec_from_file_location("cp_lambda_fixture", os.path.join(SRC, "lambda_function.py"))
L = importlib.util.module_from_spec(spec)
spec.loader.exec_module(L)

DAY = 86400000
NOW = int(time.time() * 1000)
COINS = {  # base: (first day, days ago; daily dollars; buy-share tilt; name)
    "BTC": (3000, 2.0e10, 0.004, "Bitcoin"), "ETH": (3000, 1.2e10, -0.006, "Ethereum"), "SOL": (1900, 4e9, 0.012, "Solana"),
    "XRP": (2900, 3e9, -0.01, "XRP"), "DOGE": (2100, 1.5e9, -0.02, "Dogecoin"), "BNB": (2950, 1e9, 0.002, "BNB"),
    "ADA": (2800, 6e8, -0.004, "Cardano"), "LINK": (2600, 5e8, 0.008, "Chainlink"), "AVAX": (1500, 4e8, -0.012, "Avalanche"),
    "SUI": (590, 7e8, 0.02, "Sui"), "PEPE": (950, 3e8, -0.015, "Pepe"), "TON": (900, 1e8, 0.0, "Toncoin"),
    "NEW": (40, 5e7, 0.03, "A coin listed 40 days ago"), "USDC": (2000, 2e9, 0.0, "USD Coin"),
}


class FakeS3:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body


def bars(base):
    ago, dv, tilt, _ = COINS[base]
    rnd = random.Random(sum(map(ord, base)))
    start = NOW - ago * DAY
    start -= start % DAY
    out, px, t = [], 100.0 if base != "BTC" else 4000.0, start
    while t <= NOW:
        cyc = math.sin((t - start) / DAY / 180.0)
        share = 0.5 + tilt * 0.5 + 0.02 * cyc + rnd.gauss(0, 0.01)
        px *= 1 + (share - 0.5) * 0.6 + rnd.gauss(0, 0.025)
        v = dv * math.exp(rnd.gauss(0, 0.35)) * (1 + 0.5 * cyc)
        out.append([t, px, v, v * share, v / px, v * share / px, int(v / 3000)])
        t += DAY
    return out


SERIES = {b: bars(b) for b in COINS}


def http_json(url, **kw):
    if "ticker/24hr" in url:
        return [{"symbol": b + "USDT", "quoteVolume": str(COINS[b][1]), "closeTime": NOW} for b in COINS]
    m = re.search(r"symbol=([A-Z]+)USDT.*startTime=(\d+)", url)
    base, t0 = m.group(1), int(m.group(2))
    rows = [r for r in SERIES[base] if r[0] >= t0][:1000]
    return [[r[0], "%.8g" % r[1], "%.8g" % r[1], "%.8g" % r[1], "%.8g" % r[1], "%.8g" % r[4], r[0] + DAY - 1, "%.2f" % r[2], r[6], "%.8g" % r[5], "%.2f" % r[3], "0"] for r in rows]


fake = FakeS3()
L.s3 = lambda: fake
L.http_json = http_json
L.cmc_listing = lambda notes: {b: {"name": v[3], "mc": v[1] * 40, "rank": i + 1} for i, (b, v) in enumerate(COINS.items())}
out = L.run({})
print(json.dumps(out)[:400])
for key, name in (("data/crypto-pressure.json", "doc.json.gz"), ("data/crypto-pressure/history.json", "history.json.gz"),
                  ("data/crypto-pressure/c/SOL.json", "coin-SOL.json.gz"), ("data/crypto-pressure/c/BTC.json", "coin-BTC.json.gz")):
    with open(os.path.join(HERE, name), "wb") as f:
        f.write(gzip.compress(fake.o[key] if isinstance(fake.o[key], bytes) else fake.o[key].encode(), mtime=0))
print("wrote", sorted(os.listdir(HERE)))
