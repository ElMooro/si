"""Crypto tools, step 4 (read-only study): the crypto rules on the whole record, before the engine goes live. Prints test results only."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-crypto-strategies" / "source"))
from ops_report import report  # noqa: E402
import crypto_bank as K  # noqa: E402
import cs_core as C  # noqa: E402
import cs_picks as P  # noqa: E402

with report("ops_19904_crypto_strategies_study") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")

    def load(k):
        raw = s3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    t = time.time()
    bank = load("crypto-lab-bank/v1/binance.json.gz")
    drop = [k for k, x in bank["coins"].items() if K.is_share(k, x["s"]) or not K.is_coin(k.split("#")[0])]
    r.log("left out (shares and leveraged): %s" % drop)
    btc = load("data/warm/coinmetrics/a/btc.json.gz")["m"]["PriceUSD"]
    B = P.Bank(bank, drop)
    days = [B.day(i) for i in range(B.n)]
    b = C.fill(btc, C.days_between(btc[0][0], days[-1]))[-B.n:]
    full = C.fill(btc, C.days_between(btc[0][0], days[-1]))
    brake = [x > y for x, y in zip(full, [q or 9e9 for q in C.sma(full, 200)])][-B.n:]
    i0 = next(i for i in range(B.n) if len(B.field(i)) >= 30)
    r.log("field of 30 coins from %s; field sizes %s" % (days[i0], {days[i][:7]: len(B.field(i)) for i in range(i0, B.n, 180)}))
    G = P.run(B, i0, brake)
    r.log("run %.0f s" % (time.time() - t))
    sp = days.index("2023-01-01") - i0
    cs = [0.0] * B.n
    rows = [("Bitcoin held", [x / b[i0] for x in b[i0:]])]
    rows += [("%s%s" % (k[0], " +brake" if k[1] else ""), g) for k, g in G.items()]
    for nm, g in rows:
        f = lambda s: "%6.1f%% fall %5.1f%% sh %s g/f %s" % (s["ann"] * 100, s["worst"] * 100, s["sharpe"], s["gain_per_fall"])  # noqa: E731
        r.log("%-18s whole %s | early %s | recent %s" % (nm, f(C.stats(g, cs, 0)), f(C.stats(g[:sp + 1], cs, 0)), f(C.stats([x / g[sp] for x in g[sp:]], cs, 0))))
    tl, n = P.spread(B, C, None)
    r.log("spread over %d coins %.0f s" % (n, time.time() - t))
    for k, x in tl.items():
        r.log("%-10s %s" % (k, x))
