"""Offline tests of justhodl-sell-rules: rule math on series with known turns, and the whole test on made-up prices."""
from datetime import date, timedelta
import math
import os
import random
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.append(os.path.join(HERE, "..", "..", "..", "shared"))

import sr_rules as R            # noqa: E402
import sr_universe as U         # noqa: E402
import lambda_function as L     # noqa: E402

FAILS = []


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else "  " + str(detail)))
    if not ok:
        FAILS.append(name)


def bdays(start, n):
    d, out = date.fromisoformat(start), []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def no_cash(a, b):
    return 0.0


# --- catalogue
check("19 rules", len(R.RULES) == 19, len(R.RULES))
check("ids unique", len(set(R.RULE_IDS)) == len(R.RULE_IDS))
check("stack parts exist", all(p in R.BY_ID for r in R.RULES if r["kind"] == "stack" for p in r["parts"]))
check("every rule has how and source", all(r.get("how") and r.get("src") and r.get("name") for r in R.RULES))
check("research points at real rules", all(t in R.BY_ID for x in U.RESEARCH for t in x["tested"]))

# --- path rules on a known path: flat 300 days, then up 30% over 60 days, then down 40%
days = bdays("2000-01-03", 700)
c = [100.0] * 300 + [100.0 * (1 + 0.3 * i / 60) for i in range(1, 61)] + [130.0 * (1 - 0.4 * i / 100) for i in range(1, 101)]
c += [78.0] * (700 - len(c))
atr = R.indicators(days, c, None)["atr"]
out, worst = R.walk(c, 299, 299 + 252, atr)
check("tp25 fires on the way up", out["tp25"] is not None and c[out["tp25"]] >= 125.0, out["tp25"])
check("trail after +25% fires below 0.9 x high", out["tp25trail"] is not None and c[out["tp25trail"]] <= 117.0 + 1e-9)
check("stop8 fires under 92", out["stop8"] is not None and c[out["stop8"]] <= 92.0 + 1e-9)
check("trailing 20% fires at 104 or lower", out["trail20"] is not None and c[out["trail20"]] <= 104.0 + 1e-9)
check("trail20 before stop8", out["trail20"] < out["stop8"])
check("time stop silent when up at 3 months", out["time3m"] is None)
check("worst drawdown is about -40%", abs(worst[-1] + 0.40) < 0.01, worst[-1])

# --- a buy that goes nowhere trips the time stop
flat = [100.0] * 700
out2, _ = R.walk(flat, 300, 552, R.indicators(days, flat, None)["atr"])
check("time stop at 63 sessions when not up", out2["time3m"] == 363, out2["time3m"])

# --- trade: sold next close, then cash; untouched rules equal holding
ind = R.indicators(days, c, None)
ms = R.month_state(days, c, dict(ind, spx=None), no_cash, {})
flags = R.state_flags(c, ind, ms)
nxt = {r: R.next_true(flags[r]) for r in R.STATE_IDS}
res = R.trade(days, c, 299, 299 + 252, ind["atr"], nxt, no_cash)
d = out["stop8"]
check("stop8 result is next close over buy", abs(res["stop8"][0] - (c[d + 1] / c[299] - 1)) < 1e-9, res["stop8"])
check("hold result", abs(res["_hold"][0] - (c[551] / c[299] - 1)) < 1e-9)
check("stack takes the first of its parts",
      res["stack_trend"][1] == min(x[1] for x in (res["chand3"], res["sma10m"]) if x[3]) if (res["chand3"][3] or res["sma10m"][3]) else True)
check("ma200 trips after the fall", res["ma200"][3], res["ma200"])

# --- cash is earned after a sale
def cash5(a, b):
    return 0.05 * (date.fromisoformat(b).toordinal() - date.fromisoformat(a).toordinal()) / 365.0
res5 = R.trade(days, c, 299, 299 + 252, ind["atr"], nxt, cash5)
check("cash adds to a sale", res5["stop8"][0] > res["stop8"][0])

# --- indicators
ma = R.rolling_mean([1, 2, 3, 4, 5], 2)
check("rolling mean", ma == [None, 1.5, 2.5, 3.5, 4.5], ma)
check("month ends exclude the open month", R.month_ends(["2000-01-30", "2000-01-31", "2000-02-01", "2000-02-02"]) == [1])
up = [100 * 1.001 ** i for i in range(700)]
ind_up = R.indicators(days, up, None)
check("no trend break on a steady rise", not any(R.state_flags(up, ind_up, R.month_state(days, up, dict(ind_up, spx=None), no_cash, {}))["ma200"]))
vols = [1e6] * 700
dist_c = list(up)
for k in range(600, 630, 2):
    dist_c[k] = dist_c[k - 1] * 0.99
    vols[k] = vols[k - 1] * 1.5
dind = R.indicators(days, dist_c, vols)
check("distribution days counted", max(dind["dist"][600:640]) >= 5, max(dind["dist"][600:640]))

# --- stats and verdict
outv = [0.1, -0.05, 0.2, -0.3, 0.05] * 40
holdv = [0.12, -0.1, 0.25, -0.5, 0.05] * 40
st = R.stats(outv, holdv, [100] * 200, [-0.1] * 200, [-0.2] * 200, [1, 0, 1, 1, 0] * 40, list(range(200)))
check("stats n", st["n"] == 200)
check("worst 5% of rule beats holding", st["cvar5"] > st["cvar5_hold"], st)
check("losers saved", st["saved"] is not None and st["saved"] > 0)
check("share sold", abs(st["sold"] - 0.6) < 1e-9)
check("verdict works", R.verdict([st, st], st) == "works")
worse = dict(st, rr=0.1, rr_hold=0.5)
check("verdict hurts", R.verdict([worse, worse], worse) == "hurts")
check("verdict mixed", R.verdict([st, worse], st) == "mixed")
check("verdict untested", R.verdict([None, st], st) == "untested")

# --- the whole test on made-up prices
random.seed(7)
alld = bdays("1990-01-02", 9300)
last = alld[-1]


def series(sym, cls, drift, vol, start=0, stop=None):
    p, rows = 50.0, []
    for i, d in enumerate(alld[start:stop]):
        p *= math.exp(drift / 252 + vol / math.sqrt(252) * random.gauss(0, 1))
        rows.append((d, round(p, 4), 1e6 * (1 + random.random())))
    return L.Series(sym, cls, rows)


ser = {"SPY": series("SPY", "fund", 0.07, 0.16)}
for i in range(30):
    ser["S%d" % i] = series("S%d" % i, "stock", 0.02 + 0.01 * i % 0.15, 0.3)
ser["DEAD"] = series("DEAD", "stock", -0.2, 0.5, 0, 4000)          # stops trading in 2005
ser["GLD"] = series("GLD", "commodity", 0.04, 0.15, 3800)
ser["BTCUSD"] = series("BTCUSD", "crypto", 0.5, 0.8, 6500)
members = {"S%d" % i for i in range(30)} | {"DEAD"}


def member_at(d):
    return members if d < "2005-06-01" else members - {"DEAD"}


first = date.fromisoformat("1990-01-01").toordinal()
cash = L.make_cash(L.cash_index([("1990-01-02", 5.0), ("2009-01-02", 0.1), ("2016-01-04", 2.0)], first,
                                date.fromisoformat(last).toordinal()), first)
check("cash index grows", cash("2000-01-03", "2001-01-03") > 0.04)
close_on, regime = L.spx_tools(ser["SPY"])
t = time.time()
book, tested, months = L.backtest(ser, cash, close_on, regime, member_at, ser["SPY"].o[-1], time.time() + 600)
took = time.time() - t
print("  trades %d in %.1fs" % (len(book), took))
check("trades made", len(book) > 2000, len(book))
check("dead stock tested while a member", tested["stock"] == 31, tested)
check("coins and gold tested", tested["crypto"] == 1 and tested["commodity"] == 1, tested)
rec, counts = L.summarize(book)
check("every rule has a record", set(rec) == set(R.RULE_IDS))
check("picks are a tenth of members", 2 <= max(months.values()) <= 31 and counts["stock"]["picks"] < counts["stock"]["all"] * 1.2, counts)
check("verdicts given", all(rec[r]["verdict"]["all"] in ("works", "mixed", "hurts", "untested") for r in rec))
check("years since 1996", rec["stop8"]["years"]["picks"][0][0] == 1996, rec["stop8"]["years"]["picks"][:2])
doc = L.build_doc(rec, counts, tested, months, book, "2026-12-17T00:00:00+00:00", ser["SPY"], 10, 12, ["DEAD"], 1,
                  members, [{"date": "1996-03-01", "add": "S1", "rem": "X"}])
import json
blob = json.dumps(doc, allow_nan=False)
check("document is plain JSON", len(blob) > 10000)
check("ranked has every rule", sorted(doc["ranked"]) == sorted(R.RULE_IDS))
verdicts = {}
for rid, r in doc["records"].items():
    for g, v in r["verdict"].items():
        verdicts.setdefault(g, {})[rid] = v
s = ser["S3"]
dd, ind, fl = L.prepare(s, cash, close_on, regime)
sig = L.signal(s, dd, ind, fl, verdicts)
check("signal verdict", sig["v"] in ("Sell", "Watch", "Hold"), sig)
check("signal levels", sig["lv"]["stop8"] < sig["px"] < sig["lv"]["tp25"])
check("signal JSON", json.dumps(sig, allow_nan=False) is not None)
crash = L.Series("CR", "stock", [(alld[i], 100.0 if i < 9000 else 100.0 * 0.995 ** (i - 9000), 1e6 + i * 10) for i in range(9300)])
dd, ind, fl = L.prepare(crash, cash, close_on, regime)
sig2 = L.signal(crash, dd, ind, fl, {"all": {r: "works" for r in R.RULE_IDS}})
check("a crash reads Sell", sig2["v"] == "Sell" and "trail20" in sig2["fire"] and "ma200" in sig2["fire"], sig2)
check("ust10y carry with flat yield", abs(L.ust10y([("2000-01-03", 5.0)] * 1 + [("2000-01-04", 5.0)])[-1][1] - 100 * (1 + 0.05 / 252)) < 1e-6)
mem = L.membership({"A", "B"}, [{"date": "2010-05-01", "add": "B", "rem": "C"}])
check("membership walks back", mem("2009-01-01") == {"A", "C"} and mem("2011-01-01") == {"A", "B"})

ps = L.portfolio_syms({"assets": [{"s": "SPY"}, {"s": "BILL"}, {"s": "BTC"}, {"s": "ETH"}, {"s": "MSTR"}, {"s": "BRK.B"}, {"s": "MSTR"}, {"s": ""}]})
check("portfolio engine assets get sell signals (coins as crypto, T-bills left out)", ps == ["SPY", "BTCUSD", "ETHUSD", "MSTR", "BRK-B"], ps)
check("no portfolio document reads as none", L.portfolio_syms(None) == [])

print("%d failed" % len(FAILS))
sys.exit(1 if FAILS else 0)
