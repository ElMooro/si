import argparse
import csv
import json
import sys


def stop(m):
    print(m, file=sys.stderr)
    sys.exit(2)


def test(P, f, s, c):
    e, E, was, trades, days = 1.0, [1.0], False, 0, 0
    for i in range(1, len(P)):
        now = i >= s and sum(P[i - f:i]) / f > sum(P[i - s:i]) / s
        if now:
            e *= P[i] / P[i - 1]
            days += 1
        if now != was:
            e *= 1 - c
            trades += now
        was = now
        E.append(e)
    hi = dd = 0.0
    for x in E:
        hi = max(hi, x)
        dd = max(dd, 1 - x / hi)
    return {"equity": [round(x, 6) for x in E], "trades": trades, "days_in": days, "total_return": round(e - 1, 6), "max_drawdown": round(dd, 6)}


p = argparse.ArgumentParser()
p.add_argument("file")
p.add_argument("--fast", type=int)
p.add_argument("--slow", type=int)
p.add_argument("--cost", type=float, default=0)
p.add_argument("--sweep")
p.add_argument("--top", type=int)
a = p.parse_args()
P = [float(r["close"]) for r in csv.DictReader(open(a.file))]
if len(P) < 2:
    stop("too few prices")
if a.sweep:
    (f0, f1), (s0, s1) = [[int(y) for y in x.split("-")] for x in a.sweep.split(",")]
    out = []
    for f in range(f0, f1 + 1):
        for s in range(s0, s1 + 1):
            if f < s:
                r = test(P, f, s, a.cost)
                out.append({"fast": f, "slow": s, **{k: r[k] for k in ("total_return", "max_drawdown", "trades")}})
    out.sort(key=lambda x: (-x["total_return"], x["fast"], x["slow"]))
    print(json.dumps(out[:a.top] if a.top else out))
else:
    if not a.fast or not a.slow or a.fast >= a.slow:
        stop("fast has to be smaller than slow")
    print(json.dumps(test(P, a.fast, a.slow, a.cost)))
