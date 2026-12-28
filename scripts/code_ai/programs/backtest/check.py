import random


def model(P, f, s, c):
    e, E, was, tr, di = 1.0, [1.0], 0, 0, 0
    for i in range(1, len(P)):
        now = int(i >= s and sum(P[i - f:i]) / f > sum(P[i - s:i]) / s)
        if now:
            e *= P[i] / P[i - 1]
            di += 1
        if now != was:
            e *= 1 - c
            tr += now
        was = now
        E.append(e)
    hi, dd = 0, 0
    for x in E:
        hi = max(hi, x)
        dd = max(dd, 1 - x / hi)
    return {"equity": [round(x, 6) for x in E], "trades": tr, "days_in": di, "total_return": round(e - 1, 6), "max_drawdown": round(dd, 6)}


def csv(P):
    from datetime import date, timedelta
    return "date,close\n" + "".join("%s,%s\n" % (date(2025, 1, 1) + timedelta(i), p) for i, p in enumerate(P))


def walk(seed, n):
    r, p, P = random.Random(seed), 100.0, []
    for _ in range(n):
        p *= 1 + r.gauss(0, .02)
        P.append(round(p, 2))
    return P


def same(P, f, s, c=None):
    d = js(run("backtest.py", "p.csv", "--fast", f, "--slow", s, *(["--cost", c] if c is not None else []), files={"p.csv": csv(P)}))
    w = model(P, f, s, c or 0)
    for k in ("trades", "days_in", "total_return", "max_drawdown", "equity"):
        if not near(d.get(k), w[k], 2e-6):
            raise AssertionError("%s for closes %s with fast %d, slow %d, cost %s: it should be %s, it is %s" % (k, P[:12], f, s, c, json.dumps(w[k])[:160], json.dumps(d.get(k))[:160]))


@shown()
def small_example():
    same([10, 11, 12, 11, 10, 9, 10, 12, 13, 12, 11], 2, 3)


@shown()
def with_cost():
    same([10, 11, 12, 11, 10, 9, 10, 12, 13, 12, 11, 14], 2, 3, .01)


@shown()
def bad_input():
    o = run("backtest.py", "p.csv", "--fast", 5, "--slow", 5, files={"p.csv": csv([1, 2, 3])})
    ok(o.code == 2, "fast 5 and slow 5 should stop with exit code 2, not %d" % o.code)


@hidden()
def long_random():
    for seed in (1, 2, 3):
        same(walk(seed, 400), 5, 20, .001)


@hidden()
def too_short():
    same([5, 6, 7], 2, 9)
    ok(run("backtest.py", "p.csv", "--fast", 1, "--slow", 2, files={"p.csv": csv([3])}).code == 2, "one price should stop with exit code 2")


def sweep(P, a, b, c, top=None):
    d = js(run("backtest.py", "p.csv", "--sweep", "%d-%d,%d-%d" % (*a, *b), "--cost", c, *(["--top", top] if top else []), files={"p.csv": csv(P)}))
    w = []
    for f in range(a[0], a[1] + 1):
        for s in range(b[0], b[1] + 1):
            if f < s:
                m = model(P, f, s, c)
                w.append({"fast": f, "slow": s, "total_return": m["total_return"], "max_drawdown": m["max_drawdown"], "trades": m["trades"]})
    w.sort(key=lambda x: (-x["total_return"], x["fast"], x["slow"]))
    w = w[:top] if top else w
    ok(isinstance(d, list) and [(x.get("fast"), x.get("slow")) for x in d] == [(x["fast"], x["slow"]) for x in w], "the pairs should come in the order %s, they come as %s" % ([(x["fast"], x["slow"]) for x in w][:8], [(x.get("fast"), x.get("slow")) for x in d][:8] if isinstance(d, list) else d))
    for x, y in zip(d, w):
        ok(all(near(x[k], y[k], 2e-6) for k in y), "a row should be %s, it is %s" % (y, x))


@shown(2)
def sweep_small():
    sweep(walk(7, 60), (2, 4), (3, 6), .001)


@hidden(2)
def sweep_top_and_ties():
    sweep(walk(8, 200), (3, 6), (5, 12), .002, 5)
    sweep([5.0] * 30, (2, 3), (4, 6), 0)
