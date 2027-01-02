import math
import pathlib
import random
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "source"))
import fs_build as B  # noqa: E402


def months(a, n):
    out, m = [], a
    for _ in range(n):
        out.append(m)
        m = B.madd(m, 1)
    return out


def t_fit_recovers_mix():
    random.seed(3)
    ms = months("2010-01", 60)
    fret = [{m: random.gauss(0.005, 0.03 + 0.005 * i) for m in ms} for i in range(13)]
    true = [0.6, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.4] + [0.0] * 5
    ret = {m: sum(true[i] * fret[i][m] for i in range(13)) + random.gauss(0, 0.002) for m in ms}
    a = B.analyse(ret, fret, ms[-1])
    assert abs(a["w"][0] - 0.6) < 0.06 and abs(a["w"][7] - 0.4) < 0.06 and abs(sum(a["w"]) - 1) < 0.01 and a["r2"] > 0.9, a
    assert "US large value" in B.mix_label(a["w"])
    oos = B.out_of_sample(ret, fret, ms[-13])
    assert oos and oos[0] > 0.8
    d = B.drift(ret, fret, ms[-1], years=1)
    assert len(d) == 2 and len(d[0]) == 15


def t_returns_and_projection():
    r = B.monthly_returns({"2020-01": 100, "2020-02": 110, "2020-04": 121})
    assert abs(r["2020-02"] - 0.1) < 1e-9 and "2020-04" not in r
    p = B.project_simplex([0.5, 0.9, -1])
    assert abs(sum(p) - 1) < 1e-9 and min(p) >= 0


def t_perf_and_capture_test():
    random.seed(5)
    ms = months("1998-01", 300)
    bench = {m: random.gauss(0.007, 0.045) for m in ms}
    lev = {m: 2 * bench[m] for m in ms}
    p = B.perf(lev, bench, ms[-1])
    assert abs(p[0] - 2) < 1e-6 and abs(p[1] - 200) < 1 and abs(p[2] - 200) < 1 and p[6] < 0 and p[7] >= 1, p
    cl = {}
    for i in range(60):
        v, s = 100.0, {}
        b = random.uniform(0.3, 1.5)
        for m in ms:
            v *= 1 + b * bench[m] + random.gauss(0.0005 * (i % 3), 0.01)
            s[m] = [m + "-28", v, 5e6]
        cl["F%d" % i] = s
    v, spy = 100.0, {}
    for m in ms:
        v *= 1 + bench[m]
        spy[m] = [m + "-28", v, 9e9]
    cl["SPY"] = spy
    tst = B.capture_test(cl, bench, ms[-1])
    assert tst["capture"]["early"]["years"] >= 8 and tst["ir"]["late"]["years"] >= 8 and tst["capture"]["verdict"] in ("held up in both periods", "no edge")


for f in (t_fit_recovers_mix, t_returns_and_projection, t_perf_and_capture_test):
    f()
print("ok 3 tests")
