#!/usr/bin/env python3
"""the Leading indicators engine's own tests: run before every build, on made-up numbers only."""
import io
import json
import os
import sys
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import numpy as np  # noqa: E402
import build as B  # noqa: E402
import core as C  # noqa: E402
import read as RD  # noqa: E402
import tickers as T  # noqa: E402


def test_list():
    assert len(T.ROWS) == 62 and len({r[0] for r in T.ROWS}) == 62 and len(T.AREAS) == 17
    for t, what, c, kind, k, match, say in T.ROWS:
        assert kind in ("lead", "survey", "hard", "act", "mkt") and match in ("same", "own", "near", "none") and c in T.SIZE, t
        assert (k is None) == (match == "none") and (say or match in ("same", "own")), t
        assert k is None or k in B.SPEC or k.split(":")[0] in B.SPEC, t


    near = {r[4] for r in T.ROWS if r[5] == "near" and not r[4].startswith("cli:")}
    assert near <= set(T.NEAR) and "ISM" not in T.NEAR["us_orders"], near - set(T.NEAR)               # a stand-in never carries the sold survey's name as its own


def test_months():
    g = C.Grid("2026-12")
    assert C.mm(C.mi("2026-12") + 1) == "2027-01" and g.m[-1] == "2026-12" and g.m[g.i("1996-01")] == "1996-01"
    x = g.put({"2026-03": 1.0, "2026-06": 2.0})
    f = C.fill(x, 2)
    assert f[g.i("2026-05")] == 1 and f[g.i("2026-08")] == 2 and np.isnan(f[g.i("2026-09")]) and np.isnan(C.known(x, 1)[g.i("2026-03")]) and C.known(x, 1)[g.i("2026-04")] == 1
    assert RD.quarters([("2026-07-01", 3.0)]) == {"2026-09": 3.0} and RD.monthly([("2026-07-01", 1.0), ("2026-07-08", 3.0)]) == {"2026-07": 2.0}


def test_spells_and_leads():
    p = np.array([1, 1, -1, -1, -1, -1, 1, -1, 1, -1, -1, -1.])
    assert C.spells(p) == [(2, 5, False), (9, 11, True)] and C.side(p) == (-1, 9)
    assert C.lead(p, 5) == 4 and C.lead(p, 6) == 0 and C.lead(np.array([np.nan, 1.0]), 0) is None
    y = np.array([0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 0, 0.])
    assert C.alarms(p, y, np.ones(12, bool)) == {"n": 2, "hit": 1, "usual": .167}


def days(n, y=1990):
    import datetime
    d = datetime.date(y, 1, 1)
    out = []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += datetime.timedelta(1)
    return out


def test_falls():
    px = np.r_[np.linspace(100, 200, 300), np.linspace(200, 170, 40), np.linspace(170, 230, 100), np.linspace(230, 216, 20), np.linspace(216, 260, 100), np.linspace(260, 200, 50)]
    d = days(len(px))
    F = C.falls(d, px)
    assert [(round(f[2], 2), f[3]) for f in F] == [(-.15, False), (-.23, True)] and F[0][0] == d[300], F


def test_a_leader_is_found_and_noise_is_not():
    rng = np.random.default_rng(5)
    g = C.Grid("2025-12")
    n = g.n
    wave = np.sin(np.arange(n) / 9.0 + np.cumsum(rng.normal(0, .06, n)))
    fall = (np.roll(wave, -8) < -.75).astype(float)
    p = np.roll(wave, 0) - np.roll(wave, 3)
    good = C.judge(g, -np.roll(fall, 0) + rng.normal(0, .8, n), fall, fall, [], [])
    assert good["v"] == "led" and good["luck"] <= .05
    bad = [C.judge(g, np.convolve(rng.normal(size=n + 9), np.ones(10), "valid"), fall, fall, [], [])["v"] for _ in range(12)]
    assert bad.count("led") <= 2, bad
    assert np.isfinite(p).all()


def test_index_out_of_parts():
    rng = np.random.default_rng(2)
    n = 400
    common = np.convolve(rng.normal(size=n + 11), np.ones(12) / 12, "valid") * 2
    parts = [(100 * np.exp(np.cumsum(common * k / 100 + rng.normal(0, k / 200, n))), "pct") for k in (1, 5, 20)] + [(common + rng.normal(0, .1, n), "level")]
    idx, share = C.lead_index(parts)
    ok = np.isfinite(idx)
    assert ok[70:].all() and np.corrcoef(np.diff(np.log(idx[ok])), common[ok][1:])[0, 1] > .9 and np.nanstd(share[0]) / np.nanstd(share[2]) < 1.6          # the loud part doesn't drown the quiet one
    cut = C.lead_index([(x[:300], h) for x, h in parts])[0]
    assert np.allclose(cut[ok[:300]], idx[:300][ok[:300]])                                                  # what comes later changes nothing before


def test_readers():
    o = RD.oecd("DATAFLOW,REF_AREA,MEASURE,TIME_PERIOD,OBS_VALUE\nX,USA,LI,2026-11,100.94\nX,USA,BCICP,2026-11,99\n")
    assert o["cli"] == {"USA": {"2026-11": 100.94}} and o["bci"]["USA"]["2026-11"] == 99
    e = RD.editions("DATAFLOW,REF_AREA,EDITION,TIME_PERIOD,OBS_VALUE\n" + "".join("X,USA,202612,2026-%02d,%s\n" % (m, 100 + m) for m in range(5, 12)), {"USA"})
    assert e == {"2026-12": {"USA": [3.0, None, 1, 111.0]}}
    s = {"series": [{"id": "M240421.1", "name": "Composite Leading Index", "obs": [["2026-04-01", 119.0], ["2026-07-01", 120.5]]}, {"id": "M1.1", "name": "Leading", "obs": []}]}
    assert RD.singapore(s) == {"2026-09": 120.5, "2026-06": 119.0}
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("manifest.csv", "a,b\n1,2\n")
        z.writestr("x.csv", "Date,領先指標綜合指數,領先指標不含趨勢指數\n198201,18.1,99\n202611,150.2,101\n".encode("utf-8-sig"))
    assert RD.taiwan(b.getvalue()) == {"1982-01": 99.0, "2026-11": 101.0}
    rows = [["", "", "", ""], ["", None, "Leading Index", "Coincident Index"]] + [[1985 + i // 12 if i % 12 == 0 else None, i % 12 + 1, 90 + i / 10, 80] for i in range(300)]
    j = RD.japan({"s": rows})
    assert j["1985-01"] == 90 and j["1986-02"] == 91.3 and len(j) == 300
    p = {"config": {"series": [{"name": "GDP by sector - Construction"}, {"name": "GDP - Seasonally adjusted"}]}, "periods": [{"name": "Nov.2025", "values": ["9", "100"]}, {"name": "Nov.26", "values": ["1", "103"]}, {"name": "Dic.26", "values": ["1", "n.d."]}]}
    assert {k: round(v, 6) for k, v in RD.peru(json.dumps(p)).items()} == {"2026-11": 3.0}
    assert abs(RD.yoy({"2025-01": 100.0, "2026-01": 103.0})["2026-01"] - 3) < 1e-9


def test_put_guard():
    s = RD.Sources.__new__(RD.Sources)
    for k in ("data/other.json", "data/leading-indicators/../x.json"):
        try:
            s.put(k, {})
            raise SystemExit("wrote " + k)
        except AssertionError:
            pass


if __name__ == "__main__":
    for k, f in list(globals().items()):
        if k.startswith("test_"):
            f()
            print("ok", k)
