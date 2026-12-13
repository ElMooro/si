import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import sw_core as C  # noqa: E402
import lambda_function as L  # noqa: E402


def mk(closes, start="2025-06-01", rng=0.01):
    from datetime import date, timedelta
    d0 = date.fromisoformat(start)
    out = []
    prev = closes[0]
    for i, c in enumerate(closes):
        o = prev
        out.append({"d": (d0 + timedelta(days=i)).isoformat(), "o": o, "h": max(o, c) * (1 + rng), "l": min(o, c) * (1 - rng), "c": c, "v": 1e6})
        prev = c
    return out


def wave(n, base=100, amp=0.0, seed=1):
    random.seed(seed)
    return [base * (1 + amp * math.sin(i / 9.0)) * (1 + random.uniform(-0.002, 0.002)) for i in range(n)]


def test_double_bottom_confirmed_and_about():
    # down to 80, rally to 92, back to 80.5, then up through 92
    seg = [100 - i for i in range(20)] + [80 + i * 0.6 for i in range(20)] + [92 - i * 0.575 for i in range(20)] + [80.5 + i * 0.8 for i in range(20)]
    closes = wave(120) + seg
    p = C.double_pattern(closes, "bottom")
    assert p and p["status"] == "CONFIRMED", p
    # about to form: down to 80, rally to 92, now falling back to 82
    seg2 = [100 - i for i in range(20)] + [80 + i * 0.6 for i in range(20)] + [92 - i * 0.53 for i in range(20)]
    p2 = C.double_pattern(wave(120) + seg2, "bottom")
    assert p2 and p2["status"] == "ABOUT" and p2["to_first_pct"] <= 3, p2


def test_double_top_formed():
    seg = [80 + i for i in range(20)] + [100 - i * 0.6 for i in range(20)] + [88 + i * 0.6 for i in range(20)] + [99.5 - i * 0.65 for i in range(10)]   # 1.0.3: back at least half way, second top recent
    p = C.double_pattern(wave(120, 80) + seg, "top")
    assert p and p["status"] in ("FORMED", "CONFIRMED"), p


def test_bollinger_squeeze_and_stretch():
    closes = wave(200, amp=0.08) + [100.0 + 0.01 * (i % 2) for i in range(25)]
    b = C.bollinger(closes)
    assert b["width_rank"] < 5, b
    st = C.bollinger(wave(250, amp=0.01) + [115.0])
    assert st["z"] > 2 and st["beyond"] > 0, st


def test_candle_size():
    bars = mk(wave(150))
    bars[-1] = {**bars[-1], "h": bars[-1]["c"] * 1.06, "l": bars[-1]["c"] * 0.95}
    c = C.candle(bars)
    assert c["size"] > 3, c


def test_ceiling_and_floor():
    # bounces between 90 and 110 three times
    cyc = []
    for _ in range(4):
        cyc += [90 + i for i in range(20)] + [110 - i for i in range(20)]
    cyc += [90 + i for i in range(18)]          # now at 107, under the 110 ceiling
    bars = mk(cyc, rng=0.002)
    ce = C.level(bars, "ceiling")
    assert ce and ce["touches"] >= 3 and ce["dist_pct"] < 3.5, ce
    cyc2 = cyc[:-18] + [90 + i * 0.2 for i in range(10)]
    fl = C.level(mk(cyc2, rng=0.002), "floor")
    assert fl and fl["touches"] >= 3 and fl["dist_pct"] < 3, fl


def test_down_day_capture():
    random.seed(3)
    spy, stk = [100.0], [50.0]
    for i in range(300):
        m = random.uniform(-0.02, 0.018)
        spy.append(spy[-1] * (1 + m))
        stk.append(stk[-1] * (1 + (0.2 * m if m < 0 else m)))
    a, b = mk(stk), mk(spy)
    r = C.stock_read("X", a, b)
    dd = r["down_days"]
    assert dd and dd["capture"] < 0.3 and dd["days"] > 20, dd


def test_build_and_screens():
    random.seed(5)
    mem = {f"S{i}": {"n": f"Stock {i}", "sec": "Tech"} for i in range(80)}
    caps = {t: 1000 * (100 - i) for i, t in enumerate(mem)}

    def fetch(t):
        seed = sum(map(ord, t))
        random.seed(seed)
        c = [100.0]
        for _ in range(300):
            c.append(c[-1] * (1 + random.uniform(-0.025, 0.025)))
        return mk(c)
    doc = L.build(mem, caps, fetch)
    ids = [x["id"] for x in doc["lists"]]
    assert ids[:3] == ["dump_d1", "dump_w1", "dump_m1"], ids
    assert all(r["d1"] < 0 for r in doc["lists"][0]["rows"])
    assert doc["universe"]["screened"] == 80 and doc["spy"]
    assert set(C.SCREEN_ORDER) == set(ids)


if __name__ == "__main__":
    fails = 0
    for k, f in list(globals().items()):
        if k.startswith("test_") and callable(f):
            try:
                f()
                print("ok  ", k)
            except Exception as e:  # noqa: BLE001
                fails += 1
                print("FAIL", k, type(e).__name__, e)
    sys.exit(1 if fails else 0)
