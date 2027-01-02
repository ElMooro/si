"""Tests for justhodl-gamma-vol. Run: python run_tests.py"""
import json
import math
import os
import random
import sys
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import gv_build as B  # noqa: E402

NOW = int(datetime(2026, 12, 17, 13, 0, tzinfo=timezone.utc).timestamp())
PASSED = []


def test(fn):
    fn()
    PASSED.append(fn.__name__)
    return fn


def smile_vol(k, T):
    """A made-up market: 20% at the money, puts richer (skew), term rising."""
    return 0.20 + 0.02 * math.sqrt(T) - 0.35 * k + 0.6 * k * k


def make_chain(S=6000.0, r=0.04, q=0.013, oi_fn=None, spread=0.02, n_exp=None):
    exps = []
    d0 = datetime.fromtimestamp(NOW, tz=timezone.utc).date()
    for dd in [0, 1, 2, 3, 6, 9, 14, 21, 30, 44, 58, 93, 184, 366]:
        exps.append(int(datetime(*(d0 + timedelta(days=dd)).timetuple()[:3], tzinfo=timezone.utc).timestamp()))
    if n_exp:
        exps = exps[:n_exp]
    out = []
    for e in exps:
        T = B.years_to(e, NOW)
        F = S * math.exp((r - q) * T)
        rows = []
        for i in range(-40, 41):
            K = round(S * (1 + i * 0.01) / 5) * 5
            v = smile_vol(math.log(K / F), T)
            for call in (True, False):
                px = B.price(S, K, T, r, q, v, call)
                oi = oi_fn(K, call, T) if oi_fn else 1000
                rows.append({"K": float(K), "call": call, "oi": float(oi), "bid": px * (1 - spread) if px > 0.05 else 0.0,
                             "ask": px * (1 + spread) + 0.05, "last": px, "yiv": v, "vol": 0.0})
        out.append((e, rows))
    return {"spot": S, "expiries": out}


@test
def implied_vol_round_trips():
    for call in (True, False):
        for v in (0.08, 0.2, 0.6, 1.4):
            px = B.price(100, 105, 0.3, 0.04, 0.01, v, call)
            assert abs(B.implied(px, 100, 105, 0.3, 0.04, 0.01, call) - v) < 1e-4


@test
def greeks_match_finite_differences():
    S, K, T, r, q, v = 100.0, 103.0, 0.25, 0.04, 0.015, 0.25
    for call in (True, False):
        dl, g, va, ch = B.greeks(S, K, T, r, q, v, call)
        h = 0.01
        d_up = B.greeks(S + h, K, T, r, q, v, call)[0]
        d_dn = B.greeks(S - h, K, T, r, q, v, call)[0]
        assert abs((d_up - d_dn) / (2 * h) - g) < 1e-4, "gamma"
        dv = 1e-4
        assert abs((B.greeks(S, K, T, r, q, v + dv, call)[0] - B.greeks(S, K, T, r, q, v - dv, call)[0]) / (2 * dv) - va) < 1e-3, "vanna"
        dt = 1e-5
        # charm = change of delta as time passes (T shrinks)
        fd = (B.greeks(S, K, T - dt, r, q, v, call)[0] - B.greeks(S, K, T + dt, r, q, v, call)[0]) / (2 * dt)
        assert abs(fd - ch) < 1e-3, ("charm", call, fd, ch)


@test
def parity_finds_the_dividend_yield():
    ch = make_chain()
    chain = [(B.years_to(e, NOW), rows) for e, rows in ch["expiries"]]
    q = B.parity_q(6000.0, 0.04, chain)
    assert abs(q - 0.013) < 0.004, q


@test
def surface_recovers_the_smile():
    S, r, q = 6000.0, 0.04, 0.013
    ch = make_chain()
    chain = [(B.years_to(e, NOW), e, rows) for e, rows in ch["expiries"]]
    surf = B.Surface([(T, B.smile_points(S, T, r, q, rows)) for T, _e, rows in chain if T > 1.5 / 365])
    assert surf.ok()
    for d in (30, 90):
        T = d / 365.0
        assert abs(surf.iv(0.0, T) - smile_vol(0.0, T)) < 0.01, (d, surf.iv(0.0, T))
        assert abs(surf.iv(-0.08, T) - smile_vol(-0.08, T)) < 0.012
    vs = B.vol_surface(surf, r, q, 1.0)
    assert vs["tenors"] == [7, 14, 30, 60, 90, 180, 365]
    assert vs["rr25"] < 0, "puts are richer"
    assert vs["skew90_110"] > 0
    assert abs(vs["atm30"] - smile_vol(0, 30 / 365) * 100) < 1.0
    assert len(vs["grid"]) == 7 and len(vs["grid"][0]) == len(B.MONEYNESS)


@test
def all_calls_means_dealers_long_gamma_and_puts_short():
    S, r, q = 6000.0, 0.04, 0.013
    for only_calls, sign in ((True, 1), (False, -1)):
        ch = make_chain(oi_fn=lambda K, call, T, oc=only_calls: 1000 if call == oc else 0)
        chain = [(B.years_to(e, NOW), e, rows) for e, rows in ch["expiries"]]
        surf = B.Surface([(T, B.smile_points(S, T, r, q, rows)) for T, _e, rows in chain if T > 1.5 / 365])
        cons = B.contracts_with_iv(S, r, q, chain, surf)
        ex = B.exposures(S, r, q, cons, 100, 0.10, NOW)
        assert ex["net"] * sign > 0
        assert all(p[1] * sign >= 0 for p in ex["profile"])
        assert ex["flip"] is None


@test
def flip_and_walls_sit_where_the_book_says():
    """Big put open interest below 5,850 and calls above 6,150: gamma flips between them, walls on the heavy strikes."""
    S, r, q = 6000.0, 0.04, 0.0

    def oi(K, call, T):
        if call:
            return 30000 if K == 6180 else (2000 if K > 6000 else 100)
        return 40000 if K == 5820 else (3000 if K < 6000 else 100)
    ch = make_chain(r=r, q=q, oi_fn=oi)
    chain = [(B.years_to(e, NOW), e, rows) for e, rows in ch["expiries"]]
    surf = B.Surface([(T, B.smile_points(S, T, r, q, rows)) for T, _e, rows in chain if T > 1.5 / 365])
    cons = B.contracts_with_iv(S, r, q, chain, surf)
    ex = B.exposures(S, r, q, cons, 100, 0.10, NOW)
    assert ex["call_wall"] == 6180, ex["call_wall"]
    assert ex["put_wall"] == 5820, ex["put_wall"]
    assert ex["flip"] is not None and 5820 < ex["flip"] < 6180, ex["flip"]
    # the profile is the same function as the spot number
    mid = ex["profile"][40]
    assert abs(mid[0] - S) < 1e-6 and abs(mid[1] - ex["net"]) <= abs(ex["net"]) * 1e-6 + 1
    assert ex["by_strike"] and ex["by_expiry"]


@test
def closed_market_prices_strikes_from_last_trades():
    """Outside the session Yahoo zeroes stock option bids: the last trade must still give a surface and a book."""
    S, r, q = 6000.0, 0.04, 0.0
    ch = make_chain(r=r, q=q)
    for _e, rows in ch["expiries"]:
        for c in rows:
            c["bid"] = c["ask"] = 0.0
            c["yiv"] = 0.0000100        # Yahoo's placeholder when it has no quote
    chain = [(B.years_to(e, NOW), e, rows) for e, rows in ch["expiries"]]
    surf = B.Surface([(T, B.smile_points(S, T, r, q, rows)) for T, _e, rows in chain if T > 1.5 / 365])
    assert surf.ok()
    assert abs(surf.iv(0.0, 30 / 365.0) - smile_vol(0.0, 30 / 365.0)) < 0.02
    cons = B.contracts_with_iv(S, r, q, chain, surf)
    assert len(cons) > 1000, len(cons)


@test
def walls_split_by_side_of_spot():
    """One round strike holding both the biggest call and put books: call wall above spot, put wall below."""
    S, r, q = 6000.0, 0.04, 0.0

    def oi(K, call, T):
        if K == 6000:
            return 90000
        if call:
            return 20000 if K == 6120 else 500
        return 25000 if K == 5880 else 500
    ch = make_chain(r=r, q=q, oi_fn=oi)
    chain = [(B.years_to(e, NOW), e, rows) for e, rows in ch["expiries"]]
    surf = B.Surface([(T, B.smile_points(S, T, r, q, rows)) for T, _e, rows in chain if T > 1.5 / 365])
    ex = B.exposures(5990.0, r, q, B.contracts_with_iv(5990.0, r, q, chain, surf), 100, 0.10, NOW)
    assert ex["call_wall"] == 6000, ex["call_wall"]
    assert ex["put_wall"] == 5880, ex["put_wall"]


@test
def max_pain_and_realised():
    rows = [{"K": 90.0, "call": False, "oi": 1000}, {"K": 100.0, "call": True, "oi": 10}, {"K": 110.0, "call": True, "oi": 1000},
            {"K": 100.0, "call": False, "oi": 10}]
    assert B.max_pain(rows) == 100.0
    rnd = random.Random(1)
    c = [100.0]
    for _ in range(300):
        c.append(c[-1] * math.exp(rnd.gauss(0, 0.01)))
    rv = B.realised(c, 63)
    assert 0.11 < rv < 0.21, rv


@test
def picks_near_expiries_and_monthlies():
    d0 = date(2026, 12, 17)
    exps = []
    for dd in range(0, 500):
        d = d0 + timedelta(days=dd)
        if d.weekday() == 4 or dd < 30:
            exps.append(int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp()))
    keep = B.pick_expiries(exps, NOW)
    days = [(e - NOW) / 86400 for e in keep]
    assert max(days) <= 400 and min(days) >= -0.6
    far = [datetime.fromtimestamp(e, tz=timezone.utc).date() for e in keep if (e - NOW) / 86400 > 45]
    assert far and all(d.weekday() == 4 and 15 <= d.day <= 21 for d in far)


@test
def cboe_files_parse():
    a = B.parse_cboe_csv("DATE,OPEN,HIGH,LOW,CLOSE\n01/02/1990,17.24,17.24,17.24,17.24\n01/03/1990,18.19,18.19,18.19,18.19\n")
    assert a == [("1990-01-02", 17.24), ("1990-01-03", 18.19)]
    b = B.parse_cboe_csv("DATE,SKEW\n1/2/1990,126.09\n1/3/1990,123.34\n")
    assert b[-1] == ("1990-01-03", 123.34)
    vx = B.parse_vx_settlements("Product,Symbol,Expiration Date,Price\nVX,VX/Z6,2026-12-16,24.58\nVX,VX52/Z6,2026-12-23,24.1\n"
                                "VX,VX/F7,2027-01-20,23.9\nVXM,VXM/F7,2027-01-20,23.9\n")
    assert [x[1] for x in vx] == ["VX/Z6", "VX/F7"]


@test
def weekend_row_leaves_the_realised_window():
    rows = [("11/%02d/2026" % d, p) for d, p in ((18, 7323.63), (19, 7175.83), (20, 6910.39), (23, 7237.17), (24, 7201.09), (25, 7182.78), (27, 7297.49), (30, 7344.73))]
    rows += [("12/%02d/2026" % d, p) for d, p in ((1, 7404.2), (2, 7401.26), (3, 7405.98), (4, 7297.07), (6, 7297.07), (7, 7222.54), (8, 7257.08), (9, 7258.07), (10, 7046.57), (11, 7066.17), (14, 6984.58), (15, 6893.46), (16, 6974.08), (17, 7196.6), (18, 7301.33), (21, 7349.16), (22, 7318.07))]
    ser = B.parse_cboe_csv("DATE,CLOSE\n" + "\n".join("%s,%s" % r for r in rows))
    assert "2026-12-06" not in dict(ser) and len(ser) == len(rows) - 1
    last = B.daily_record({}, ser)[-1]
    assert last["d"] == "2026-12-22" and round(last["rv"], 2) == 25.21          # was 19.94 with the Sunday row in
    stored = [["2026-12-22"] + [0] * 8 + [25.11, 0], ["2026-12-23"] + [0] * 8 + [19.94, 0]]
    assert B.restate_rv21(stored, ser + [("2026-12-23", 7340.0)]) == 2
    assert [r[9] for r in stored] == [28.63, 25.21]
    assert B.restate_rv21(stored, ser + [("2026-12-23", 7340.0)]) == 0


def record(n=9000, seed=5):
    rnd = random.Random(seed)
    d = date(1990, 1, 2)
    spx, vix, vix3m = [], [], []
    p, v = 350.0, 18.0
    while len(spx) < n:
        if d.weekday() < 5:
            v = max(9.0, min(80.0, v + rnd.gauss(0, 1.0) + 0.05 * (18 - v)))
            p *= math.exp(rnd.gauss(0.0003, v / 100 / math.sqrt(252)))
            iso = d.isoformat()
            spx.append((iso, p))
            vix.append((iso, v))
            if iso >= "2009-09-18":
                vix3m.append((iso, v * 0.9 + 2.0))
        d += timedelta(days=1)
    return spx, vix, vix3m


@test
def long_record_tests_and_grids():
    spx, vix, vix3m = record()
    rec = B.daily_record({"vix": vix, "vix3m": vix3m}, spx)
    assert rec[30]["rv"] is not None and rec[-1]["rvf"] is None and rec[-40]["rvf"] is not None
    for x in rec:
        x["vrp"] = x["vix"] - x["rv"] if x.get("rv") else None
    wk = B.weekly(rec, ["spx", "vix", "rv"])
    assert wk[0][0] < "1990-01-10" and len(wk) > 1500
    months = B.monthly_vrp(rec)
    assert months[0]["m"] == "1990-01" and months[1]["vrp"] is not None
    grid = B.year_grid(months, "vrp")
    assert grid[0]["y"] > grid[-1]["y"] and len(grid[0]["m"]) == 12
    t = B.forward_tests(rec)
    assert len(t["deciles"]) == 10 and t["deciles"][0]["hi"] <= t["deciles"][-1]["lo"]
    assert t["backwardation"] and t["contango"]
    assert t["deciles"][-1]["rvf"] > t["deciles"][0]["rvf"], "high VIX, higher realised after"
    row = B.index_row("S&P 500", "VIX", vix)
    assert row["since"] == "1990" and 0 <= row["pct"] <= 100 and row["yoy"] is not None


@test
def says_reads_plainly():
    u = {"spot": 6000.0, "gex": {"net": 4.2e9, "flip": 5900.0}}
    s = B.says("the S&P 500", u)
    assert "buy about $4.20bn" in s and "5900" in s and "-1.7%" in s
    u["gex"]["net"] = -8e8
    assert "sell about $0.80bn" in B.says("the S&P 500", u)


@test
def handler_end_to_end_with_stubs():
    """The whole Lambda on made-up chains and Cboe files, with S3 and the network stubbed."""
    try:
        import boto3  # noqa: F401
    except ImportError:                       # the stubbed S3 below needs no real client
        import types
        sys.modules["boto3"] = types.ModuleType("boto3")
        bc = types.ModuleType("botocore")
        bcc = types.ModuleType("botocore.config")
        bcc.Config = lambda **kw: None
        sys.modules["botocore"], sys.modules["botocore.config"] = bc, bcc
    import lambda_function as L
    store = {}

    class S3:
        def put_object(self, Bucket, Key, Body, **kw):
            store[Key] = Body

        def get_object(self, Bucket, Key):
            if Key not in store:
                raise KeyError(Key)
            import io
            return {"Body": io.BytesIO(store[Key])}
    L._s3 = S3()
    spx, vix, vix3m = record(n=9300)
    csv_of = {"VIX": vix, "VIX3M": vix3m, "SPX": spx, "SKEW": [(d, 120 + (v % 7)) for d, v in vix], "VVIX": [(d, v * 5) for d, v in vix3m]}

    def fake_http(url, timeout=40, opener=None, headers=None):
        if "fredgraph" in url:
            return b"DATE,DGS3MO\n2026-12-15,3.9\n"
        if "settlement" in url:
            return b"Product,Symbol,Expiration Date,Price\nVX,VX/F7,2027-01-20,22.1\nVX,VX/G7,2027-02-17,22.9\nVX,VX/H7,2027-03-17,23.4\n"
        for code, ser in csv_of.items():
            if "/%s_History.csv" % code in url:
                return ("DATE,CLOSE\n" + "\n".join("%s,%.2f" % (datetime.fromisoformat(d).strftime("%m/%d/%Y"), v) for d, v in ser)).encode()
        if "deribit" in url:
            raise RuntimeError("offline")
        raise RuntimeError("offline: " + url[:60])
    L.http = fake_http

    class FakeYahoo:
        def __init__(self, log):
            pass

        def start(self):
            return True

        def chain(self, sym, now_ts):
            S = 600.0 if sym == "SPY" else (6000.0 if sym == "^SPX" else 200.0)
            if sym not in ("SPY", "^SPX", "AAPL"):
                raise RuntimeError("429")
            ch = make_chain(S=S, n_exp=11)
            ch["time"] = NOW
            return ch

        def closes(self, sym, days=400):
            rnd = random.Random(len(sym))
            c = [100.0]
            for _ in range(300):
                c.append(c[-1] * math.exp(rnd.gauss(0, 0.012)))
            return c
    L.Yahoo = FakeYahoo
    out = L.lambda_handler({"now_ts": NOW})
    assert out["ok"] and out["status"] == "ok", out
    g = json.loads(store[L.GAMMA_DOC])
    assert g["order"][0] == "SP500" and g["order"][1] == "SPX" and "AAPL" in g["order"]
    sp = g["underlyings"][0]
    assert sp["combined"] and sp["gex"]["net"] == g["underlyings"][1]["gex"]["net"] + g["underlyings"][2]["gex"]["net"]
    assert all(not k.startswith("_") for u in g["underlyings"] for k in u)
    assert g["errors"].get("QQQ") and "AAPL" in g["sources"]["used"]
    v = json.loads(store[L.VOL_DOC])
    assert v["now"]["vix"] and v["indexes"][0]["sym"] == "VIX" and v["futures_read"]["shape"] == "CONTANGO"
    assert v["surfaces"][0]["key"] == "SP500" and v["years"][0]["y"] >= 2025 and v["tests"]["deciles"]
    h = json.loads(store[L.VOL_HIST])
    assert h["weekly"][0][0] < "1990-02-01" and h["fields"][-1] == "vix_yoy"
    gh = json.loads(store[L.GAMMA_HIST])
    assert gh["series"]["SP500"][0][0] == g["as_of"]
    # bank copy written for each chain, and a second run reads it back when Yahoo fails
    assert any(k.startswith(L.BANK) for k in store)

    class DeadYahoo(FakeYahoo):
        def start(self):
            return False
    L.Yahoo = DeadYahoo
    out2 = L.lambda_handler({"now_ts": NOW})
    assert out2["sources"].get("SPX") == "bank", out2["sources"]
    json.dumps(g, allow_nan=False)
    rt = L.uncompact(json.loads(json.dumps(L.compact({"spot": 1.0, "expiries": [(1, [{"K": 5.0, "call": True, "oi": 3.0, "bid": 0.0, "ask": 0.0,
                                                                                   "last": 1.25, "yiv": 0.3}])]}))))
    assert rt["expiries"][0][1][0]["last"] == 1.25
    assert "live_quotes_pct" in next(u for u in g["underlyings"] if u["key"] == "SPX")


if __name__ == "__main__":
    print("%d tests passed" % len(PASSED))
