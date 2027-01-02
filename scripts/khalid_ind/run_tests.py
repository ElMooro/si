#!/usr/bin/env python3
"""the indicators' own tests: run before every build, on made-up numbers only."""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "market_ai")]
import numpy as np  # noqa: E402
import atoms as A  # noqa: E402
import gauges as G  # noqa: E402
import propose as X  # noqa: E402
import trial as T  # noqa: E402
import series as Q  # noqa: E402
import build as B  # noqa: E402
import load as L  # noqa: E402


def market(n=8200, seed=5):
    rng = np.random.default_rng(seed)
    d = np.array([x for x in range(8000, 8000 + n * 2) if (x + 3) % 7 < 5][:n])
    S = {}
    for i, s in enumerate(L.needed()):
        w = np.cumsum(rng.normal(0, .01, n))
        price = s.startswith("px:") or s.startswith("fred:DEX") or s.startswith("fred:W") or "ICSA" in s or "RRP" in s or "TOTBK" in s
        S[s] = Q.Series(s, "", "", "", list(zip(d.tolist(), (100 * np.exp(w) if price else 4 + 3 * w).tolist())), 0)
    return S, d


def test_formulas():
    ids = set()
    for g in G.ALL:
        assert g["id"] not in ids and g["kind"] in G.ASK and all(A.good(p) for p in g["parts"]), g["id"]
        ids.add(g["id"])
        assert all(A.words(p) for p in g["parts"]) and 2 <= len(g["parts"]) + (g["id"] in ("pastop", "leadersbreak", "outfail", "sellingside", "splitmarket")) <= 5
    assert not A.good({"x": "spx-y2", "op": "level", "want": 1}) and not A.good({"x": "spx", "op": "level", "want": 1}) and not A.good({"x": "os", "op": "level", "want": 1})
    assert set(B.SHORT) == set(A.ATOMS)
    assert A.words({"x": "copper/gold", "op": "pct", "n": 126, "want": -1}) == "copper against gold, falling over 6 months"


def test_no_look_ahead():
    S, d = market()
    whole = A.Desk(S, d)
    cut = 6000
    part = A.Desk({k: Q.Series(k, "", "", "", [(int(t), float(v)) for t, v in zip(s.t, s.v) if t <= d[cut]], 0) for k, s in S.items()}, d[:cut + 1])
    for g in G.ALL:
        a, b = A.blend(whole, g)[0][:cut + 1], A.blend(part, g)[0]
        assert np.array_equal(np.isfinite(a), np.isfinite(b)) and np.allclose(a[np.isfinite(a)], b[np.isfinite(b)]), g["id"] + " saw the future"
        v = a[np.isfinite(a)]
        assert v.min() >= 0 and v.max() <= 100


def bars(n=3200, seed=3):
    """one made-up stock with trends, quiet and loud days, and the index beside it"""
    r = np.random.default_rng(seed)
    shock = np.zeros(n)
    for i in range(700, n, 420):                 # a fast rise and a fall that takes most of it back in three days
        shock[i:i + 60], shock[i + 62:i + 65] = .007, -.11
    wave = shock + np.sin(np.arange(n) / r.uniform(60, 220) + r.uniform(0, 6)) * .004
    c = 40 * np.exp(np.cumsum(r.normal(.0002, .018, n) + wave))
    o = np.append(c[0], c[:-1]) * np.exp(r.normal(0, .004, n))
    P = {"o": o, "c": c, "a": c, "h": np.maximum(o, c) * (1 + r.exponential(.004, n)), "l": np.minimum(o, c) * (1 - r.exponential(.004, n))}
    P["d"] = c * np.round(1e6 * np.exp(r.normal(0, .55, n)))
    return P, 100 * np.exp(np.cumsum(r.normal(.0003, .009, n) + wave * .5))


def test_lessons():
    """the signs of the videos: nothing later is used, the chart's own code finds the same ones, and a made-up case of each kind fires"""
    import json
    import shutil
    import subprocess
    import lessons as LS
    import tape as TP
    seen, packs = {k: 0 for k in LS.SIGNS}, []
    for q in range(14):
        P, px = bars(seed=q)
        M, B = LS.market(px), TP.base(P)
        S, n = LS.signs(B, M), len(px)
        cut = 2000 + 50 * q
        T2 = LS.signs(TP.base({k: v[:cut] for k, v in P.items()}), LS.market(px[:cut]))
        ok = (np.arange(n) >= 260) & ~B["bad"]
        for k, v in S.items():
            assert list(v[v < cut]) == list(T2[k]), k + " saw the future"
            seen[k] += len(v)
        full, part = LS.crowd(B, ok), LS.crowd(TP.base({k: v[:cut] for k, v in P.items()}), ok[:cut])
        for k in LS.CROWD:
            assert np.array_equal(full[k][0][:cut], part[k][0]) and np.array_equal(full[k][1][:cut], part[k][1]), k
        flag = [int(a) + 2 * int(b) + 4 * int(c) for a, b, c in zip(M["up"], M["high"], M["low"])]
        packs.append({"bars": [[float(P[k][i]) for k in "ohlc"] + [float(P["d"][i] / P["c"][i])] for i in range(n)], "flag": flag, "want": {k: [int(i) for i in v if ok[i]] for k, v in S.items()}})
    assert all(seen[k] for k in LS.SIGNS ), seen
    assert set(LS.SIGNS) == set(S) and {b for _, b in LS.FAILED} == {"accumulation", "start", "distribution", "top", "end"}
    if shutil.which("node"):                     # the chart draws these by itself: both must say the same
        js = os.path.join(os.path.dirname(os.path.dirname(HERE)), "jh-chart-khalid-lessons.js")
        code = "const T=require(process.argv[1]);let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{console.log(JSON.stringify(JSON.parse(s).map(p=>T.signs(p.bars.map((b,i)=>({time:i*86400,open:b[0],high:b[1],low:b[2],close:b[3],volume:b[4]})),d=>p.flag[d],()=>2026))))})"
        got = json.loads(subprocess.run(["node", "-e", code, js], input=json.dumps(packs), capture_output=True, text=True, check=True).stdout)
        for g, p in zip(got, packs):
            assert g == p["want"], [k for k in g if g[k] != p["want"][k]]


def test_groups():
    import groups as GR
    import crowd as W
    r = np.random.default_rng(4)
    g, v = r.integers(-1, 24, 500), r.normal(0, .3, 500)
    v[:9] = np.nan
    a, (gs, pl) = GR.grade(g, v, 24)
    for q in range(24):
        m = (g == q) & np.isfinite(v)
        assert (m.sum() >= GR.LEAST) == np.isfinite(a[2][q])
        if m.sum() >= GR.LEAST:                      # the two lines the chart draws by must give the same answer as the places here
            assert ((v[m] >= a[3][q]) == (pl[m] >= .7)).all() and ((v[m] <= a[4][q]) == (pl[m] <= .3)).all() and (gs[m] == a[2][q]).all()
    assert GR.leads(gs, pl).any() and GR.trails(gs, pl).any() and not (GR.leads(gs, pl) & GR.trails(gs, pl)).any() and not np.isfinite(gs[g < 0]).any()
    six = [("T%d" % i, float(v[i]) if np.isfinite(v[i]) else 0.1, 1e7) for i in range(500)]
    nm = {"T%d" % i: (True, "Group %d" % g[i] if g[i] >= 0 else "", "Name %d" % i) for i in range(500)}
    held = {"groups": ["Group %d" % i for i in range(23)], "days": ["2026-12-24", "2026-12-29"], "rows": [[[9, 1.0, 50, 2.0, -2.0]] * 23] * 2}
    doc, per = W.groups(held, six, nm, ["2026-12-29", "2026-12-30"], np.linspace(100, 110, 300), {"x": 1}, True)
    assert held["days"] == ["2026-12-24", "2026-12-30"] and "Group 23" in held["groups"] and [z["rank"] for z in doc["groups"]] == list(range(1, len(doc["groups"]) + 1)) and doc["groups"][0]["s"] == 100
    f = per[doc["groups"][0]["id"]]
    assert len(f["d"]) == len(f["s"]) == len(f["hi"]) and f["s"][-1] == 100 and set(doc["by"]["T20"]) and len(doc["of"].split()) == len(doc["by"])
    h = {"days": ["d%d" % i for i in range(40)], "hi": [[30] * 40, [1000] * 40], "lo": [[10] * 40, [1000] * 40]}
    z = W.series(h, "split")
    assert len(z) == 31 and abs(z[-1][1] - 1) < 1e-9


def test_share_count():
    import tape as TP
    d = np.arange(6)
    c = TP.one_share_count(d, np.array([10., 10, 10, 10, 5, 5]), np.array([10., 10, 10, 10, 5, 5]), 3, [("d4", 2.0)], ["d%d" % i for i in range(6)])
    assert list(c) == [5.0] * 6                                  # two for one on the fifth day: the days before it halve
    assert TP.faults(np.array([10., 10, 30, 10, 10, 10, 10, 10, 10, 10, 10, 10]))[:8].all()


def test_past_tops():
    import tools as TT
    v = np.concatenate([np.linspace(50, 100, 600), np.linspace(100, 60, 200), np.linspace(60, 130, 600), np.linspace(130, 115, 60), np.linspace(115, 160, 500), np.linspace(160, 100, 200)])
    assert [k for k, _ in TT.tops(v)] == [600, 1960] and abs(TT.tops(v)[0][1] + .4) < 1e-9          # the 12% dip is no big top
    a = TT.likeness(v)
    assert np.isnan(a[:600 + TT.YEAR]).all() and np.nanmin(a) >= 0 and np.nanmax(a) <= 100.0001
    b = TT.likeness(v[:1500])
    assert np.allclose(a[:1500][np.isfinite(b)], b[np.isfinite(b)]) and np.array_equal(np.isfinite(a[:1500]), np.isfinite(b))
    f = TT.tops_file(np.arange(len(v)) + 9000, v, lambda n: Q.ds(n))
    assert len(f["tops"]) == 1 and f["tops"][0]["v"][TT.YEAR] == 100 and len(f["tops"][0]["v"]) == 505 and len(f["now"]) == 760
    S, d = market()
    rows = TT.levels(A.Desk(S, d), int(d[5000]), int(d[600]))
    assert rows and all(r["on"] == ((r["now"] > r["level"]) if r["side"] > 0 else (r["now"] < r["level"])) for r in rows)


def test_moves_with():
    import tools as TT
    rng = np.random.default_rng(5)
    n = 52 * 30
    a = rng.normal(size=n)
    follow, blind = a + rng.normal(0, .5, n), rng.normal(size=n)
    r = TT.link(a, follow)
    assert np.isnan(r[:51]).all() and (r[51:] > .7).all() and abs(np.nanmean(TT.link(a, blind))) < .15
    k = 700
    assert abs(r[k] - np.corrcoef(a[k - 51:k + 1], follow[k - 51:k + 1])[0, 1]) < 1e-9      # the last 52 weeks and nothing later
    turn = np.where(np.arange(n) >= 1000, -1, 1) * a + rng.normal(0, .3, n)
    q = TT.link(a, turn)
    assert TT.broken(q, 999) == 0 and TT.broken(q, 1052) == 1 and TT.broken(q, n - 1) == 0      # after some years the new way is the usual one
    week = np.arange(n) * 7 + Q.dn("1996-01-05")
    s = TT.links({"gold": a, "spx": follow, "dxy": blind}, week, Q.dn("2011-01-01"), Q.dn("1996-01-01"))
    assert all(s[h]["n"] > 10 and s[h]["same"] >= .85 * s[h]["n"] for h in ("early", "late")), s      # chance alone gives a false link of .3 now and then
    d = np.arange(Q.dn("2020-01-01"), Q.dn("2020-03-01"))
    d = d[(d + 3) % 7 < 5]
    w = d[TT.weekly(d)]
    assert ((w + 3) % 7 == 4)[:-1].all() and w[-1] == d[-1]


def test_takes_a_fall():
    import tools as TT
    v = np.array([100., 105, 94, 90, 100, 106, 100, 107, 95])
    assert TT.falls(v) == ([(1, 3, 5)], (7, 8)) and TT.falls(v[:8]) == ([(1, 3, 5)], None)      # a dip of less than a tenth is no fall
    rng = np.random.default_rng(3)
    m = rng.normal(0, .01, 700)
    s, a = np.exp(np.cumsum(m)), np.exp(np.cumsum(1.5 * m))
    assert abs(TT.pull(a, s, 699) - 1.5) < 1e-9 and np.isnan(TT.pull(a, s, 200))
    b = a.copy()
    b[600:] *= 3                                    # nothing after the day is seen
    assert TT.pull(b, s, 599) == TT.pull(a, s, 599)
    assert abs(TT.guess([1., 3., np.nan, 2.], 1.) - 1.5) < 1e-9 and np.isnan(TT.guess([1.], 1.)) and np.isnan(TT.guess([1., 2.], np.nan))


def test_trial():
    px = np.array([100., 99, 98, 94, 97, 100, 101, 102, 103, 104])
    y = T.outcome(px, {"of": "spx", "what": "fall5", "n": 3, "dir": 1})
    assert y[0] == 1 and y[4] == 0 and np.isnan(y[-3:]).all()
    assert abs(T.outcome(px, {"of": "spx", "what": "up", "n": 3, "dir": 1})[1] - (97 / 99 - 1) * 100) < 1e-9
    g, k = np.arange(100.), np.arange(100) >= 50
    assert T.order(g, k * 1.0, True) == 100 and T.order(-g, k * 1.0, True) == 0
    assert T.bar([.001, .5, .6, None]) == .001 and T.bar([.04] + [None] * 30) == 0
    ok = {"order": 60, "p": .01}
    assert T.verdict({"early": ok, "late": ok}, .01) == "edge" and T.verdict({"early": ok, "late": ok}, 0) == "held"
    assert T.verdict({"early": {"order": 40, "p": .9}, "late": ok}, .01) == "none" and T.verdict({"early": ok, "late": None}, .01) == "short"
    assert T.verdict({"early": ok, "late": dict(ok, high=28.5, usual=29.5)}, .01) == "none" and T.verdict({"early": ok, "late": dict(ok, high=40, usual=29.5)}, .01) == "edge"


def test_luck_is_fair():
    """gauges with nothing to say must seldom beat luck."""
    rng, hits = np.random.default_rng(11), 0
    y = (np.convolve(rng.normal(size=4300), np.ones(60), "same") > 6) * 1.0
    for _ in range(60):
        x = np.convolve(rng.normal(size=4300), np.ones(120), "same")
        hits += T.luck(x, y, True, T.order(x, y, True), 12)[0] <= .05
    assert hits <= 9, hits


def test_genes():
    p = X.parts_of("(pct(dxy,3) > 5) & (pct(oil,3) < -20)")
    assert [A.key(q) for q in p] == ["dxy|pct|63|+1", "oil|pct|63|-1"]
    assert [A.key(q) for q in X.parts_of("(yoy(cpi) > 3) & (from_hi(spx, 12) < -10)")] == ["spx|off_high|252|-1", "cpi|level||+1"]
    k = lambda e: [A.key(q) for q in X.parts_of(e)]
    assert k("pct((walcl - tga - rrp*1000), 6) < -5") == ["netliq|pct|126|-1"] and k("chg(yoy(cpi), 6) > 0") == ["cpi|chg|126|+1"]
    assert k("(rank(hy, 60) >= 90) & (pct((1/jpy), 6) > 7)") == ["hy|level||+1", "jpy|pct|126|-1"] and k("rank(yoy(m2), 60) <= 10") == ["m2|level||-1"] and k("rank(gold, 60) >= 90") == ["gold|vs_avg|504|+1"]
    assert k("chg((btp - bund), 6) > 0.5") == ["btp-bund|chg|126|+1"] and k("pct((1/mxn), 3) < -5") == ["mxn|pct|63|+1"] and k("yoy(moneyfunds) > 10") == ["hideout|pct|252|+1"]
    g = X.genes([{"expr": "pct(dxy,3) > 5", "target": "spx_dd12", "dir": -1, "key": "a", "n": 4}, {"expr": "pct(dxy,3) < -5", "target": "spx_dd6", "dir": -1, "key": "b", "n": 1}])
    assert list(g["fall"]) == ["dxy|pct|63|+1"] and g["fall"]["dxy|pct|63|+1"]["w"] == 1.0 and g["dip"]
    assert X.genes([{"expr": "__import__('os')", "target": "spx_dd12", "dir": -1}])["fall"] == {}


def test_breeding_sees_no_later_day():
    S, d = market()
    desk = A.Desk(S, d)
    import brain
    pool = list(X.genes([dict(r, n=1) for r in brain.RL.RULES2])["fall"].values())
    split = int(d[5000])
    b = X.Breeder(desk, X.CLAIMS["fall"], pool, int(d[600]), split, 3)
    assert d[b.k].max() < split - 126 and all(len(y) == len(b.k) for y in b.ys)
    out = b.breed(20, 3)
    assert out and all(2 <= len(c) - 1 <= 4 for c in out) and all(A.good(p) for p in b.recipe(out[0])["parts"])


def test_every_video_once():
    """many pages, a video that moves while they are read, doubts that come later: each is read once, and never as his own words."""
    import lens as Z
    import reader as R
    import shelf
    vids = ["v%03d" % i for i in range(230)]
    say = lambda v: "vix is at a record and that is a warning sign of trouble for %s. " % v  # noqa: E731
    note = lambda v: {"id": "yt-%s-1" % v, "video": v, "about": {"title": "T " + v}, "doubt": [], "text": "T %s\nVideo by X. What the video says, not Khalid\u2019s own words.\n\n%s" % (v, say(v) * 3)}  # noqa: E731
    order, calls = list(vids), []

    def get(at):
        calls.append(at)
        a = int(at)
        d = {"notes": [note(v) for v in order[a:a + 60]], "videos": len(order), "next": str(a + 60) if a + 60 < len(order) else None}
        if len(calls) == 1:
            order.append(order.pop(3))                          # its check came in: it goes to the end, the others move up by one
        return d
    notes, total, whole = shelf.pages(get)
    assert whole and total == 230 and len(notes) == 230 and len(calls) > 4
    assert shelf.pages(lambda at: {"notes": [], "videos": 2, "next": None})[2] is False
    long = " ".join("word%d" % i for i in range(3000)) + ". The vix at a record is a warning. " + "More words follow here. " * 200
    n = {"id": "yt-a-1", "about": {"title": "T"}, "text": "T\nVideo by X.\n\n" + long, "doubt": []}
    a = Z.video_rows([("yt-a-1", shelf.body(n))], R.pieces)
    assert a and a[0][1] == "video" and all("Video by" not in p for _, p in a[0][2]) and len(a[0][2]) < len(R.pieces(long))
    b = Z.video_rows([("yt-a-1", shelf.body(dict(n, doubt=["word7 word8 word9"])))], R.pieces)
    assert a[0][3] == b[0][3]                                      # a doubt in a piece that isn't this lens's changes nothing
    c = Z.video_rows([("yt-b-1", shelf.body(dict(n, text="T\nVideo by X.\n\n" + say("x") * 60, doubt=[])))], R.pieces)[0]
    todo, had = Z.left(c, ["old", [], "video", {c[2][0][0]: ["vix record = warning"]}])
    assert len(todo) == len(c[2]) - 1 and len(had) == 1
    own = ("n1", "note", [("k", "p")], "f1")
    st = {"notes": {"n1": ["f1", ["vix high = bottom"], "note"], "gone": ["x", [], "note"], "yt-q-1": ["y", ["vix record = warning"], "video", {}]}}
    d = Z.merged([own], {"whole": False}, st, [])
    assert set(d["notes"]) == {"n1", "yt-q-1"} and d["signs"] == [("vix high = bottom", 1)] and d["signs_videos"] == [("vix record = warning", 1)] and d["read"] == 1
    assert set(Z.merged([own], {"whole": True}, st, [])["notes"]) == {"n1"}
    assert [m[1] for m in Z.waiting([c, own], {})] == ["note", "video"]


def test_tweaks():
    """a tweak is picked on the early years only, is seldom let in when it has nothing to give, and is let in when it truly helps."""
    import tune as U
    rng = np.random.default_rng(4)
    S, d = market()
    desk = A.Desk(S, d)
    c = {"of": "spx", "what": "up", "n": 63, "dir": 1}
    start, split = int(d[600]), int(d[4400])
    slow = np.convolve(rng.normal(size=len(d) + 300), np.ones(300), "valid")[:len(d)]
    slow = (slow - slow.mean()) / slow.std()
    px = 100 * np.exp(np.cumsum(np.append(0, slow[:-1]) * .002 + rng.normal(0, .004, len(d))))
    raw = desk.raw
    desk.raw = lambda x: px if x == "spx" else raw(x)
    noisy = A.place(slow + rng.normal(0, 3, len(d)))                       # it sees the truth through daily noise: averaging must help
    g = {"how": "avg", "parts": [{"x": "dxy", "op": "pct", "n": 63, "want": 1}, {"x": "baa", "op": "level", "want": 1}]}
    r = U.decide(desk, dict(g, of="rise"), noisy, [c], start, split)
    assert r["way"] in ("s10", "s21") and r["better"] and r["late"]["gain"] > 3 and r["late"]["p"] < .05 and r["tried"] == 4, r
    v = U.make(desk, g, noisy, "s21")
    assert np.allclose(v[:5001][np.isfinite(v[:5001])], U.make(desk, g, noisy[:5001], "s21")[np.isfinite(v[:5001])])      # nothing later is seen
    made = {w: U.make(desk, dict(g, of=1), noisy, w) for w in U.ways(dict(g, of=1))}
    cut = np.where(d < split, 1.0, rng.random(len(d)))                       # other later years, the same pick
    desk.raw = lambda x: px * cut
    assert U.pick(noisy, made, desk.raw, d, [c], start, split)[0] == r["way"]
    desk.raw = raw
    assert set(U.ways(g)) == {"s10", "s21", "k21", "k63", "fast", "slow", "all"} and U.parts_for("slow", g["parts"])[0]["n"] == 126 and "n" not in U.parts_for("slow", g["parts"])[1]
    inn = 0
    for k in range(12):                                                    # gauges that know nothing
        z = A.place(np.convolve(rng.normal(size=len(d) + 80), np.ones(81), "valid")[:len(d)])
        inn += bool(U.decide(desk, dict(g, of=1), z, [c], start, split).get("better"))
    assert inn <= 3, inn


def test_store_and_words():
    import store as S
    assert L.allowed("data/khalid-indicators/three.json", S.BUCKET) and not L.allowed("data/market-ai.json", S.BUCKET)
    assert L.allowed(L.PRIV + "state.json", S.PRIVATE) and not L.allowed(L.PRIV + "state.json", S.BUCKET)
    assert B.ask_words(X.CLAIMS["fall"]) == "the S&P 500 falls 10% or more within 6 months"


def test_whole_run():
    """a whole night on made-up numbers, twice: the ledger only grows, a recipe is never tried twice, and nothing is written."""
    import json
    S, d = market()
    kept = {}
    L.load, L.private = lambda log=print: (dict(S), []), lambda k: kept
    B.rules = lambda log: ([dict(r, n=1) for r in __import__("brain").RL.RULES2], {"reviewed": 446, "found": 0, "notes": 0})
    a, fa = B.main(["dry"])
    n = len(kept["tries"])
    b, _ = B.main(["dry"])
    assert len(kept["tuned"]) > 20 and a["tried"]["tweaks"] <= b["tried"]["tweaks"] and "tweaks" in a["tried"]
    for i in a["items"]:
        if i.get("tweak"):
            assert i["first"]["today"] and i["id"] + "-first" in fa and len(i["first"]["records"]) == len(i["records"]) and "claim" not in json.dumps(i["first"])
    assert any(i.get("tweak") for i in a["items"]), "the made-up night should have let one in"
    assert 1 <= n <= len(kept["tries"]) <= n + 7 and len({t["key"] for t in kept["tries"]}) == len(kept["tries"])
    assert b["tried"]["questions"] >= a["tried"]["questions"] and {i["id"] for i in a["items"]} >= {g["id"] for g in G.G}
    f = fa["three"]
    assert len(f["gap"]) == len(f["v"]) and f["d0"] >= Q.dn(T.START)
    import json
    json.dumps(a, allow_nan=False), json.dumps(fa, allow_nan=False), json.dumps(kept, allow_nan=False)


if __name__ == "__main__":
    for n, f in list(globals().items()):
        if n.startswith("test_"):
            f()
            print("ok", n, flush=True)
