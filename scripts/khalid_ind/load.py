"""load - today's readings for the indicators, through the market AI's own readers (scripts/market_ai, read only), and the store.
Nothing here can start an engine or place an order: it reads, and writes under two prefixes."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "market_ai")]
import atoms as A  # noqa: E402

PUB, PRIV = ("data/khalid-indicators.json", "data/khalid-indicators/"), "khalid-ind/"
WEEKLY = {"WALCL": 2, "WTREGEN": 2, "WRESBAL": 2, "ICSA": 5, "TOTBKCR": 9, "BUSLOANS": 9, "MORTGAGE30US": 1, "DRTSCILM": 45,
          # a month's figure stands on its first day and is out some weeks after its end; a quarter's about ten weeks after
          "IRLTLT01DEM156N": 48, "IR3TIB01DEM156N": 48, "IRLTLT01JPM156N": 48, "IRLTLT01ITM156N": 48, "UNRATE": 40, "BOGZ1FL663067003Q": 165, "CP": 175, "DRALACBS": 145, "CSUSHPINSA": 92, "SWPT": 2, "WLCFLPCL": 2, "WMTSECL1": 2, "WRMFNS": 9, "DPSACBW027SBOG": 10,
          "DEXMXUS": 7, "DEXBZUS": 7, "DEXSFUS": 7, "DEXINUS": 7}
FEW = {"fred:DRTSCILM", "fred:BOGZ1FL663067003Q", "fred:CP", "fred:DRALACBS"}            # a reading a quarter


def needed():
    return sorted({i for ids, _, _, _ in A.ATOMS.values() for i in ids})


def own(what):
    """long daily or weekly histories JustHodl keeps itself -> [(day known, value)], each as it stood on its day."""
    import brain as B
    import series as Q
    import store as S
    import numpy as np
    if what == "cape":
        return [(Q.dn(d) + 35, v) for d, v in B.own_file("cape") if d >= "1960"]
    if what in ("above200", "highs"):
        d = S.get("data/sp500-breadth.json")
        i = {k: d["cols"].index(k) for k in d["cols"]}
        if what == "above200":
            return [(Q.dn(r[i["day"]]), 100.0 * r[i["a200"]] / r[i["n200"]]) for r in d["rows"] if r[i["n200"]]]
        z = [(Q.dn(r[i["day"]]), (r[i["nh"]] - r[i["nl"]]) / max(r[i["n"]], 1) * 100) for r in d["rows"][252:]]
        return [(z[k][0], float(np.mean([v for _, v in z[k - 9:k + 1]]))) for k in range(9, len(z))]
    if what in ("fails", "repogap"):
        x = S.get("data/repo-lab/history.json")["series"]["ft" if what == "fails" else "gap"]
        t = np.cumsum([x["d0"]] + x["gap"])
        z = [(int(a), float(v)) for a, v in zip(t, x["v"]) if v is not None]
        if what == "fails":
            return [(a + 9, max(v, .1)) for a, v in z]
        return [(z[k][0] + 1, float(np.mean([v for _, v in z[k - 4:k + 1]]))) for k in range(4, len(z))]
    if what in ("lead", "fail", "sell", "split"):                          # the crowd of all US stocks, counted each evening by crowd.py
        import crowd as W
        return [(Q.dn(d), v) for d, v in W.series(private(PRIV + "crowd.json"), what)]
    d = S.get("data/auction-lab/history.json")                    # every Treasury auction since 1979, each scored against the twelve before it
    c, bill = d["cols"], {i for i, b in enumerate(d["buckets"]) if "Week" in b or "Day" in b or b == "Other"}
    k, w = ("s", 91) if what == "auction" else ("zs", 63)
    z = sorted((Q.dn(a), float(v)) for a, b, v in zip(c["d"], c["b"], c[k]) if v is not None and b not in bill)
    t, v = np.array([a for a, _ in z]), np.array([b for _, b in z])
    out = []
    for a in np.unique(t):
        m = (t > a - w) & (t <= a)
        if m.sum() >= 4:
            out.append((int(a), float(v[m].mean())))
    return out


def load(log=print):
    """-> ({id: Series}, [what could not be read])"""
    import series as Q
    import sources as Z
    out, notes = {}, []

    def make(sid, pts, lag=0):
        s = Q.Series(sid, "", "", "", pts, lag)
        if len(s.t) >= (100 if sid in FEW else 300):
            out[sid] = s
        else:
            notes.append("%s: %d readings" % (sid, len(s.t)))
    key, want = Z.fred_key(), needed()
    fred = sorted({i.split(":")[1] for i in want if i.startswith("fred:") and i.count(":") == 1} | {"DTB3", "DCPF3M", "WTREGEN", "RRPONTSYD"})
    vint = sorted({tuple(i.split(":")[1:]) for i in want if i.startswith("fred:") and i.count(":") == 2})
    row = {a[0]: a for a in Z.ASSETS}
    jobs = [(("f", s), lambda s=s: Z.both(s, key)[0]) for s in fred]
    jobs += [(("v", s), lambda s=s: [(o["date"], o["realtime_start"], o["realtime_end"], float(o["value"])) for o in
                                    Z.fred(s, key, realtime_start="1994-01-01", realtime_end="9999-12-31", observation_start="1992-01-01") if o["value"] != "."])
             for s in sorted({v[0] for v in vint})]
    other = [(("ice", i.split(":")[1]), lambda s=i.split(":")[1]: Z.warehouse(s)) for i in want if i.startswith("ice:")]
    other += [(("jh", i[3:]), lambda s=i[3:]: own(s)) for i in want if i.startswith("jh:")]
    need = {row[i[3:]][3:5] for i in want if i.startswith("px:")} | {row[i[3:]][5] for i in want if i.startswith("px:") and row[i[3:]][5] and row[i[3:]][5][0] != "ust"}
    other += [(("bank",) + tuple(n), lambda n=n: Z.bank(*n)) for n in sorted(need)]

    def one(job):
        try:
            return job[0], job[1]()
        except Exception as ex:  # noqa: BLE001
            return job[0], type(ex).__name__
    with ThreadPoolExecutor(3) as a, ThreadPoolExecutor(10) as b:
        got = dict(list(a.map(one, jobs)) + list(b.map(one, other)))
    for k in list(got):
        if isinstance(got[k], str) or not got[k]:
            notes.append("%s: %s" % ("/".join(k), got[k] or "nothing"))
            got[k] = []
    F = {s: got[("f", s)] for s in fred}
    for s, p in F.items():
        if p:
            make("fred:" + s, p, WEEKLY.get(s, 1))
    for s, m in vint:
        p = got[("v", s)]
        if p:
            n = int(m[:-1])
            make("fred:%s:%s" % (s, m), Q.vintage_growth(p, n, s not in ("UNRATE", "UMCSENT", "TCU")), 1)
    for k, p in got.items():
        if k[0] == "ice" and p:
            make("ice:" + k[1], p, 1)
        elif k[0] == "jh" and p:
            make("jh:" + k[1], p)
    if F.get("DCPF3M") and F.get("DTB3"):
        y = dict(F["DTB3"])
        make("gap:cp_bill", [(d, v - y[d]) for d, v in F["DCPF3M"] if d in y], 1)
    for i in want:
        if i.startswith("px:"):
            r = row[i[3:]]
            p, old = Z.clean(got[("bank", r[3], r[4])]), r[5]
            if old:
                o = Z.ust(F[old[1]], Z.DUR[old[1]]) if old[0] == "ust" and F.get(old[1]) else got.get(("bank",) + tuple(old)) or []
                p = Z.splice(p, Z.clean(o))
            make(i, Z.clean(p))
    A.extras(out, make)
    log("%d readings, missing: %s" % (len(out), notes))
    return out, notes


# ---- the store ----------------------------------------------------------------------------------------------------------------
def allowed(key, bucket):
    import store as S
    return (bucket == S.BUCKET and (key == PUB[0] or key.startswith(PUB[1]))) or (bucket == S.PRIVATE and key.startswith(PRIV))


def put(key, doc, private=False, max_age=300):
    import store as S
    b = S.PRIVATE if private else S.BUCKET
    assert allowed(key, b), "the indicators may not write " + key
    S.s3().put_object(Bucket=b, Key=key, Body=gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6),
                      ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=%d" % max_age)


def private(key):
    """the private file, or {} only when it does not exist yet. Any other trouble stops the run: a lost ledger would forget tries."""
    import store as S
    try:
        return json.loads(S.raw(key, S.PRIVATE))
    except Exception as ex:  # noqa: BLE001
        if "NoSuchKey" in str(ex) or "404" in str(ex):
            return {}
        raise
