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
WEEKLY = {"WALCL": 2, "WTREGEN": 2, "WRESBAL": 2, "ICSA": 5, "TOTBKCR": 9, "BUSLOANS": 9, "MORTGAGE30US": 1, "DRTSCILM": 45}


def needed():
    return sorted({i for ids, _, _, _ in A.ATOMS.values() for i in ids})


def load(log=print):
    """-> ({id: Series}, [what could not be read])"""
    import series as Q
    import sources as Z
    out, notes = {}, []

    def make(sid, pts, lag=0):
        s = Q.Series(sid, "", "", "", pts, lag)
        if len(s.t) >= (100 if sid == "fred:DRTSCILM" else 300):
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
