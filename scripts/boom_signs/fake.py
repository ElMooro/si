"""Made-up documents in the shape run.py writes, to draw the page and test the whole run without any real figure:  python3 fake.py <folder>"""
import json
import os
import sys
import warnings

sys.path[:0] = [os.path.dirname(os.path.abspath(__file__))]
import numpy as np  # noqa: E402

import inputs as I  # noqa: E402
import metals as Q  # noqa: E402
import panel as P  # noqa: E402
import run  # noqa: E402
import signs as G  # noqa: E402
import stocks as Z  # noqa: E402
import store as S  # noqa: E402
from industries import HIRE, MAP  # noqa: E402

PANEL = ("sales_yoy", "sales_yoy_2q", "inv_yoy", "capex_yoy", "assets_yoy", "recv_yoy", "rnd_yoy", "gross_margin_chg", "op_margin_chg", "capex_to_sales_chg", "sales_mid", "breadth_faster", "breadth_growing", "shares_mid",
         "inv_minus_sales_mid", "sales_yield", "breadth_profit")


def main(folder, log=print):
    warnings.filterwarnings("ignore")
    rng = np.random.default_rng(1)
    inds, ms, long = sorted(MAP) + ["Biotechnology", "Asset Management"], P.months_between("1997-12", "2026-12"), P.months_between("1960-01", "2026-12")
    n, J = len(ms), len(inds)

    def rw():
        g = np.convolve(rng.normal(0, .01, len(long)), np.ones(8) / 3, "same")
        return {m: round(float(v), 4) for m, v in zip(long, 100 * np.exp(np.cumsum(g)))}
    D = {k + ":" + c: rw() for d in MAP.values() for c in d["ip"] for k in ("ip", "cap", "utl")}
    D.update({"m3:" + c + p: rw() for d in MAP.values() for c in d["m3"] for p in I.M3_PARTS})
    D.update({"d:" + k: rw() if k not in G.RATE else {m: float(v) for m, v in zip(long, rng.normal(5, 12, len(long)))} for k in I.SERIES})
    for k in ["ppi:" + x for x in I.PPI] + ["ces:" + x for x in set(HIRE.values())] + [k for v in G.NAMES.values() for k in v] + list(G.METALS.values()) + ["ip:" + x for x in Q.OUT.values()]:
        D.setdefault(k, rw())
    for x in ("Gold", "Silver", "Platinum", "Nickel", "Zinc", "Lead", "Tin", "Urea", "DAP", "Cocoa", "Barley"):
        D["pink:" + x] = rw()
    for m in Q.METAL.values():
        for k in ("ip", "utl"):
            D.setdefault(k + ":" + m[2], rw())
        for p in I.M3_PARTS if m[3] else ():
            D.setdefault("m3:" + m[3] + p, rw())
    codes = sorted({c + "0" * (6 - len(c)) for d in MAP.values() for c in d["bea"]})
    use = {c: {e: float(rng.integers(1, 99)) for e in codes} for c in codes + list(G.METALS)}
    use["T008"] = {c: 9000. for c in codes}
    b = {"months": np.array(ms), "inds": np.array(inds), "sp": rng.normal(.008, .04, n), "ret": rng.normal(.008, .07, (n, J)), "firms": np.full((n, J), 9.), "mcap": np.full((n, J), 9000.), "part": np.array(.9), "day": np.array("2026-12-29")}
    b.update({k: rng.normal(0, .1, (n, J)) for k in PANEL})
    m = 900
    z = {"months": b["months"], "inds": b["inds"], "sp": b["sp"], "g": rng.integers(0, 40, m), "R": rng.normal(.01, .1, (m, n)), "M": np.exp(rng.normal(8, 1, (m, n))), "V": np.full((m, n), 1e8), "X": rng.normal(0, .2, (m, n, 12)),
         "buyers": rng.integers(0, 2, (m, n)), "sellers": rng.integers(0, 2, (m, n)), "names": np.array(["FAKE%d" % i for i in range(m)]), "title": np.array(["Made-up company %d" % i for i in range(m)])}
    S.kept = lambda k: json.dumps(D).encode() if k == "phys.json" else b""
    I.bea_use = lambda body, sheet="2012": (use, {})
    P.load, Z.load = (lambda: b), (lambda: z)
    P.main = Z.main = I.main = lambda log=print: None

    def put(key, doc):
        path = os.path.join(folder, key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        s = json.dumps(doc, separators=(",", ":"), allow_nan=False)
        with open(path, "w") as f:
            f.write(s)
        return len(s)
    run.publish = put
    return run.main(log)


if __name__ == "__main__":
    d, r = main(sys.argv[1])
    assert len(d["industries"]) > 100 and len(d["metals"]) == 13 and len(d["stocks"]["best"]) == 25 and r["signs"] and len(d["series"]) > 30, "the made-up run is not whole"
    print("made up", len(d["industries"]), "industries")
