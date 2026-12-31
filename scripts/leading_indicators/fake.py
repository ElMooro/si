"""Made-up documents (no real figure in them) for the page's pictures and tests: python3 fake.py <folder>"""
import gzip
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import numpy as np  # noqa: E402
import build as B  # noqa: E402
import core as C  # noqa: E402
import read as RD  # noqa: E402
import tickers as T  # noqa: E402

NOW = "2026-12-31"
RNG = np.random.default_rng(11)
G = C.Grid(NOW[:7])


def wave(scale=1.0, start="1960-01", end="2026-11", base=100.0, drift=0.0):
    a, b = G.i(start), G.i(end)
    n = b - a + 1
    k = np.hanning(25)
    v = np.convolve(RNG.normal(size=n + 24), k / k.sum() * 5, "valid")
    return {G.m[a + i]: round(float((base + scale * x) * np.exp(drift * i)), 4) for i, x in enumerate(v)}


class Fake:
    def offices(self, now, bank):
        act = ("pe", "cl", "py", "eu_gdp_y", "eu_gdp_q")
        o = {k: (lambda k=k: wave(1.5, "2000-01", "2026-10", 3.0)) for k in act}
        o.update({k: (lambda k=k: wave(1.5, "1982-01", "2026-10", 100.0, .001)) for k in ("tw", "jp", "my", "za", "no", "fi", "jp_tools", "sg")})
        o.update({"eu_esi": lambda: wave(6, "1985-01", "2026-12"), "eu_ind": lambda: wave(6, "1985-01", "2026-12", -5)})
        return o

    def fred(self, sid):
        if sid == "USREC":
            on = ("1970-01", "1970-11"), ("1974-01", "1975-03"), ("1981-08", "1982-11"), ("1990-08", "1991-03"), ("2001-04", "2001-11"), ("2008-01", "2009-06"), ("2020-03", "2020-04")
            return [(m + "-01", float(any(a <= m <= b for a, b in on))) for m in G.m]
        w = wave(3, "1968-01", "2026-11", 0.0 if "FRB" in sid or sid in ("NFCICREDIT", "GS10") else 100.0)
        return [(m + "-01", v) for m, v in w.items()]

    def px(self, s):
        import datetime
        d, out, v = datetime.date(1955, 1, 3), [], 100.0
        while d.isoformat() < NOW:
            if d.weekday() < 5:
                v *= float(np.exp(RNG.normal(.0003, .0095)))
                out.append((d.isoformat(), round(v, 2)))
            d += datetime.timedelta(1)
        return out


def documents():
    ar = {a: wave(1.0, "1965-01") for a in T.AREAS + ["G20", "G7"]}
    RD.oecd_now = lambda: {"cli": ar, "bci": {a: wave(.9, "1975-01") for a in ("USA", "CHN", "G20", "EA20")}, "cci": {}}
    first = {"e": {}}
    for e in G.m[G.i("1999-06"):]:
        first["e"][e] = {}
        for a in T.AREAS:
            s, i = ar[a], C.mi(e) - 1
            if s.get(C.mm(i)) and s.get(C.mm(i - 12)):
                first["e"][e][a] = [round(s[C.mm(i)] - s[C.mm(i - 3)] + float(RNG.normal(0, .15)), 3), round(s[C.mm(i)] - s[C.mm(i - 12)], 3), 1, s[C.mm(i)]]
    own = {"ECONOMICS:USMPMI": {"m": "2026-12", "q": 1.1, "y": 5.2, "u": "points"}}
    doc, hist, bad = B.make(Fake(), NOW, {}, first, print, own)
    return {"data/leading-indicators.json": doc, "data/leading-indicators/h.json": hist}, bad


if __name__ == "__main__":
    D, bad = documents()
    print("missing", bad)
    for k, d in D.items():
        p = os.path.join(sys.argv[1], k)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w") as f:
            json.dump(d, f, separators=(",", ":"), allow_nan=False)
    if len(sys.argv) > 2:                                                       # one packed file for the page's test
        with gzip.GzipFile(sys.argv[2], "wb", mtime=0) as f:
            f.write(json.dumps(D, separators=(",", ":"), allow_nan=False).encode())
