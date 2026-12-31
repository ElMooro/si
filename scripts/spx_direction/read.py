"""read - where the direction gauges come from: documents JustHodl already writes, FRED (with its archive of first prints), the closes the
chart reads, and three free public files (Federal Reserve Board, San Francisco Fed, Philadelphia Fed). Each source is asked once a run.
It reads, and writes under one prefix. It starts no engine and asks no paid service."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import csv
import gzip
import io
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "market_ai"), os.path.join(os.path.dirname(HERE), "khalid_ind")]

PUB = ("data/sp500-direction.json", "data/sp500-direction/")
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (compatible; daily data reader)"
FREE = {"ebp": "https://www.federalreserve.gov/econres/notes/feds-notes/ebp_csv.csv",
        "gsw": "https://www.federalreserve.gov/data/yield-curve-tables/feds200628.csv",
        "news": "https://www.frbsf.org/wp-content/uploads/news_sentiment_data.xlsx",
        "ads": "https://www.philadelphiafed.org/-/media/FRBP/Assets/Surveys-And-Data/ads/ADS_Index_Most_Current_Vintage.xlsx"}


def http(url, timeout=120, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout) as h:
                b = h.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except urllib.error.HTTPError as ex:
            last = ex
            if ex.code in (400, 401, 403, 404, 410):                     # a refusal is an answer: never asked again by another way
                break
        except Exception as ex:  # noqa: BLE001
            last = ex
        time.sleep(4 * (k + 1))
    raise last


def sheet(b, cols="ABCDEF"):
    """the largest sheet of an Excel file as rows of text, without a library."""
    z, ss = zipfile.ZipFile(io.BytesIO(b)), []
    if "xl/sharedStrings.xml" in z.namelist():
        ss = ["".join(re.findall(r"<t[^>]*>([^<]*)</t>", x)) for x in re.findall(r"<si>(.*?)</si>", z.read("xl/sharedStrings.xml").decode(), re.S)]
    n = max((x for x in z.namelist() if re.match(r"xl/worksheets/sheet\d+\.xml", x)), key=lambda x: z.getinfo(x).file_size)
    out = []
    for row in re.findall(r"<row[^>]*>(.*?)</row>", z.read(n).decode(), re.S):
        r = {}
        for ref, at, v in re.findall(r'<c r="([A-Z]+)\d+"([^>]*)>(?:<f>.*?</f>)?<v>([^<]*)</v>', row, re.S):
            r[ref] = ss[int(v)] if 't="s"' in at else v
        out.append([r.get(c) for c in cols])
    return out


def curve(text):
    """the Fed Board's fitted Treasury curve: [day, six numbers] since 1985."""
    t = text.splitlines()
    i = next(i for i, x in enumerate(t) if x.startswith("Date"))
    c = next(csv.reader([t[i]]))
    w = [c.index(x) for x in ("Date", "BETA0", "BETA1", "BETA2", "BETA3", "TAU1", "TAU2")]
    n = lambda x: float(x) if x not in ("", "NA") else None              # noqa: E731
    return [[r[w[0]]] + [n(r[j]) for j in w[1:]] for r in csv.reader(t[i + 1:]) if r and r[0] >= "1985"]


class Sources:
    def __init__(self):
        import store
        self.st, self.kept, self.key, self.today = store, {}, None, int(time.time() // 86400)

    def _once(self, k, how):
        if k not in self.kept:
            try:
                self.kept[k] = how()
            except Exception as ex:  # noqa: BLE001
                self.kept[k] = ex
        if isinstance(self.kept[k], Exception):
            raise self.kept[k]
        return self.kept[k]

    def _fred(self, sid, **more):
        import sources
        self.key = self.key or sources.fred_key()
        return [o for o in sources.fred(sid, self.key, **more) if o["value"] != "."]

    def fred(self, sid):
        return self._once(("f", sid), lambda: [(o["date"], float(o["value"])) for o in self._fred(sid, observation_start="1950-01-01")])

    def vint(self, sid):
        return self._once(("v", sid), lambda: [(o["date"], o["realtime_start"], o["realtime_end"], float(o["value"])) for o in
                                              self._fred(sid, realtime_start="1990-01-01", realtime_end="9999-12-31", observation_start="1988-01-01")])

    def px(self, s):
        def go():
            d = json.loads(http(PROXY + "/yf-ohlc?symbol=" + urllib.parse.quote(s) + "&range=max&interval=1d"))
            out = []
            for x in d.get("bars") or []:
                t, c = x.get("time"), x.get("close")
                if t is not None and c:
                    out.append((t[:10] if isinstance(t, str) else int(t // 86400), float(c)))
            import gauges
            return [(gauges.dn(t) if isinstance(t, str) else t, c) for t, c in out]
        return self._once(("p", s), go)

    def doc(self, k):
        def go():
            d = self.st.get(k)
            if not d:
                raise ValueError("no document " + k)
            return d
        return self._once(("d", k), go)

    def free(self, k):
        def go():
            b = http(FREE[k], 240)
            return curve(b.decode("latin-1")) if k == "gsw" else sheet(b) if FREE[k].endswith("xlsx") else b.decode("utf-8", "replace")
        return self._once(("x", k), go)

    def warm(self, fred, vint, px, free):
        """the slow ones side by side; whatever fails is met again, and named, by the gauge that needs it."""
        def one(j):
            try:
                getattr(self, j[0])(j[1])
            except Exception:  # noqa: BLE001
                pass
        with ThreadPoolExecutor(3) as a, ThreadPoolExecutor(3) as b, ThreadPoolExecutor(4) as c:
            r = [a.map(one, [("fred", s) for s in fred] + [("vint", s) for s in vint]), b.map(one, [("px", s) for s in px]), c.map(one, [("free", s) for s in free])]
            for x in r:
                list(x)

    # ---- the store
    def put(self, key, doc):
        assert key == PUB[0] or (key.startswith(PUB[1]) and re.fullmatch(r"[a-z0-9]+\.json", key[len(PUB[1]):])), "may not write " + key
        self.st.s3().put_object(Bucket=self.st.BUCKET, Key=key, Body=gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6),
                                ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=600")
