"""check_families - compares every mapping of families.py with FRED's full history. main(fred, get, s3, bucket, keys, say) prints
one line a series: fred|file|key|scale|n|eq|corr|gap|raw|f0|f1|d0|d1|verdict. Run by ops 18025; read by build_map.py."""
import gzip
import json
import os
import re
import statistics as st
import sys
import tempfile
import time
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import families as FA
import match as M

O = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.%s?format=csvfile"
OECD = {"oecd:MONAGG": O % "STES,DSD_STES@DF_MONAGG,4.0/all", "oecd:IMTS": O % "TPS,DSD_IMTS@DF_IMTS,1.0/all", "oecd:REGUN": O % "TPS,DSD_OLAB@DF_OIALAB_INDIC,1.1/all", "oecd:LFS": O % "TPS,DSD_LFS@DF_IALFS_INDIC,1.0/all"}
BEA = {"bea_api:IIP": {"datasetname": "IIP", "TypeOfInvestment": "Net", "Component": "Pos", "Frequency": "QNSA", "Year": "ALL"},
       "bea_api:CA": {"datasetname": "ITA", "Indicator": "BalCurrAcct", "AreaOrCountry": "AllCountries", "Frequency": "QSA", "Year": "ALL"},
       "bea_api:KA": {"datasetname": "ITA", "Indicator": "BalCapAcct", "AreaOrCountry": "AllCountries", "Frequency": "QSA", "Year": "ALL"},
       "bea_api:KAN": {"datasetname": "ITA", "Indicator": "BalCapAcct", "AreaOrCountry": "AllCountries", "Frequency": "QNSA", "Year": "ALL"}}


def address(f):
    if f.startswith("wb:"):
        return M.WB % f[3:] + ("&source=32" if f.startswith("wb:GFDD") else "")
    return OECD.get(f) or M.WORLD.get(f) or M.FILES.get(f)


def narrow(url, keys):
    """the OECD answers a question for the wanted keys much faster than for the whole flow."""
    ks = [k.split(".") for k in keys]
    return url.rsplit("/", 1)[0] + "/" + ".".join("+".join(sorted({k[i] for k in ks})) for i in range(len(ks[0]))) + "?format=csvfile"


def bea_rows(get, q, key):
    d = json.loads(get("https://apps.bea.gov/api/data?" + urllib.parse.urlencode(dict(q, method="GetData", UserID=key, ResultFormat="JSON"))))["BEAAPI"]["Results"]
    return (d[0] if isinstance(d, list) else d)["Data"]


def side_by_side(f, d, k):
    d = M.R and [[a, b * 10.0 ** k] for a, b in d]
    y = dict(map(tuple, d))
    x = [(a, b, y[a]) for a, b in f if a in y]
    if len(x) < 5:
        return None
    a, b = [i[1] for i in x], [i[2] for i in x]
    dec = min(max([len(repr(v).split(".")[1]) if "." in repr(v) and "e" not in repr(v) and not repr(v).endswith(".0") else 0 for v in a[-40:]] + [0]), 6)
    eq = sum(1 for p, q in zip(a, b) if abs(p - q) <= max(0.5001 * 10.0 ** -dec, 2e-6 * abs(p)))
    sa, sb = st.pstdev(a[-240:]), st.pstdev(b[-240:])
    return {"n": len(x), "eq": eq, "corr": round(st.correlation(a[-240:], b[-240:]), 5) if sa and sb else 0.0, "raw": round(st.median(abs(p - q) for p, q in zip(a[-240:], b[-240:])) / (sa or 1), 4),
            "f0": f[0][0], "f1": f[-1][0], "d0": d[0][0], "d1": d[-1][0]}


def main(fred, skip, get, s3, bucket, bea_key, say):
    want, t0 = {}, time.time()
    for sid in fred:
        t = FA.target(sid)
        if t and sid not in skip and len(fred[sid]) >= 5:
            want.setdefault(t[0], []).append((sid, t[1], t[2]))
    tmp = tempfile.mkdtemp()
    for f, rows in sorted(want.items()):
        keys, p = {k for _, k, _ in rows}, os.path.join(tmp, "f")
        got = {}
        try:
            if f.startswith("lib:"):
                for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="data/library/x/%s/s/" % f[4:]):
                    for o in pg.get("Contents", []):
                        d = json.loads(gzip.decompress(s3.get_object(Bucket=bucket, Key=o["Key"])["Body"].read()))
                        shard = "%s#%s" % (f, o["Key"].rsplit("/", 1)[1].split(".")[0])
                        got.update({k: (shard, [x for x in d[k]["o"] if x[1] is not None]) for k in keys if k in d})
            else:
                if f.startswith("bea_api"):
                    raw = json.dumps(bea_rows(get, BEA[f], bea_key)).encode()
                elif f == "kcfed:lmci":
                    u = "https://www.kansascityfed.org/data-and-trends/labor-market-conditions-indicators/"
                    raw = get(urllib.parse.urljoin(u, re.search(r'href="([^"]*lmcicharts[^"]*\.xlsx)"', get(u).decode("utf-8", "replace")).group(1)))
                else:
                    raw = get(narrow(address(f), keys) if f.startswith("oecd:") and f != "oecd:CPI" else address(f))
                kind = "bea_api" if f.startswith("bea_api") else "book" if f.startswith("kcfed") else "worldbank" if f.startswith("wb") else "sdmx"
                got = {k: (f, o) for k, o in M.R.READERS[kind](raw, wanted=keys)}
            say("- %s: %d of %d keys, %d s" % (f, len(got), len(keys), time.time() - t0))
        except Exception as e:  # noqa: BLE001
            say("- %s: %s" % (f, str(e).replace(bea_key or "\0", "[key]")[:200]))
        for sid, k, sc in sorted(rows):
            if k not in got:
                say("missing|%s|%s|%s" % (sid, f, k))
                continue
            c = side_by_side(fred[sid], got[k][1], sc)
            if c:
                say("|".join(map(str, (sid, got[k][0], k, sc, c["n"], c["eq"], c["corr"], c["raw"], c["f0"], c["f1"], c["d0"], c["d1"], FA.verdict(c)))))
        time.sleep(1.5)
