#!/usr/bin/env python3
"""ops 15736 - READ-ONLY: official series JustHodl already keeps one by one (Bank of England, Brazil's and Switzerland's central banks, China's money tables,
US agencies ...) against the watchlist rows still blank: same country, a value equal to TradingView's, printed for review."""
import gzip
import json
import pathlib
import re
import sys
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
HOME = {"boe": "GB", "bcb": "BR", "snb": "CH", "china-money": "CN", "hk-data": "HK", "korea-trade": "KR", "cl-datos": "CL", "banxico": "MX", "peru-copper": "PE", "taiwan-moea": "TW",
        "census-us": "US", "bea": "US", "fed-board": "US", "tic": "US", "regionalfed": "US", "nyfed": "US", "dol": "US", "chicagofed": "US", "clevelandfed": "US", "atlantafed": "US", "nyfed-research": "US", "occ": "US", "rents-housing": "US"}


def looks(obs, fr):
    n = [o[1] for o in obs if isinstance(o[1], (int, float))]
    lag = {"M": 12, "Q": 4, "A": 1}.get(str(fr)[:1].upper())
    for back in (1, 2, 3):
        i = len(n) - back
        if i < 0:
            return
        yield "level", back, n[i]
        if i >= 1 and n[i - 1]:
            yield "mom", back, (n[i] / n[i - 1] - 1) * 100
        if lag and i >= lag and n[i - lag]:
            yield "yoy", back, (n[i] / n[i - lag] - 1) * 100
        if i >= 1:
            yield "chg", back, n[i] - n[i - 1]


def same(v, t, big):
    if not v or not t:
        return 0
    if big:
        return next((s for s in (1, 1e3, 1e6, 1e8, 1e9, 1e12) if abs(v * s - t) <= abs(t) * 4e-4), 0)
    d = len(str(t).split(".")[1]) if "." in str(t) and not str(t).endswith(".0") else 0
    return 1 if round(v, d) == round(t, d) else 0


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=24))
    J = json.loads((ROOT / "aws/ops/STAGED/ops_15736_rows.json").read_text())
    word = {r[0]: next((re.compile(w, re.I) for s, w in J["words"] if re.search(s, r[0][2:])), None) for r in J["rows"]}

    def get(k):
        b = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report("ops_15736_library_against_blank_rows") as r:
        hits = {}
        for p, cc in HOME.items():
            rows = [x for x in J["rows"] if x[0][:2] == cc]
            keys = [o["Key"] for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix="data/library/x/%s/s/" % p) for o in pg.get("Contents", [])]
            n = 0

            def one(k):
                out = []
                for sid, s in get(k).items():
                    if not s.get("o") or str(s["o"][-1][0]) < "2026":
                        continue
                    L = list(looks(s["o"][-15:], s.get("f")))
                    for tk, nm, t in rows:
                        big = abs(t) >= 1000
                        for how, back, v in L:
                            if big and how != "level" and not tk.endswith(("UC", "NFP", "CF")):
                                continue
                            m = same(v, t, big)
                            if m:
                                fit = bool(word[tk] and word[tk].search(s.get("n") or ""))
                                if fit or big:
                                    out.append((tk, (not fit, back, how != "level", "%s x%g lib:%s/%s | %s | %s %s" % (how, m, p, sid, (s.get("n") or "")[:120], round(v, 4), s["o"][-back][0]))))
                                break
                return out
            with ThreadPoolExecutor(16) as ex:
                for out in ex.map(one, keys):
                    for tk, h in out:
                        n += 1
                        hits.setdefault(tk, []).append(h)
            r.log("%s: %d files, %d hits" % (p, len(keys), n))
        names = {x[0]: x for x in J["rows"]}
        for tk, h in sorted(hits.items()):
            r.log("%s | %s | %s" % tuple(names[tk]))
            for x in sorted(h, key=lambda a: a[:3])[:4]:
                r.log("   %s back %d %s" % ("??" if x[0] else "ok", x[1], x[3]))
        # the Bundesbank's list of flows, and which bank balance sheet series equal Germany's two blank rows (assets 12,101.1 bn; loans 2,016.8 bn)
        import urllib.request
        H = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl personal research; statistics reader)", "Accept": "*/*", "Accept-Language": "en"}

        def web(u, cap=150_000_000):
            try:
                return urllib.request.urlopen(urllib.request.Request(u, headers=H), timeout=90).read(cap).decode("utf-8", "replace")
            except Exception as e:  # noqa: BLE001
                return "ERR %s" % e
        x = web("https://api.statistiken.bundesbank.de/rest/metadata/dataflow/BBK")
        fl = re.findall(r'Dataflow[^>]*? id="(\w+)".*?</\w*:?Dataflow>', x, re.S)
        r.log("flows %d %s" % (len(fl), " ".join(fl)[:1500] or x[:300]))
        for f in ("BBBK1", "BBBK2", "BBBS1", "BBMMB", "BBBZ1", "BBBU1", "BBBM1", "BBBI1"):
            x = web("https://api.statistiken.bundesbank.de/rest/data/%s?lastNObservations=3" % f)
            S = re.findall(r"<generic:Series>.*?</generic:Series>", x, re.S)
            n = 0
            for s in S:
                a = dict(re.findall(r'<generic:Value id="(\w+)" value="([^"]*)"', s))
                for v in re.findall(r'ObsValue value="([^"]*)"', s):
                    try:
                        v = float(v)
                    except ValueError:
                        continue
                    if any(abs(v * m - q) < q * 3e-5 for q in (12101.1, 2016.8) for m in (1, 1e-3, 1e-6)) and n < 6:
                        n += 1
                        r.log("  %s %s | %s | %s" % (f, a.get("BBK_ID"), a.get("BBK_TITLE_ENG") or a.get("BBK_TITLE"), v))
            r.log("%s %d series %s" % (f, len(S), "" if S else x[:120]))
        r.ok("done: %d rows with a candidate" % len(hits))


if __name__ == "__main__":
    main()
