#!/usr/bin/env python3
"""ops 16412 - Taiwan's government yield curve (read only).
  The Taipei Exchange's own open data service (the machine-readable door it offers under Taiwan's Open Government
  Data License): which bond tables it has and what each holds. Its website files are not touched: its terms keep
  automated reading to means it has agreed to.
  Then what the system already holds for Taiwan."""
from pathlib import Path
import gzip
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (compatible; data reader)", "Accept": "application/json"}
API = "https://www.tpex.org.tw/openapi/"


def get(u):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=60) as x:
            return x.status, x.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]
    except Exception as e:
        return 0, repr(e).encode()[:300]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    B = "justhodl-dashboard-live"

    def load(k):
        b = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report("ops_16412_taiwan_curve_probe") as r:
        code, raw = get(API + "swagger.json")
        r.log("swagger: %s, %d bytes" % (code, len(raw)))
        paths = []
        try:
            sw = json.loads(raw.decode("utf-8-sig"))
            r.log("info: " + json.dumps(sw.get("info"), ensure_ascii=False)[:600])
            for p, v in sw["paths"].items():
                g = v.get("get") or {}
                t = "%s %s %s" % (p, g.get("tags"), g.get("summary"))
                if any(w in t.lower() for w in ("bond", "債", "yield", "殖利", "curve", "gov")):
                    paths.append(p)
                    r.log(t + " params=%s" % [x.get("name") for x in g.get("parameters") or []])
        except Exception as e:
            r.log("swagger unreadable: %r %s" % (e, raw[:200]))
        for p in paths:
            time.sleep(1.5)
            code, raw = get(API + "v1" + (p if p.startswith("/") else "/" + p))
            try:
                d = json.loads(raw.decode("utf-8-sig"))
                r.log("%s -> %s rows=%d first=%s" % (p, code, len(d), json.dumps(d[:2], ensure_ascii=False)[:700]))
            except Exception:
                r.log("%s -> %s %s" % (p, code, raw[:160]))
        # the central bank's open data: every Treasury auction, with its tenor and average yield
        code, raw = get("https://www.cbc.gov.tw/public/data/OpenData/" + urllib.parse.quote("國庫局/債券科/Bond-Auction-Results.csv"))
        t = ""
        for e in ("utf-8-sig", "cp950"):
            try:
                t = raw.decode(e)
                break
            except UnicodeDecodeError:
                pass
        L = [x for x in t.splitlines() if x.strip()]
        r.log("auctions: %s, %d lines" % (code, len(L)))
        for x in L[:4] + L[-3:]:
            r.log("  " + x[:300])
        # the yields in his watchlists: how each is served now
        import re
        ids = sorted(set(re.findall(r'"(TVC:[A-Z]{2}\d\d(?:Y|MY))"', (ROOT / "jh-watchlist-names.js").read_text())))
        al = load("data/warm/free-lanes/alias-map.json").get("map") or {}
        lines = []
        for i in ids:
            e = al.get(i)
            b = None
            try:
                h = s3.head_object(Bucket=B, Key="data/warm/tv-bars/" + i.replace(":", "__") + ".json.gz")
                b = str(h["LastModified"])[:10]
            except Exception:
                pass
            lines.append("%s alias=%s tvbars=%s" % (i, (e or {}).get("target") or (e or {}).get("kind"), b))
        r.log("yield rows in the lists: %d\n%s" % (len(ids), "\n".join(lines)))
        for slug in ("ns-taiwan", "ns-taiwan-stats"):
            try:
                d = load("data/warm/natstats/%s/series.json.gz" % slug)
                S = d.get("series") or d
                r.log("%s keys=%s n=%d" % (slug, list(d)[:8], len(S)))
                it = S.items() if isinstance(S, dict) else [(x.get("id"), x) for x in S]
                for k, x in it:
                    n = str(x.get("title") or x.get("name") or x.get("n") or "")
                    if any(w in (n + str(k)).lower() for w in ("bond", "yield", "公債", "repo rate", "bill rate")):
                        o = x.get("obs") or x.get("points") or x.get("p") or x.get("o") or []
                        r.log("  %s | %s | %d %s .. %s" % (k, n, len(o), o[:1], o[-2:]))
            except Exception as e:
                r.log("%s: %r" % (slug, e))
        pg = s3.get_paginator("list_objects_v2")
        for pre in ("data/warm/official-yields/tw", "data/warm/official-yields/", "data/series-cache/official-yields"):
            ks = [o["Key"] for z in pg.paginate(Bucket=B, Prefix=pre, PaginationConfig={"MaxItems": 3000}) for o in z.get("Contents") or []]
            r.log("%s: %d keys, tw: %s" % (pre, len(ks), [k for k in ks if "tw" in k.lower()][:20] or ks[:5]))
        try:
            w = load("data/world-curves.json")
            c = [x for x in w.get("curves") or [] if "TW" in json.dumps(x)[:80]]
            r.log("world curves keys %s taiwan %s" % (list(w), json.dumps(c)[:900]))
        except Exception as e:
            r.log(repr(e))


main()
