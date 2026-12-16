#!/usr/bin/env python3
"""ops 8701 - read-only probe for the ICE BofA heat map (ice-bofa-indices.html): first / last date, count and rhythm of all 192 lines.

Khalid, 2026-12-16: "I think i have an engine for Securities held outright which have all the different securities held
outright data. If so add a heatmap to it and add it to bloomberg go". Before the engine is written: what the site's resolver
serves for every level line of the desk (first / last date, count, rhythm), and whether the long record (bought outright,
1914 to 2018) joins today's H.4.1 lines where both print, so the heat map can reach 1996 and earlier.
"""
from pathlib import Path
import json, statistics, sys, time, urllib.parse, urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8701_bofa_heat_probe"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
LEVELS = ['BAMLC0A0CM', 'BAMLC0A1CAAA', 'BAMLC0A2CAA', 'BAMLC0A3CA', 'BAMLC0A4CBBB', 'BAMLH0A0HYM2', 'BAMLH0A1HYBB', 'BAMLH0A2HYB', 'BAMLH0A3HYC', 'BAMLHE00EHYIOAS', 'BAMLC0A0CMEY', 'BAMLC0A1CAAAEY', 'BAMLC0A2CAAEY', 'BAMLC0A3CAEY', 'BAMLC0A4CBBBEY', 'BAMLH0A0HYM2EY', 'BAMLH0A1HYBBEY', 'BAMLH0A2HYBEY', 'BAMLH0A3HYCEY', 'BAMLHE00EHYIEY', 'BAMLC0A0CMSYTW', 'BAMLC0A1CAAASYTW', 'BAMLC0A2CAASYTW', 'BAMLC0A3CASYTW', 'BAMLC0A4CBBBSYTW', 'BAMLH0A0HYM2SYTW', 'BAMLH0A1HYBBSYTW', 'BAMLH0A2HYBSYTW', 'BAMLH0A3HYCSYTW', 'BAMLHE00EHYISYTW', 'BAMLCC0A0CMTRIV', 'BAMLCC0A1AAATRIV', 'BAMLCC0A2AATRIV', 'BAMLCC0A3ATRIV', 'BAMLCC0A4BBBTRIV', 'BAMLHYH0A0HYM2TRIV', 'BAMLHYH0A1BBTRIV', 'BAMLHYH0A2BTRIV', 'BAMLHYH0A3CMTRIV', 'BAMLHE00EHYITRIV', 'BAMLC1A0C13Y', 'BAMLC2A0C35Y', 'BAMLC3A0C57Y', 'BAMLC4A0C710Y', 'BAMLC7A0C1015Y', 'BAMLC8A0C15PY', 'BAMLC1A0C13YEY', 'BAMLC2A0C35YEY', 'BAMLC3A0C57YEY', 'BAMLC4A0C710YEY', 'BAMLC7A0C1015YEY', 'BAMLC8A0C15PYEY', 'BAMLC1A0C13YSYTW', 'BAMLC2A0C35YSYTW', 'BAMLC3A0C57YSYTW', 'BAMLC4A0C710YSYTW', 'BAMLC7A0C1015YSYTW', 'BAMLC8A0C15PYSYTW', 'BAMLCC1A013YTRIV', 'BAMLCC2A035YTRIV', 'BAMLCC3A057YTRIV', 'BAMLCC4A0710YTRIV', 'BAMLCC7A01015YTRIV', 'BAMLCC8A015PYTRIV', 'BAMLEMCBPIOAS', 'BAMLEM1BRRAAA2ACRPIOAS', 'BAMLEM2BRRBBBCRPIOAS', 'BAMLEM3BRRBBCRPIOAS', 'BAMLEM4BRRBLCRPIOAS', 'BAMLEM5BCOCRPIOAS', 'BAMLEMIBHGCRPIOAS', 'BAMLEMHBHYCRPIOAS', 'BAMLEMRACRPIASIAOAS', 'BAMLEMRECRPIEMEAOAS', 'BAMLEMRLCRPILAOAS', 'BAMLEMEBCRPIEOAS', 'BAMLEMUBCRPIUSOAS', 'BAMLEMFSFCRPIOAS', 'BAMLEMNSNFCRPIOAS', 'BAMLEMPBPUBSICRPIOAS', 'BAMLEMPTPRVICRPIOAS', 'BAMLEMCBPIEY', 'BAMLEM1BRRAAA2ACRPIEY', 'BAMLEM2BRRBBBCRPIEY', 'BAMLEM3BRRBBCRPIEY', 'BAMLEM4BRRBLCRPIEY', 'BAMLEM5BCOCRPIEY', 'BAMLEMIBHGCRPIEY', 'BAMLEMHBHYCRPIEY', 'BAMLEMRACRPIASIAEY', 'BAMLEMRECRPIEMEAEY', 'BAMLEMRLCRPILAEY', 'BAMLEMEBCRPIEEY', 'BAMLEMUBCRPIUSEY', 'BAMLEMFSFCRPIEY', 'BAMLEMNSNFCRPIEY', 'BAMLEMPBPUBSICRPIEY', 'BAMLEMPTPRVICRPIEY', 'BAMLEMCBPISYTW', 'BAMLEM1BRRAAA2ACRPISYTW', 'BAMLEM2BRRBBBCRPISYTW', 'BAMLEM3BRRBBCRPISYTW', 'BAMLEM4BRRBLCRPISYTW', 'BAMLEM5BCOCRPISYTW', 'BAMLEMIBHGCRPISYTW', 'BAMLEMHBHYCRPISYTW', 'BAMLEMRACRPIASIASYTW', 'BAMLEMRECRPIEMEASYTW', 'BAMLEMRLCRPILASYTW', 'BAMLEMEBCRPIESYTW', 'BAMLEMUBCRPIUSSYTW', 'BAMLEMFSFCRPISYTW', 'BAMLEMNSNFCRPISYTW', 'BAMLEMPBPUBSICRPISYTW', 'BAMLEMPTPRVICRPISYTW', 'BAMLEMCBPITRIV', 'BAMLEM1BRRAAA2ACRPITRIV', 'BAMLEM2BRRBBBCRPITRIV', 'BAMLEM3BRRBBCRPITRIV', 'BAMLEM4BRRBLCRPITRIV', 'BAMLEM5BCOCRPITRIV', 'BAMLEMIBHGCRPITRIV', 'BAMLEMHBHYCRPITRIV', 'BAMLEMRACRPIASIATRIV', 'BAMLEMRECRPIEMEATRIV', 'BAMLEMRLCRPILATRIV', 'BAMLEMEBCRPIETRIV', 'BAMLEMUBCRPIUSTRIV', 'BAMLEMFSFCRPITRIV', 'BAMLEMNSNFCRPITRIV', 'BAMLEMPBPUBSICRPITRIV', 'BAMLEMPTPRVICRPITRIV', 'BAMLEMCLLCRPIUSOAS', 'BAMLEM1RAAA2ALCRPIUSOAS', 'BAMLEM2RBBBLCRPIUSOAS', 'BAMLEM3RBBLCRPIUSOAS', 'BAMLEM4RBLLCRPIUSOAS', 'BAMLEMXOCOLCRPIUSOAS', 'BAMLEMHGHGLCRPIUSOAS', 'BAMLEMHYHYLCRPIUSOAS', 'BAMLEMALLCRPIASIAUSOAS', 'BAMLEMELLCRPIEMEAUSOAS', 'BAMLEMLLLCRPILAUSOAS', 'BAMLEMFLFLCRPIUSOAS', 'BAMLEMNFNFLCRPIUSOAS', 'BAMLEMPUPUBSLCRPIUSOAS', 'BAMLEMPVPRIVSLCRPIUSOAS', 'BAMLEMCLLCRPIUSEY', 'BAMLEM1RAAA2ALCRPIUSEY', 'BAMLEM2RBBBLCRPIUSEY', 'BAMLEM3RBBLCRPIUSEY', 'BAMLEM4RBLLCRPIUSEY', 'BAMLEMXOCOLCRPIUSEY', 'BAMLEMHGHGLCRPIUSEY', 'BAMLEMHYHYLCRPIUSEY', 'BAMLEMALLCRPIASIAUSEY', 'BAMLEMELLCRPIEMEAUSEY', 'BAMLEMLLLCRPILAUSEY', 'BAMLEMFLFLCRPIUSEY', 'BAMLEMNFNFLCRPIUSEY', 'BAMLEMPUPUBSLCRPIUSEY', 'BAMLEMPVPRIVSLCRPIUSEY', 'BAMLEMCLLCRPIUSSYTW', 'BAMLEM1RAAA2ALCRPIUSSYTW', 'BAMLEM2RBBBLCRPIUSSYTW', 'BAMLEM3RBBLCRPIUSSYTW', 'BAMLEM4RBLLCRPIUSSYTW', 'BAMLEMXOCOLCRPIUSSYTW', 'BAMLEMHGHGLCRPIUSSYTW', 'BAMLEMHYHYLCRPIUSSYTW', 'BAMLEMALLCRPIASIAUSSYTW', 'BAMLEMELLCRPIEMEAUSSYTW', 'BAMLEMLLLCRPILAUSSYTW', 'BAMLEMFLFLCRPIUSSYTW', 'BAMLEMNFNFLCRPIUSSYTW', 'BAMLEMPUPUBSLCRPIUSSYTW', 'BAMLEMPVPRIVSLCRPIUSSYTW', 'BAMLEMCLLCRPIUSTRIV', 'BAMLEM1RAAA2ALCRPIUSTRIV', 'BAMLEM2RBBBLCRPIUSTRIV', 'BAMLEM3RBBLCRPIUSTRIV', 'BAMLEM4RBLLCRPIUSTRIV', 'BAMLEMXOCOLCRPIUSTRIV', 'BAMLEMHGHGLCRPIUSTRIV', 'BAMLEMHYHYLCRPIUSTRIV', 'BAMLEMALLCRPIASIAUSTRIV', 'BAMLEMELLCRPIEMEAUSTRIV', 'BAMLEMLLLCRPILAUSTRIV', 'BAMLEMFLFLCRPIUSTRIV', 'BAMLEMNFNFLCRPIUSTRIV', 'BAMLEMPUPUBSLCRPIUSTRIV', 'BAMLEMPVPRIVSLCRPIUSTRIV']
PAIRS = []


def get(sid):
    url = RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid)
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops/8701"})
    d = json.loads(urllib.request.urlopen(req, timeout=60).read())
    rows = []
    for x in d.get("obs") or []:
        try:
            rows.append((str(x[0])[:10], float(x[1])))
        except Exception:
            pass
    return sorted(rows), {k: v for k, v in d.items() if k != "obs"}


def main():
    from ops_report import report
    got = {}
    with report(NAME) as r:
        r.heading("ops 8701 - ICE BofA heat map probe")
        r.section("every line the resolver serves")
        for sid in LEVELS:
            try:
                rows, meta = get(sid)
                got[sid] = dict(rows)
                if not rows:
                    r.log("%s EMPTY meta %s" % (sid, json.dumps(meta)[:200]))
                    continue
                ds = [time.mktime(time.strptime(d, "%Y-%m-%d")) for d, _ in rows[-60:]]
                gap = statistics.median([b - a for a, b in zip(ds, ds[1:])]) / 86400 if len(ds) > 2 else None
                early = [d for d, _ in rows if d < "1996-01-01"]
                r.ok("%s n=%d %s..%s gap=%s last=%s first=%s pre1996=%d dow=%s meta=%s" % (
                    sid, len(rows), rows[0][0], rows[-1][0], gap, rows[-1][1], rows[0][1], len(early),
                    time.strftime("%a", time.strptime(rows[-1][0], "%Y-%m-%d")), json.dumps(meta)[:160]))
                # rhythm in the 1990s if any
                nin = [d for d, _ in rows if "1995-01-01" <= d < "1997-01-01"]
                if nin:
                    r.log("   1995-96 prints %d, first few %s" % (len(nin), nin[:4]))
            except Exception as e:
                r.log("%s error %s" % (sid, str(e)[:200]))
            time.sleep(0.15)
        r.section("joins: where both print")
        for a, b in PAIRS:
            A, B = got.get(a) or {}, got.get(b) or {}
            both = sorted(set(A) & set(B))
            if not both:
                near = sorted(A)[-3:] if A else []
                r.log("%s vs %s: no common date (A ends %s, B starts %s)" % (a, b, near, sorted(B)[:2] if B else None))
                continue
            ratio = [A[d] / B[d] for d in both if B[d]]
            r.ok("%s vs %s: %d common dates %s..%s ratio median %.5f min %.5f max %.5f; first %s A=%s B=%s" % (
                a, b, len(both), both[0], both[-1], statistics.median(ratio) if ratio else 0, min(ratio) if ratio else 0,
                max(ratio) if ratio else 0, both[0], A[both[0]], B[both[0]]))


if __name__ == "__main__":
    main()
    sys.exit(0)
