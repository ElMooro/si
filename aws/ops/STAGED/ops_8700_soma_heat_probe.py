#!/usr/bin/env python3
"""ops 8700 - read-only probe for the Fed securities held outright heat map (securities-held-outright.html).

Khalid, 2026-12-16: "I think i have an engine for Securities held outright which have all the different securities held
outright data. If so add a heatmap to it and add it to bloomberg go". Before the engine is written: what the site's resolver
serves for every level line of the desk (first / last date, count, rhythm), and whether the long record (bought outright,
1914 to 2018) joins today's H.4.1 lines where both print, so the heat map can reach 1996 and earlier.
"""
from pathlib import Path
import json, statistics, sys, time, urllib.parse, urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8700_soma_heat_probe"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
LEVELS = ["WSHOSHO", "WSHOTSL", "WSHOMCB", "H41RESPPALGASMRNWW", "H41RESPPALGASMSNWW", "WSHOFADSL", "WUPSHO", "WUDSHO",
          "WSHOBL", "RESPPALGUONNWW", "WSHONBNL", "WSHONBIIL", "WSHOICL",
          "TREAST", "TREAS15", "TREAS1590", "TREAS911Y", "TREAS1T5", "TREAS5T10", "TREAS10Y",
          "MBS15", "MBS1690", "MBS911Y", "MBS1T5", "MBS5T10", "MBS10Y",
          "FEDDT", "FEDD15", "FEDD1690", "FEDD911Y", "FEDD1T5", "FEDD5T10", "FEDD10Y",
          "WSHOL", "WSHOTS", "WSHOB", "WSHOSNB", "WSHOIIL", "WSHOIC", "WSHOFDSL", "WSHOMBSL",
          "RATSHO", "RAGSOTBO", "RAGSOUSB", "RAGSOUSTN", "RAGSOUSTB", "RAGSONBN", "RAGSONBI", "RAGSOUSTSIC", "RAUPSHO", "RAUDSHO",
          "WALCL", "WRESBAL", "TREASURY", "SWPT"]
PAIRS = [("RAGSOTBO", "WSHOSHO"), ("RAGSOTBO", "WSHOTSL"), ("RAGSOTBO", "WSHOL"), ("RATSHO", "WSHOSHO"), ("RAGSOUSB", "WSHOBL"),
         ("WSHOL", "WSHOSHO"), ("WSHOTS", "WSHOTSL"), ("WSHOB", "WSHOBL"), ("WSHOSNB", "WSHONBNL"), ("WSHOIIL", "WSHONBIIL"),
         ("WSHOFDSL", "WSHOFADSL"), ("WSHOMBSL", "WSHOMCB"), ("RAGSONBN", "WSHONBNL"), ("WSHOTSL", "TREAST"), ("WSHOFADSL", "FEDDT")]


def get(sid):
    url = RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid)
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops/8700"})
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
        r.heading("ops 8700 - Fed securities held outright heat map probe")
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
            time.sleep(0.3)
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
        r.section("1996 values")
        for sid in ("RAGSOTBO", "RAGSOUSB", "RAGSOUSTN", "RAGSOUSTB", "RATSHO"):
            A = got.get(sid) or {}
            r.log("%s %s" % (sid, [(d, A[d]) for d in sorted(A) if "1996-01-01" <= d <= "1996-02-15"][:8]))
            r.log("%s around 2002-12 %s" % (sid, [(d, A[d]) for d in sorted(A) if "2002-11-20" <= d <= "2003-01-15"]))
        for sid in ("WSHOSHO", "WSHOTSL", "WSHOL", "WSHOBL", "RESPPALGUONNWW"):
            A = got.get(sid) or {}
            r.log("%s first %s" % (sid, [(d, A[d]) for d in sorted(A)][:4]))


if __name__ == "__main__":
    main()
    sys.exit(0)
