#!/usr/bin/env python3
"""ops 7666 - READ-ONLY probe: what the Swiss National Bank and Banco Central do Brasil publish, so each gets a real bank.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. The data library's
SNB and BCB pages list no SNB or BCB data today (only feeds attributed through the gov-sources engine). This op asks the two
public APIs what they carry and writes nothing:

  SNB  data.snb.ch: the topic pages' cube ids, then each cube's dimensions and data (series count, first/last date)
  BCB  dadosabertos.bcb.gov.br (CKAN): every package and the SGS series codes in its resources; one SGS series read
"""
from pathlib import Path
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7666_snb_bcb_catalog_probe"
UA = {"User-Agent": "JustHodl-ops/1.0 (research; personal use)", "Accept": "*/*"}


def get(url, timeout=40):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()[:300]


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7666 - SNB and BCB catalogues (read-only)")
        # ---- SNB
        cubes, seen = set(), set()
        todo = ["https://data.snb.ch/en/topics", "https://data.snb.ch/en"]
        t0 = time.time()
        while todo and time.time() - t0 < 240 and len(seen) < 120:
            u = todo.pop(0)
            if u in seen:
                continue
            seen.add(u)
            st, b = get(u)
            if st != 200:
                r.log("SNB %s -> %s" % (u, st))
                continue
            html = b.decode("utf-8", "replace")
            for c in re.findall(r"/cube/([A-Za-z0-9_@.-]+)", html):
                cubes.add(c)
            for c in re.findall(r'"cubeId"\s*:\s*"([^"]+)"', html):
                cubes.add(c)
            for p in re.findall(r'href="(/en/topics/[^"#?]+)"', html):
                todo.append("https://data.snb.ch" + p)
        r.log("SNB pages read %d, cube ids found %d: %s" % (len(seen), len(cubes), sorted(cubes)[:200]))
        for probe in ("https://data.snb.ch/api/cube/rendoblid/dimensions/en", "https://data.snb.ch/api/cube/rendoblid/data/json/en",
                      "https://data.snb.ch/api/cube/snbbipo/data/json/en", "https://data.snb.ch/api/cubes/en",
                      "https://data.snb.ch/api/warehouse/en", "https://data.snb.ch/api/cube/list/en"):
            st, b = get(probe)
            r.log("SNB %s -> %s %d bytes: %s" % (probe, st, len(b), b[:600].decode("utf-8", "replace").replace("\n", " ")))
        stats = []
        for c in sorted(cubes)[:40]:
            st, b = get("https://data.snb.ch/api/cube/%s/data/json/en" % c, timeout=60)
            if st != 200:
                stats.append((c, st))
                continue
            try:
                j = json.loads(b)
                ts = j.get("timeseries") or []
                dates = [v.get("date") for t in ts for v in (t.get("values") or [])[:1]] + [v.get("date") for t in ts for v in (t.get("values") or [])[-1:]]
                stats.append((c, len(ts), min(dates) if dates else None, max(dates) if dates else None, len(b)))
            except Exception as e:  # noqa: BLE001
                stats.append((c, "parse", str(e)[:60], b[:120]))
        r.log("SNB cube data (id, series, first, last, bytes): %s" % stats)
        # ---- BCB
        st, b = get("https://dadosabertos.bcb.gov.br/api/3/action/package_list")
        pk = []
        if st == 200:
            pk = json.loads(b).get("result") or []
        r.log("BCB CKAN package_list -> %s, %d packages: %s" % (st, len(pk), pk[:40]))
        codes, start, total = {}, 0, None
        while time.time() - t0 < 600:
            st, b = get("https://dadosabertos.bcb.gov.br/api/3/action/package_search?rows=500&start=%d" % start, timeout=60)
            if st != 200:
                r.log("BCB package_search @%d -> %s %s" % (start, st, b[:200]))
                break
            res = json.loads(b).get("result") or {}
            total = res.get("count")
            rows = res.get("results") or []
            for p in rows:
                for rs in p.get("resources") or []:
                    for m in re.findall(r"bcdata\.sgs\.(\d+)", rs.get("url") or ""):
                        codes.setdefault(m, (p.get("title") or p.get("name") or "")[:90])
            start += len(rows)
            if not rows or (total and start >= total):
                break
        r.log("BCB packages %s, SGS codes found %d; sample %s" % (total, len(codes), list(codes.items())[:25]))
        for code in ("433", "11", "1", "432", "189"):
            st, b = get("https://api.bcb.gov.br/dados/serie/bcdata.sgs.%s/dados?formato=json" % code, timeout=60)
            n = None
            try:
                n = len(json.loads(b)) if st == 200 else None
            except Exception:  # noqa: BLE001
                pass
            r.log("BCB SGS %s -> %s, %s observations, %d bytes, head %s" % (code, st, n, len(b), b[:160]))
        r.kv(snb_cubes=len(cubes), bcb_sgs_codes=len(codes))


if __name__ == "__main__":
    main()
