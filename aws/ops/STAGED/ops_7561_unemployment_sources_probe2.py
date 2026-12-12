#!/usr/bin/env python3
"""ops 7561 - read only: second look for the unemployment engine (Hong Kong's JSON door, the OECD monthly rates
filtered to seasonally adjusted totals and youth since 1990, Eurostat since 2000, ILO quarterly youth).

Khalid, 2026-12-12: "I want you to create an unemployment engine that tracks unemployment worldwide and put them on a
map ... and also hong kong, chile, peru, korea". Nothing is written to the bucket.
"""
from pathlib import Path
import base64
import csv
import gzip
import io
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"


def get(url, timeout=120):
    for i in range(2):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout) as r:
                raw = r.read()
                return r.status, (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except urllib.error.HTTPError as e:
            return e.code, e.read()[:1500]
        except Exception as e:  # noqa: BLE001
            last = str(e)[:100]
            time.sleep(4)
    return None, last.encode()


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":"), default=str).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")


def main():
    from ops_report import report
    out = {}
    with report("ops_7561_unemployment_sources_probe2") as r:
        r.heading("ops 7561 - unemployment engine: second source look (read only)")
        r.section("Hong Kong JSON door")
        for tid in ("210-06101", "210-06103"):
            st, body = get("https://www.censtatd.gov.hk/api/get.php?id=%s&lang=en&full_series=1" % tid)
            r.log("%s status %s, %s bytes, head %s" % (tid, st, len(body), body[:300]))
            try:
                d = json.loads(body)
                r.log("  keys %s" % list(d.keys()) if isinstance(d, dict) else type(d))
                data = d.get("dataSet") if isinstance(d, dict) else None
                if isinstance(data, list):
                    r.log("  dataSet rows %d; first %s; last %s" % (len(data), json.dumps(data[:3])[:900], json.dumps(data[-3:])[:900]))
                    keys = {}
                    for row in data:
                        for k, v in row.items():
                            if k not in ("figure", "obs_value") and len(keys.setdefault(k, set())) < 40:
                                keys[k].add(str(v))
                    for k, v in keys.items():
                        r.log("  %s: %s" % (k, sorted(v)[:40]))
                out[tid] = {"top": {k: (v if k != "dataSet" else None) for k, v in d.items()} if isinstance(d, dict) else None,
                            "sample": data[:200] if isinstance(data, list) else None, "tail": data[-200:] if isinstance(data, list) else None}
            except Exception as e:  # noqa: BLE001
                r.log("  not JSON: %s" % e)
        r.section("OECD monthly, seasonally adjusted, total and youth, since 1990")
        url = ("https://sdmx.oecd.org/public/rest/data/OECD.SDD.TPS,DSD_LFS@DF_IALFS_UNE_M,1.0/"
               ".UNE_LF_M.PT_LF_SUB._Z.Y._T.Y_GE15+Y15T24._Z.M?startPeriod=1990-01&format=csvfile")
        st, body = get(url, timeout=180)
        r.log("status %s, %s bytes" % (st, len(body)))
        if st == 200:
            rows = list(csv.DictReader(io.StringIO(body.decode("utf-8-sig", "replace"))))
            r.log("rows %d; columns %s" % (len(rows), list(rows[0].keys()) if rows else None))
            newest, first = {}, {}
            for x in rows:
                k = (x["REF_AREA"], x["AGE"])
                t = x["TIME_PERIOD"]
                newest[k] = max(newest.get(k, ""), t)
                first[k] = min(first.get(k, "9999"), t)
            r.log("newest: %s" % json.dumps({"%s/%s" % k: "%s..%s" % (first[k], v) for k, v in sorted(newest.items())}))
            out["oecd_cols"] = list(rows[0].keys()) if rows else None
        else:
            r.log(body[:800])
        r.section("Eurostat une_rt_m since 2000")
        st, body = get("https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/une_rt_m?format=JSON&lang=EN&s_adj=SA&sex=T&unit=PC_ACT&sinceTimePeriod=2000-01", timeout=180)
        r.log("status %s, %s bytes" % (st, len(body)))
        if st == 200:
            d = json.loads(body)
            r.log("size %s, values %d" % (d.get("size"), len(d.get("value", {}))))
            geo = d["dimension"]["geo"]["category"]["index"]
            age = d["dimension"]["age"]["category"]["index"]
            tim = d["dimension"]["time"]["category"]["index"]
            nt, na = len(tim), len(age)
            inv_t = {v: k for k, v in tim.items()}
            newest = {}
            for kk in d["value"]:
                i = int(kk)
                g = i // nt % len(geo)
                a = i // (nt * len(geo)) % na
                t = inv_t[i % nt]
                key = "%s/%s" % ([k for k, v in geo.items() if v == g][0], [k for k, v in age.items() if v == a][0])
                newest[key] = max(newest.get(key, ""), t)
            r.log("newest: %s" % json.dumps(dict(sorted(newest.items()))))
        r.section("ILO quarterly youth and monthly youth")
        for ind, cl in (("UNE_DEAP_SEX_AGE_RT_M", "AGE_YTHADULT_Y15-24"), ("UNE_DEAP_SEX_AGE_RT_Q", "AGE_YTHADULT_Y15-24")):
            url = "https://rplumber.ilo.org/data/indicator/?" + urllib.parse.urlencode({"id": ind, "sex": "SEX_T", "classif1": cl, "timefrom": "2024", "type": "code", "format": ".csv"})
            st, body = get(url)
            r.log("%s %s status %s, %s bytes" % (ind, cl, st, len(body)))
            if st == 200:
                rows = list(csv.DictReader(io.StringIO(body.decode("utf-8-sig", "replace"))))
                r.log("  areas %d" % len({x["ref_area"] for x in rows}))
        st, body = get("https://rplumber.ilo.org/data/indicator/?" + urllib.parse.urlencode({"id": "UNE_DEAP_SEX_AGE_RT_M", "sex": "SEX_T", "classif1": "AGE_YTHADULT_YGE15", "timefrom": "1990", "type": "code", "format": ".csv"}), timeout=180)
        r.log("ILO monthly since 1990: status %s, %s bytes" % (st, len(body)))
        st, body = get("https://rplumber.ilo.org/data/indicator/?" + urllib.parse.urlencode({"ref_area": "PER+CHL+KOR+HKG", "id": "UNE_DEAP_SEX_AGE_RT_M", "sex": "SEX_T", "classif1": "AGE_YTHADULT_YGE15", "timefrom": "2025", "type": "label", "format": ".csv"}), timeout=120)
        r.log("ILO labels for PER/CHL/KOR: status %s; %s" % (st, body[:1500]))
        block(r, "unemployment-sources-2.json.gz", out)
        r.kv(status="GREEN")


if __name__ == "__main__":
    main()
