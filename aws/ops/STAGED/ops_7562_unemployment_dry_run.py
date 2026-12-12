#!/usr/bin/env python3
"""ops 7562 - read only: one dry run of justhodl-unemployment on real sources before it is deployed.

Khalid, 2026-12-12: "I want you to create an unemployment engine that tracks unemployment worldwide and put them on a
map and also track unemployment by state ...". Runs the engine's fetch and build with dry=True (nothing written to
the bucket, no signals logged), reports what it would publish, and hands back a cut of the real inputs as the test
fixture.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-unemployment/source"):
    sys.path.insert(0, str(ROOT / p))


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":"), default=str).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def main():
    from ops_report import report
    import boto3
    import lambda_function as E
    with report("ops_7562_unemployment_dry_run") as r:
        r.heading("ops 7562 - unemployment engine dry run on real sources (nothing written)")
        s3 = boto3.client("s3", region_name="us-east-1")
        src = E.fetch_all(s3=s3, log=r.log)
        doc, hist, wh, _ = E.run(s3, dry=True, log=r.log, src=src, signals=False)
        body = json.dumps(doc, separators=(",", ":"), allow_nan=False)
        r.log("document %d bytes, history %d, world history %d" % (len(body), len(json.dumps(hist)), len(json.dumps(wh))))
        r.log("counts %s" % json.dumps(doc["counts"]))
        r.log("missing %s" % json.dumps(doc["missing"])[:3000])
        r.log("US headline %s" % json.dumps(doc["headline"]["us"])[:2500])
        r.log("rising %s" % doc["headline"]["countries_rising"])
        r.log("falling %s" % doc["headline"]["countries_falling"])
        r.log("states Sahm alert %s" % doc["headline"]["states_sahm_alert"])
        r.section("world (first 70)")
        for w in doc["world"][:70]:
            r.log("%s %s %s %s %s chg %s gap %s youth %s src %s age %s" % (
                w["iso"], w["name"], w["value"], w["period"], w["trend"], w.get("chg_12m"), w.get("sahm_gap"),
                (w.get("youth") or {}).get("value"), w["src"], w["age_months"]))
        r.log("freq counts by source: %s" % json.dumps({k: sum(1 for w in doc["world"] if w["src"] == k) for k in
                                                         sorted({w["src"] for w in doc["world"]})}))
        r.section("states")
        for s in doc["states"][:8] + doc["states"][-5:]:
            r.log("%s %s %s %s chg %s gap %s claims %s" % (s["rank"], s["st"], s["value"], s["period"], s.get("chg_12m"),
                                                           s.get("sahm_gap"), json.dumps(s.get("claims"))[:160]))
        r.section("focus")
        for f in doc["focus"]:
            r.log("%s: %s" % (f["iso"], json.dumps([(m["key"], m["value"], m["period"]) for m in f["measures"]])))
        r.section("signals that would be logged")
        for fund, direction, bench, w in E.signal_calls(doc):
            r.log("%s %s vs %s (%s %s gap %s chg %s)" % (fund, direction, bench, w["iso"], w["period"], w.get("sahm_gap"), w.get("chg_12m")))
        r.log("market funds priced: %d" % sum(1 for w in doc["world"] if w.get("market")))
        cut_us = ["UNRATE", "U6RATE", "UNEMPLOY", "JTSJOL", "SAHMREALTIME", "LNS14000036", "LNS12300060", "CIVPART",
                  "USREC", "CAUR", "TXUR", "NVUR", "DCUR", "SDUR", "PRUR"]
        fx = {"fred_m": {k: src["fred_m"][k] for k in cut_us if k in src["fred_m"]},
              "fred_w": {k: src["fred_w"][k][-120:] for k in ("ICSA", "CCSA", "CAICLAIMS", "TXICLAIMS", "NVICLAIMS")
                         if k in src["fred_w"]},
              "eurostat": {"%s|%s" % k: v for k, v in src["eurostat"].items() if k[0] in ("DE", "ES", "EU27_2020", "EA21", "IT")},
              "eurostat_updated": src.get("eurostat_updated"),
              "oecd": {"%s|%s" % k: v for k, v in src["oecd"].items() if k[0] in ("KOR", "CHL", "JPN", "DEU", "USA")},
              "ilo_m": {k: v for k, v in src["ilo_m"].items() if k in ("PER", "CHL", "KOR", "URY")},
              "ilo_q": {k: v for k, v in src["ilo_q"].items() if k in ("BRA", "PER", "IND", "ZAF")},
              "ilo_my": {k: v for k, v in src["ilo_my"].items() if k in ("PER", "URY")},
              "ilo_qy": {k: v for k, v in src["ilo_qy"].items() if k in ("BRA", "ZAF")},
              "hk": src["hk"], "peru": src["peru"],
              "wb": {k: v for k, v in src["wb"].items() if k in ("CHN", "IND", "BRA", "NGA", "HKG", "PER")},
              "wb_youth": {k: v for k, v in src["wb_youth"].items() if k in ("CHN", "IND", "NGA")},
              "imf": {k: v for k, v in src["imf"].items() if k in ("CHN", "IND", "BRA", "TWN")},
              "meta": {k: {"name": (m or {}).get("name"), "updated": (m or {}).get("updated"),
                           "names": {i: n for i, n in ((m or {}).get("names") or {}).items()
                                     if i in ("CHN", "IND", "BRA", "NGA", "ZAF", "URY", "DEU", "ESP", "ITA", "JPN")}}
                       for k, m in (src.get("meta") or {}).items()}}
        block(r, "unemployment-fixture.json.gz", fx)
        r.kv(status="GREEN", countries=doc["counts"]["countries"], states=doc["counts"]["states"])


if __name__ == "__main__":
    main()
