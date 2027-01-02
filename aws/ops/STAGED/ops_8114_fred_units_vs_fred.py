"""ops 8114 - read-only: does jh-fred-units.js transform data exactly like FRED? (Khalid, Dec 16 17:36 UTC: units and frequency on both
charts, "make sure they actually work and they actually transform the data just like in fred chart").

Asks FRED's API for each test series in levels (native frequency) and again with FRED's own units / frequency / aggregation, runs
scripts/fred_units_check.js (node) over the levels, and compares date by date within FRED's rounding. Also tries both biweekly anchors
and both last-period rules (FRED keeps / drops a period still filling) so the module's constants can be set from FRED itself.
Writes nothing. The API key is read from SSM and never printed.
"""
import json
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8114_fred_units_vs_fred"
START = {"DGS10": "2012-01-01", "CBBTCUSD": "2019-01-01"}
CMP_FROM = {"DGS10": "2016-01-01", "CBBTCUSD": "2021-01-01"}
UNITS = ["lin", "chg", "ch1", "pch", "pc1", "pca", "cch", "cca"]


def key():
    return boto3.client("ssm").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]


def obs(k, sid, **kw):
    q = {"series_id": sid, "api_key": k, "file_type": "json"}
    q.update({a: b for a, b in kw.items() if b})
    url = "https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(q)
    for i in range(4):
        try:
            with urllib.request.urlopen(url, timeout=60) as r:
                d = json.loads(r.read().decode())
            return [[o["date"], o["value"]] for o in d.get("observations", []) if o.get("value") not in (".", "", None)]
        except Exception as e:  # noqa: BLE001
            err = str(e).replace(k, "***")[:120]
            time.sleep(2 + 3 * i)
    raise RuntimeError("FRED %s %s: %s" % (sid, kw, err))


def cases_for():
    out = []
    def add(series, unit="lin", freq="", method="avg", **kw):
        out.append(dict(series=series, unit=unit, freq=freq, method=method, **kw))
    for s in ["DGS10", "WALCL", "CPIAUCSL", "GDP", "CBBTCUSD"]:
        for u in UNITS:
            add(s, u)
    for f in ["wef", "wesa", "bwew", "bwem", "m", "q", "sa", "a"]:
        add("DGS10", "lin", f)
    add("DGS10", "lin", "m", "eop"); add("DGS10", "lin", "m", "sum"); add("DGS10", "pc1", "m"); add("DGS10", "pca", "q"); add("DGS10", "ch1", "wef")
    add("CBBTCUSD", "lin", "wef"); add("CBBTCUSD", "pc1", "m")
    for f in ["bwew", "bwem", "m", "q", "sa", "a"]:
        add("WALCL", "lin", f)
    add("WALCL", "lin", "m", "eop"); add("WALCL", "pc1", "m"); add("WALCL", "pc1", "bwew"); add("WALCL", "cca", "q")
    for f in ["bwew", "m", "q"]:
        add("RESPPALGUONNWW", "lin", f)
    add("RESPPALGUONNWW", "pc1", "m"); add("RESPPALGUONNWW", "pc1", "")
    add("ICSA", "lin", "m"); add("ICSA", "lin", "m", "sum"); add("ICSA", "ch1", "")
    for f in ["q", "sa", "a"]:
        add("CPIAUCSL", "lin", f)
    add("CPIAUCSL", "lin", "a", "eop"); add("CPIAUCSL", "pc1", "q"); add("CPIAUCSL", "pca", "a")
    add("GDP", "lin", "sa"); add("GDP", "lin", "a"); add("GDP", "lin", "a", "sum"); add("GDP", "pc1", "a")
    return out


with report(NAME) as r:
    r.heading("jh-fred-units.js against FRED's own output")
    k = key()
    cases = cases_for()
    series = {}
    for c in cases:
        s = c["series"]
        if s not in series:
            series[s] = obs(k, s, observation_start=START.get(s, ""))
            r.log("%s levels: %d rows %s .. %s" % (s, len(series[s]), series[s][0][0], series[s][-1][0]))
    variants = []
    for i, c in enumerate(cases):
        fred = obs(k, c["series"], units=c["unit"], frequency=c["freq"], aggregation_method=c["method"] if c["freq"] else "",
                   observation_start=START.get(c["series"], ""))
        base = dict(c, fred=fred, compare_from=CMP_FROM.get(c["series"], "0000"))
        tag = "%s %s %s %s" % (c["series"], c["unit"], c["freq"] or "native", c["method"] if c["freq"] else "")
        variants.append(dict(base, id=tag.strip() + " | drop", partial="drop"))
        if c["freq"]:
            variants.append(dict(base, id=tag.strip() + " | keep", partial="keep"))
        if c["freq"] in ("bwew", "bwem"):
            alt = {"bwew": 18267 + 7, "bwem": 18265 + 7}[c["freq"]]
            variants.append(dict(base, id=tag.strip() + " | drop | other anchor", partial="drop", anchor=alt))
        time.sleep(0.25)
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump({"series": series, "cases": variants}, fh)
        path = fh.name
    out = subprocess.run(["node", str(ROOT / "scripts" / "fred_units_check.js"), path], capture_output=True, text=True, timeout=600)
    if out.returncode:
        r.fail("checker failed: " + out.stderr[-600:])
        raise SystemExit(1)
    res = json.loads(out.stdout)
    r.section("Results (ok = equal within FRED's rounding; fred_only / mine_only = dates only one side has)")
    allok = True
    for x in res:
        good = x["both"] > 0 and x["ok"] == x["both"] and x["fred_only"] == 0 and x["mine_only"] == 0
        line = "%s: n=%s %s, compared %d, equal %d, fred_only %d %s, mine_only %d %s, last fred %s mine %s, dropped %s" % (
            x["id"], x["n"], x["freq"], x["both"], x["ok"], x["fred_only"], x["fred_only_s"], x["mine_only"], x["mine_only_s"],
            x["last_fred"], x["last_mine"], x["dropped"])
        if x["bad"]:
            line += " | first mismatches " + json.dumps(x["bad"])
        line += " | tail " + json.dumps(x["sample"])
        (r.ok if good else r.warn)(line)
