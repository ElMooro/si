"""Read only: the BIS effective exchange rate bulk file (WS_EER) — its columns, codes and spans — and the World Bank price level ratio
(PA.NUS.PPPC.RF, PPP over the market rate). For a currency valuation monitor. Prints shapes only."""
from pathlib import Path
import collections
import csv
import io
import json
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = "Mozilla/5.0 (JustHodl currency valuation)"


def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=180) as r:
        return r.read()


with report("ops_15147_fx_value_probe") as r:
    z = zipfile.ZipFile(io.BytesIO(get("https://data.bis.org/static/bulk/WS_EER_csv_flat.zip")))
    r.log("zip %s" % z.namelist())
    f = io.TextIOWrapper(z.open(z.namelist()[0]), encoding="utf-8-sig", errors="replace", newline="")
    rd = csv.reader(f)
    hdr = next(rd)
    r.log("header %s" % hdr)
    combos = collections.Counter()
    span = {}
    sample = []
    for row in rd:
        d = dict(zip(hdr, row))
        k = tuple(d.get(h, "")[:40] for h in hdr if h.split(":")[0] in ("FREQ", "EER_TYPE", "EER_BASKET"))
        combos[k] += 1
        area = d.get([h for h in hdr if h.startswith("REF_AREA")][0], "")[:30]
        per = d.get([h for h in hdr if h.startswith("TIME_PERIOD")][0], "")
        key = k + (area,)
        a, b = span.get(key, (per, per))
        span[key] = (min(a, per), max(b, per))
        if len(sample) < 3:
            sample.append(d)
    for k, n in combos.most_common(12):
        r.log("combo %s rows %d" % (k, n))
    r.log("sample %s" % json.dumps(sample)[:1500])
    us = [(k, v) for k, v in span.items() if "US" in k[-1][:3] or "JP" in k[-1][:3]]
    for k, v in us[:12]:
        r.log("span %s %s" % (k, v))
    r.log("areas %d" % len({k[-1] for k in span}))
    wb = json.loads(get("https://api.worldbank.org/v2/country/all/indicator/PA.NUS.PPPC.RF?format=json&per_page=20000&date=1990:2026"))
    r.log("world bank meta %s" % json.dumps(wb[0])[:300])
    rows = [x for x in wb[1] if x.get("value") is not None]
    r.log("world bank rows with values %d; years %s..%s" % (len(rows), min(x["date"] for x in rows), max(x["date"] for x in rows)))
    for x in rows[:2] + [x for x in rows if x["countryiso3code"] in ("JPN", "CHE", "TUR")][:6]:
        r.log("wb %s %s %s %s" % (x["countryiso3code"], x["country"]["value"], x["date"], x["value"]))
    r.ok("probe done")
