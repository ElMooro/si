"""yearly_read - hands yearly_rows the series it names, from the banks other engines fill each day. One read a file, and only the
wanted series stay in memory. The one web read is the OECD's small table of G20 growth (China's office publishes no open feed)."""
import csv
import gzip
import io
import json
import re
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import yearly_web

KEEP = 44                                   # readings kept of a series: three full years of months and more
G20 = ("https://sdmx.oecd.org/public/rest/data/OECD.SDD.NAD,DSD_NAMAIN1@DF_QNA_EXPENDITURE_GROWTH_G20,1.1/"
       "Q.Y.%s.S1.S1.B1GQ._Z._Z._Z.PC.L.GY.T0102?format=csvfile&startPeriod=2024-Q1")


def g20_rows(text, area):
    """[[first day of the quarter, change]] of the OECD's csv for one country, oldest first."""
    out = {}
    for r in csv.DictReader(io.StringIO(text)):
        m = re.fullmatch(r"(\d{4})-Q([1-4])", r.get("TIME_PERIOD") or "")
        if m and r.get("REF_AREA") == area and r.get("TRANSACTION") == "B1GQ" and r.get("TRANSFORMATION") == "GY" and r.get("ADJUSTMENT") == "Y" and r.get("OBS_VALUE"):
            out["%s-%02d-01" % (m[1], int(m[2]) * 3 - 2)] = float(r["OBS_VALUE"])
    return [[d, out[d]] for d in sorted(out)]


class Banks:
    def __init__(self, s3, bucket, wanted, web=True):
        self.s3, self.bucket, self.web, self.have, self.errors = s3, bucket, web, {}, {}
        names = {}
        for kind, name in wanted:
            names.setdefault(kind, set()).add(name)
        with ThreadPoolExecutor(16) as pool:
            list(pool.map(self.direct, sorted(names.pop("direct", ()))))
        for kind in sorted(names):
            try:
                self.bank(kind, names[kind])
            except Exception as e:  # noqa: BLE001 - a bank that does not answer leaves its rows as they are
                self.errors[kind] = str(e)[:120]

    def doc(self, key):
        b = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)

    def direct(self, name):
        try:
            d = self.doc("data/warm/direct/s/%s.json.gz" % name)
            if d.get("ok"):
                self.have[("direct", name)] = d["obs"][-KEEP:]
        except Exception as e:  # noqa: BLE001
            self.errors[name] = str(e)[:80]

    def bank(self, kind, names):
        if kind == "central_banks":
            for r in self.doc("data/central-banks.json").get("rows") or []:
                if r.get("iso3") in names and isinstance(r.get("cpi"), (int, float)) and re.fullmatch(r"\d{4}-\d{2}", str(r.get("cpi_month"))):
                    self.have[(kind, r["iso3"])] = [[r["cpi_month"] + "-01", r["cpi"]]]
        elif kind == "web":
            got, bad = yearly_web.read(names, date.today().year) if self.web else ({}, {})
            self.have.update({(kind, n): o[-KEEP:] for n, o in got.items()})
            self.errors.update(bad)
        elif kind == "oecd_g20":
            for area in names if self.web else ():
                req = urllib.request.Request(G20 % area, headers={"User-Agent": "Mozilla/5.0 (compatible; research data reader)"})
                with urllib.request.urlopen(req, timeout=40) as r:
                    self.have[(kind, area)] = g20_rows(r.read().decode("utf-8", "replace"), area)
        else:
            for s in self.doc("data/warm/natstats/%s/series.json.gz" % kind)["series"]:
                if s["id"] in names:
                    self.have[(kind, s["id"])] = s["obs"][-KEEP:]

    def read(self, kind, name):
        return self.have.get((kind, name))
