"""A company's industry in Aswath Damodaran's terms, and that industry's figures, read from the warehouse.

justhodl-damodaran keeps two documents an engine needs for this:
  damodaran/derived/company-industry-us.json.gz   the industry he places each US-listed company in, by ticker. Gzipped,
                                                  for the engines only: the bucket serves any key ending .json to the outside
  data/industry-benchmarks.json                one row an industry: beta, cost of capital, margins, multiples

An engine loads them once a run and asks: which industry is this ticker in, is it a financial company in his list,
and what is that industry's beta, cost of equity or cost of capital. A figure outside the range the caller names is not returned. His tables are made once a year (early
January): a yardstick for an industry, which is how they are used here - never a company's own figure.

The same file sits in justhodl-eva-spread and justhodl-gf-value (a deploy test holds the two copies identical).
"""
import gzip
import json
import re

VERSION = "1.1.0"
BENCH_KEY = "data/industry-benchmarks.json"
MAP_KEY = "damodaran/derived/company-industry-us.json.gz"      # gzipped: a name the bucket does not serve to the outside
MARKET = "Total Market"
# Two share classes of one company that are not told apart by a trailing letter after a dash.
ALIASES = {"GOOG": "GOOGL", "NWS": "NWSA", "FOX": "FOXA"}


def key(ticker):
    return re.sub(r"[./ ]+", "-", str(ticker).strip().upper())


def spellings(ticker):
    """The ticker, then its other share class: BRK-B is looked up as BRK-B, BRK, BRK-A."""
    k = key(ticker)
    out = [k]
    if k in ALIASES:
        out.append(ALIASES[k])
    m = re.match(r"^(.+)-([A-Z])$", k)
    if m:
        out.append(m.group(1))
        out.extend(m.group(1) + "-" + c for c in "AB" if c != m.group(2))
    return out


class Industries:
    def __init__(self, bench=None, companies=None):
        self.map = (companies or {}).get("map") or {}
        self.financial = set((companies or {}).get("financial") or [])
        us = ((bench or {}).get("benchmarks") or {}).get("US") or {}
        cols = [c.get("key") for c in us.get("cols") or []]
        self.rows = {r[0]: dict(zip(cols, r)) for r in us.get("rows") or [] if r}
        self.as_of = (bench or {}).get("as_of")
        self.companies = len(self.map)
        self.ok = bool(self.map) and bool(self.rows)

    @classmethod
    def load(cls, s3, bucket):
        got = []
        for k in (BENCH_KEY, MAP_KEY):
            try:
                raw = s3.get_object(Bucket=bucket, Key=k)["Body"].read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                got.append(json.loads(raw))
            except Exception:  # noqa: BLE001 - a document not there yet: the engine falls back and says so
                got.append(None)
        return cls(got[0], got[1])

    def industry_of(self, ticker):
        for k in spellings(ticker):
            if k in self.map:
                return self.map[k]
        return None

    def is_financial(self, ticker):
        """True when his list places the company in the Financials sector (banks, insurers, brokers, asset managers,
        financial services). He values those on their equity, at the cost of equity: their debt is raw material."""
        return any(k in self.financial for k in spellings(ticker))

    def figure(self, industry, field, low, high):
        v = (self.rows.get(industry) or {}).get(field)
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not low <= v <= high:
            return None
        return float(v)

    def market(self, field, low, high):
        return self.figure(MARKET, field, low, high)
