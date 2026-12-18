"""ops 10322 - READ-ONLY. Khalid, 2026-12-18 14:51 UTC: "Make sure to map all the free ones".

About 30 blank watchlist rows are TradingView government bond yields (TVC:DE01Y, TVC:GB02Y, TVC:HK10Y, TVC:SG10Y,
TVC:DK02Y ...). This probe looks at the official free sources that publish those yields every day, so the rows can be
wired to them in a later op:

  BBK  Bundesbank REST API, Svensson yield curve of federal securities (BBSIS), every residual maturity
  BOE  the Bank of England series already banked in the warehouse (data/warm/boe-full/iadb/), yield-curve codes
  HKMA HKMA open API (Exchange Fund bills/notes and government bond yields)
  DST  Statistics Denmark (Nationalbanken daily yields table DNRENTD)
  MAS  Singapore Government Securities yields

Each found series' last value is printed beside TradingView's public value from the ops 10318 pack, so a match can be
checked by eye. Writes nothing but its report.
"""
from pathlib import Path
import gzip
import importlib.util
import json
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402

S3 = boto3.client("s3", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl data probe)", "Accept": "*/*"}

TV = {"DE01Y": 3.017, "DE03MY": 2.843, "GB01MY": 4.1021, "GB01Y": 4.3588, "GB02Y": 4.6533, "GB03MY": 4.2378,
      "GB06MY": 4.3935, "HK01MY": 3.3719, "HK02Y": 3.7444, "HK03Y": 3.6889, "HK10Y": 3.939, "SG02Y": 2.035,
      "SG10Y": 2.155, "DK02Y": 2.8144, "IT01MY": 2.73, "IT01Y": 3.179, "IT03MY": 2.806, "IT06MY": 3.0441,
      "JP03MY": 1.414, "AT02Y": 3.0839, "BE02Y": 3.3738, "ES02Y": 3.1404, "FR02Y": 3.4296, "CN01Y": 1.081}


def get(url, data=None, headers=None, timeout=60):
    h = dict(UA)
    h.update(headers or {})
    req = urllib.request.Request(url, data=data, headers=h)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read()


def main():
    with report("ops_10322_yields_free_probe") as r:
        r.kv(tv_values=json.dumps(TV))
        # --- Bundesbank Svensson curve, every maturity, last 3 observations
        r.section("Bundesbank BBSIS")
        for acc in ("application/vnd.sdmx.data+csv;version=1.0.0", "text/csv"):
            try:
                st, raw = get("https://api.statistiken.bundesbank.de/rest/data/BBSIS/D.I.ZST.ZI.EUR.S1311.B.A604..R.A.A._Z._Z.A"
                              "?lastNObservations=2", headers={"Accept": acc}, timeout=90)
                txt = raw.decode("utf-8", "replace")
                r.log("accept %s status %s bytes %d" % (acc, st, len(raw)))
                lines = txt.splitlines()
                r.log("header: " + (lines[0][:300] if lines else ""))
                last = {}
                for ln in lines[1:]:
                    m = re.search(r"(BBSIS\.[A-Z0-9_.]+)", ln)
                    cells = ln.split(",")
                    if m and len(cells) > 3:
                        last[m.group(1)] = cells[-6:]
                for k in sorted(last):
                    r.log("%s %s" % (k, last[k]))
                if last:
                    break
            except Exception as e:  # noqa: BLE001
                r.warn("bbk %s: %s" % (acc, str(e)[:200]))
        # --- Bank of England codes in the warehouse
        r.section("BoE warehouse yield codes")
        try:
            keys, tok = [], None
            while True:
                kw = {"Bucket": BUCKET, "Prefix": "data/warm/boe-full/iadb/"}
                if tok:
                    kw["ContinuationToken"] = tok
                p = S3.list_objects_v2(**kw)
                keys += [o["Key"] for o in p.get("Contents", [])]
                if not p.get("IsTruncated"):
                    break
                tok = p["NextContinuationToken"]
            codes = sorted(k.rsplit("/", 1)[-1].split(".")[0] for k in keys)
            r.kv(boe_codes=len(codes))
            yc = [c for c in codes if re.match(r"^IUD|^IUM|^IUA", c) and re.search(r"(NPY|NZC|ZC|PY|TB|BT|SNP|MNP|LNP|BEDR|AMIH|AJNB)", c)]
            r.log("yield-like codes: " + " ".join(yc[:300]))
            meta = [k for k in keys if not k.endswith(".csv.gz")][:20]
            r.log("non-series keys: " + " ".join(meta))
            for c in yc[:60]:
                try:
                    raw = gzip.decompress(S3.get_object(Bucket=BUCKET, Key="data/warm/boe-full/iadb/%s.csv.gz" % c)["Body"].read())
                    ln = raw.decode("utf-8", "replace").strip().splitlines()
                    r.log("%s hdr=%s first=%s last=%s n=%d" % (c, ln[0][:80], ln[1][:40] if len(ln) > 1 else "", ln[-1][:40], len(ln) - 1))
                except Exception as e:  # noqa: BLE001
                    r.log("%s read fail %s" % (c, str(e)[:80]))
        except Exception as e:  # noqa: BLE001
            r.warn("boe list: %s" % str(e)[:200])
        # --- HKMA
        r.section("HKMA")
        try:
            st, raw = get("https://apidocs.hkma.gov.hk/", timeout=40)
            hrefs = sorted(set(re.findall(rb'href="([^"]+)"', raw)))
            r.log("apidocs links: " + " ".join(h.decode()[:120] for h in hrefs if b"yield" in h.lower() or b"bond" in h.lower() or b"efb" in h.lower() or b"documentation" in h.lower())[:3000])
        except Exception as e:  # noqa: BLE001
            r.warn("hkma docs: %s" % str(e)[:200])
        for path in ("market-data-and-statistics/monthly-statistical-bulletin/er-ir/efbn-yield-daily",
                     "market-data-and-statistics/monthly-statistical-bulletin/er-ir/efbn-indicative-yield-daily",
                     "market-data-and-statistics/monthly-statistical-bulletin/gov-bond/instit-bond-price-yield-daily",
                     "market-data-and-statistics/monthly-statistical-bulletin/er-ir/gov-bond-yield-daily",
                     "market-data-and-statistics/daily-monetary-statistics/daily-figures-interbank-liquidity",
                     "market-data-and-statistics/monthly-statistical-bulletin/er-ir/hk-interbank-ir-daily"):
            try:
                st, raw = get("https://api.hkma.gov.hk/public/%s?pagesize=3&sortby=end_of_day&sortorder=desc" % path, timeout=40)
                r.log("%s -> %s %s" % (path, st, raw[:700].decode("utf-8", "replace")))
            except Exception as e:  # noqa: BLE001
                r.log("%s -> %s" % (path, str(e)[:120]))
        # --- Statistics Denmark
        r.section("Statistics Denmark DNRENTD")
        try:
            st, raw = get("https://api.statbank.dk/v1/tableinfo", data=json.dumps({"table": "DNRENTD", "format": "JSON", "lang": "en"}).encode(),
                          headers={"Content-Type": "application/json"}, timeout=40)
            j = json.loads(raw)
            r.log("title: %s updated %s" % (j.get("text"), j.get("updated")))
            for v in j.get("variables") or []:
                r.log("var %s %s: %s" % (v.get("id"), v.get("text"), "; ".join("%s=%s" % (x.get("id"), x.get("text")) for x in (v.get("values") or [])[:60])))
        except Exception as e:  # noqa: BLE001
            r.warn("dst: %s" % str(e)[:200])
        # --- MAS
        r.section("MAS")
        for url in ("https://eservices.mas.gov.sg/statistics/api/v1/bondsandbills/m/listsgsyields",
                    "https://www.mas.gov.sg/api/v1/bondsandbills/m/listsgsyields",
                    "https://eservices.mas.gov.sg/statistics/fdanet/BenchmarkPricesAndYields.aspx"):
            try:
                st, raw = get(url, timeout=40)
                r.log("%s -> %s %d %s" % (url, st, len(raw), re.sub(rb"\s+", b" ", raw[:600]).decode("utf-8", "replace")))
            except Exception as e:  # noqa: BLE001
                r.log("%s -> %s" % (url, str(e)[:120]))
        r.ok("probe done")


if __name__ == "__main__":
    main()
