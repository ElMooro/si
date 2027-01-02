"""ops 10738 (watchlist task, read only): looks inside four colored leads so a reader can be written: the series names in
Singapore's monthly interest-rate table on data.gov.sg (SORA), the rows of Taiwan's central bank interbank overnight rate page,
the data addresses Taiwan Index Plus's SC300 page uses, and the figures in the Logistics Managers' Index November text.
Nothing is written."""
import json
import pathlib
import re
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36", "Accept": "*/*"}


def get(u):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=60) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return None, repr(e).encode()[:200]


def main():
    with report("ops_10738_leads2") as r:
        st, raw = get("https://data.gov.sg/api/action/datastore_search?resource_id=d_5fe5a4bb4a1ecc4d8a56a095832e2b24&limit=100")
        try:
            recs = json.loads(raw)["result"]["records"]
            for x in recs:
                r.log("SORA|%s|Nov %s Oct %s Sep %s" % (x.get("DataSeries"), x.get("2026Nov"), x.get("2026Oct"), x.get("2026Sep")))
        except Exception as e:  # noqa: BLE001
            r.log("SORA err %s %r" % (st, raw[:200]))
        st, raw = get("https://www.cbc.gov.tw/en/lp-696-2-1-20.html")
        txt = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", raw.decode("utf-8", "replace")))
        m = re.search(r"(Date.{0,1500})", txt)
        r.log("CBC|%s|%s" % (st, (m.group(1) if m else txt[3000:4500])[:1500]))
        r.log("CBC links|%s" % sorted(set(re.findall(r'href="([^"]*(?:csv|xls|lp-696[^"]*|cp-[^"]*))"', raw.decode("utf-8", "replace"))))[:40])
        st, raw = get("https://taiwanindex.com.tw/en/indexes/SC300")
        t = raw.decode("utf-8", "replace")
        apis = sorted(set(re.findall(r'(https?://[a-z0-9.\-]*taiwanindex[^"\'\s<>]{0,120}|/api/[A-Za-z0-9_/\-?=&.]{3,120})', t)))[:40]
        r.log("SC300 apis|%s" % apis)
        i = t.find("SC300")
        r.log("SC300 data|%s" % re.findall(r'"(\d{4}\.\d{2}\.\d{2})","([\d.,-]+)"', t)[:10])
        r.log("SC300 nuxt|%s" % t[t.find("window.__NUXT__"):t.find("window.__NUXT__") + 1500])
        st, raw = get("https://www.the-lmi.com/november-2026-logistics-managers-index.html")
        txt = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", raw.decode("utf-8", "replace")))
        for k in ("Inventory Costs", "Transportation Prices", "Future", "LMI", "Warehousing Prices"):
            for mm in list(re.finditer(re.escape(k) + r".{0,160}", txt))[:3]:
                r.log("LMI|%s|%s" % (k, mm.group(0)))
        r.ok("done")


if __name__ == "__main__":
    main()
