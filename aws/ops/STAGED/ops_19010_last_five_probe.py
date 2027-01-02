#!/usr/bin/env python3
"""ops 19010 - read only: where the official numbers for China, Hong Kong and Taiwan can be read from, and which banked series fit other yearly rows."""
from pathlib import Path
import gzip
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME, BUCKET = "ops_19010_last_five_probe", "justhodl-dashboard-live"
LEFT = """Albania Armenia Angola Argentina Australia Azerbaijan Belarus Barbados Bangladesh Bulgaria Brazil Canada Chile Cameroon China Croatia Cyprus Germany Egypt Ecuador Finland Fiji France Georgia Hong|Kong
Indonesia Ireland Israel India Iraq Iran Italy Jordan Kyrgyz Korea Kazakhstan Sri|Lanka Luxembourg Morocco Moldova Montenegro North|Macedonia Mongolia Macau Macao Malta Mauritius Mexico Malaysia Mozambique
New|Zealand Nigeria Nicaragua Panama Peru Philippines Pakistan Poland Qatar Romania Serbia Russia Rwanda Saudi|Arabia Sweden Singapore Senegal El|Salvador Thailand Tajikistan Tunisia Turkey Turkiye Taiwan Ukraine
Uruguay Uzbekistan Vietnam Viet|Nam Kosovo South|Africa Zambia Costa|Rica Algeria United|Kingdom""".replace("|", "_").split()
LEFT = [x.replace("_", " ") for x in LEFT]
UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}


def get(url, t=40):
    s = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=t) as r:
            b = r.read()
            return r.status, b.decode(r.headers.get_content_charset() or "utf-8", "replace"), round(time.time() - s, 1)
    except Exception as e:
        return type(e).__name__ + " " + str(e)[:80], "", round(time.time() - s, 1)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def doc(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report(NAME) as rep:
        for u in ("https://www.stats.gov.cn/english/PressRelease/", "https://www.stats.gov.cn/english/PressRelease/202612/t20261210_1966055.html",
                  "https://www.stats.gov.cn/english/PressRelease/202612/t20261215_1966085.html"):
            c, t, s = get(u)
            print("NBS", c, len(t), s, u)
            if u.endswith("PressRelease/"):
                print("NBSlist", json.dumps(re.findall(r'<a[^>]+href="([^"]+)"[^>]*?(?:title="([^"]*)")?[^>]*>\s*([^<]{8,120})', t)[:60])[:6000])
            else:
                x = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", re.sub(r"(?s)<(script|style).*?</\1>", " ", t)))
                for w in ("year on year", "year-on-year"):
                    for m in list(re.finditer(w, x))[:14]:
                        print("NBStext", x[max(0, m.start() - 170):m.end() + 40])
        for w in ("external merchandise trade aggregate", "retail sales value volume", "index of industrial production", "producer price index", "gross domestic product year-on-year"):
            c, t, s = get("https://data.gov.hk/en-data/api/3/action/package_search?rows=12&q=" + urllib.parse.quote(w))
            try:
                print("HK", w, c, s, json.dumps([[p["name"], p["title"][:110]] for p in json.loads(t)["result"]["results"]])[:2200])
            except Exception as e:
                print("HK", w, c, s, t[:200], e)
        c, t, s = get("https://www.censtatd.gov.hk/api/get.php?id=410-50001&lang=en&full_series=1", 90)
        print("CSD", c, len(t), s, t[:1500])
        print("CSDtail", t[-1800:])
        for f in ("A018101010", "A018101015", "A018102010", "A018103010", "A018203010", "A018201010", "A018301010", "A018302010", "A030102015", "A070101010", "A060101010", "A060201010"):
            c, t, s = get("https://nstatdb.dgbas.gov.tw/dgbasAll/webMain.aspx?sdmx/%s/......&startTime=2025&endTime=2026" % f, 40)
            try:
                d = json.loads(t)["data"]["structure"]
                print("TW", f, s, d.get("name"), json.dumps([[x["id"], [v["id"] + "=" + str(v["name"]) for v in x["values"]][:14]] for x in d["dimensions"]["series"]], ensure_ascii=False)[:1100])
            except Exception as e:
                print("TW", f, c, s, t[:160].replace("\n", " "), str(e)[:60])
        for u in ("https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx?k=dgmain", "https://nstatdb.dgbas.gov.tw/dgbasAll/webMain.aspx?k=engmain"):
            c, t, s = get(u)
            print("TWmenu", c, len(t), s, json.dumps(re.findall(r"funid=(\w+)[^>]*>([^<]{2,60})", t)[:200], ensure_ascii=False)[:5000], t[:300].replace("\n", " "))
        lib = doc("data/library/x/search.json.gz")
        lib = lib if isinstance(lib, list) else lib.get("rows") or []
        n = 0
        for r in lib:
            nm = str(r[1])
            if r[3] in ("M", "Q") and str(r[5]) >= "2026-08" and len(nm) < 170 and re.search(r"produc\w* price|wholesale price|factory price|industrial (production|output)|manufacturing (production|output)|retail", nm, re.I) \
                    and any(re.search(r"\b" + c + r"\b", nm) or c.lower().replace(" ", "-") in str(r[0]) for c in LEFT):
                n += 1
                print("lib", json.dumps(r[:6] + r[8:9], ensure_ascii=False)[:250])
        rep.kv(lib=n)
    print("GREEN")


if __name__ == "__main__":
    main()
