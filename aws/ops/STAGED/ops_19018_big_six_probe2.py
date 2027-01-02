"""ops 19018 - read only: the UK's output price series, India's wholesale prices in the ministry's own data service, the Bank of Korea's release. Writes nothing."""
import json
import re
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source")]
NAME = "ops_19018_big_six_probe2"
UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}


def raw(url, timeout=60):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
        return r.read()


def main():
    import yearly_web as W
    from ops_report import report

    def uk():
        for c in ("gb7s", "k646", "gb7p", "k22l"):
            for tail in ("ppi", "ppi/data"):
                u = "https://www.ons.gov.uk/economy/inflationandpriceindices/timeseries/%s/%s" % (c, tail)
                try:
                    b = raw(u)
                    if b[:1] == b"{":
                        d = json.loads(b)
                        print("uk", u, d["description"].get("title"), d["description"].get("releaseDate"), [(m["date"], m["value"]) for m in d.get("months", [])[-7:]])
                    else:
                        t = W.words(b.decode("utf-8", "replace"))
                        print("uk", u, len(b), t[:200])
                except Exception as e:
                    print("uk", u, type(e).__name__, str(e)[:100])
        try:
            t = raw("https://www.ons.gov.uk/file?uri=/economy/inflationandpriceindices/datasets/producerpriceindex/current/ppi.csv", 120).decode("utf-8", "replace").splitlines()
            import csv
            rows = list(csv.reader(t))
            print("uk csv", len(rows), len(rows[0]), rows[1][:3], rows[-1][:3])
            for i, n in enumerate(rows[0]):
                if re.search(r"output|manufactured products", n, re.I) and re.search(r"rate|12|year|%|growth", n, re.I) and rows[-1][i]:
                    print("uk col", rows[1][i], n[:160], [(r[0], r[i]) for r in rows[-7:]])
        except Exception as e:
            print("uk csv", type(e).__name__, str(e)[:150])

    def india():
        for u in ("https://api.mospi.gov.in/api/wpi/getWpiRecords?base_year=2022-23&year=2026&limit=20", "https://api.mospi.gov.in/api/wpi/getWpiRecords?base_year=2011-12&year=2026&limit=20", "https://api.mospi.gov.in/api/wpi/getWpiRecords?limit=10",
                  "https://api.mospi.gov.in/api/wpi/getWpiData?limit=10", "https://api.mospi.gov.in/api/wpi/getWPIIndex?limit=10", "https://api.mospi.gov.in/api/ppi/getPpiRecords?limit=10",
                  "https://pib.gov.in/RssMain.aspx?ModId=6&Lang=1&Regid=3", "https://pib.gov.in/allRel.aspx", "https://www.pib.gov.in/ViewRss.aspx"):
            try:
                t = raw(u).decode("utf-8", "replace")
                print("in", u, len(t), t[:900].replace("\n", " ") if "mospi" in u else [x[:200] for x in re.findall(r"<item>(.*?)</item>", t, re.S)[:3]] or t[:200])
            except Exception as e:
                print("in", u, type(e).__name__, str(e)[:120])

    def korea():
        for u in ("https://www.bok.or.kr/eng/bbs/E0000634/view.do?nttId=11068051&menuNo=400423", "https://www.bok.or.kr/eng/singl/newsDataEng/list.do?menuNo=400423&searchCnd=1&searchKwd=Producer", "https://www.bok.or.kr/eng/bbs/E0000634/list.do?menuNo=400423&searchCnd=1&searchKwd=Producer"):
            try:
                p = raw(u).decode("utf-8", "replace")
                t = W.words(p)
                print("kr", u, len(p), [t[max(0, m.start() - 80):m.end() + 700] for m in list(re.finditer(r"Producer Price", t))[:3]], re.findall(r'href="([^"]*(?:fileDown|\.pdf|\.xls|download)[^"]*)"', p, re.I)[:8], re.findall(r'href="([^"]*view\.do\?nttId[^"]*)"', p)[:12])
            except Exception as e:
                print("kr", u, type(e).__name__, str(e)[:120])
    with report(NAME) as rep:
        with ThreadPoolExecutor(3) as p:
            list(p.map(lambda f: f(), (uk, india, korea)))
        rep.kv(done=1)
    print("GREEN")


if __name__ == "__main__":
    main()
