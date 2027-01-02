"""ops 19019 - read only: the table file of the Bank of Korea's newest producer price release, and the UK's yearly change. Writes nothing."""
import io
import json
import re
import sys
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source")]
NAME = "ops_19019_korea_release"


def raw(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}), timeout=60) as r:
        return r.read()


def main():
    import yearly_web as W
    from ops_report import report
    with report(NAME) as rep:
        d = json.loads(raw("https://www.ons.gov.uk/economy/inflationandpriceindices/timeseries/gb7s/ppi/data"))
        o = {m["date"]: float(m["value"]) for m in d["months"]}
        print("uk", [(k, round((v / o["%d %s" % (int(k[:4]) - 1, k[5:])] - 1) * 100, 2)) for k, v in list(o.items())[-9:]])
        home = raw("https://www.bok.or.kr/eng/main/main.do").decode("utf-8", "replace")
        for h, x in re.findall(r'<a[^>]+href="([^"]*E0000634/view\.do[^"]*)"[^>]*>(.*?)</a>', home, re.S):
            print("home", h, W.words(x)[:100])
        page = raw("https://www.bok.or.kr/eng/bbs/E0000634/view.do?nttId=11068051&menuNo=400423").decode("utf-8", "replace")
        links = re.findall(r'<a[^>]+href="(/fileSrc/[^"]+)"[^>]*>(.*?)</a>', page, re.S)
        print("files", [(h, W.words(x)[:120]) for h, x in links])
        for h, x in links:
            b = raw(urllib.parse.urljoin("https://www.bok.or.kr/", h))
            print("file", h, len(b), b[:4])
            if b[:2] == b"PK" and b"xl/workbook.xml" in b:
                z = zipfile.ZipFile(io.BytesIO(b))
                names = z.namelist()
                strings = [re.sub(r"<[^>]+>", "", s) for s in re.findall(r"<si>(.*?)</si>", z.read("xl/sharedStrings.xml").decode("utf-8"), re.S)] if "xl/sharedStrings.xml" in names else []
                print("sheets", re.findall(r'<sheet [^>]*name="([^"]+)"', z.read("xl/workbook.xml").decode("utf-8")))
                for n in [n for n in names if n.startswith("xl/worksheets/sheet")][:4]:
                    t = z.read(n).decode("utf-8")
                    for row in re.findall(r"<row [^>]*>(.*?)</row>", t, re.S)[:22]:
                        cells = re.findall(r'<c r="([A-Z]+\d+)"([^>]*)>(.*?)</c>', row, re.S)
                        print("x", n[-10:], [(c, strings[int(re.search(r"<v>(.*?)</v>", v)[1])][:40] if 't="s"' in a else re.search(r"<v>(.*?)</v>", v)[1][:9]) for c, a, v in cells if "<v>" in v][:18])
        rep.kv(done=1)
    print("GREEN")


if __name__ == "__main__":
    main()
