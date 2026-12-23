"""ops 15903 - READ-ONLY.  Does EODData's public quote page know each blank INDEX: breadth code (and a few index codes of other
exchanges)?  One page per code, about one a second; the name, the last date and the first history date are written down."""
import html
import json
import pathlib
import re
import sys
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"}
IN = json.loads((pathlib.Path(__file__).with_name("ops_15903_in.json")).read_text())


def ask(url, timeout=12):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
            return r.status, r.geturl(), r.read(3_000_000).decode("utf-8", "replace")
    except Exception as ex:  # noqa: BLE001
        return getattr(ex, "code", None) or type(ex).__name__, "", ""


def main():
    ok = bad = 0
    with report("15903_breadth_index_check") as r:
        r.section("EODData public quote pages, by exact code")
        for c in IN:
            time.sleep(.8)
            s, u, t = ask("https://eoddata.com/stockquote/INDEX/%s.htm" % c)
            p = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", re.sub(r"(?is)<(script|style).*?</\1>", " ", t))))
            n = re.search(r"INDEX,?\s*%s:?\s*([^|\[]{3,70})" % re.escape(c), p)
            d = re.findall(r"\b\d\d [A-Z][a-z]{2} \d{2,4}\b", p)
            f = re.search(r"from ([A-Z][a-z]{2} \d\d?, \d{4})", p)
            ok += bool(d)
            bad = bad + 1 if s != 200 else 0
            r.log("EOD %s | %s | %s | last %s | from %s" % (c, s, n.group(1).strip() if n else None, d[0] if d else None, f.group(1) if f else None))
            if bad >= 6:
                r.log("six refusals in a row: stopped")
                break
        r.kv(asked=len(IN), with_prices=ok)


if __name__ == "__main__":
    main()
