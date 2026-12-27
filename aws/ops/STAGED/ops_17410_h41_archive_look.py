#!/usr/bin/env python3
"""ops 17410 - read-only: do the Fed's own weekly releases of 1996 to 2002 (H.4.1 archive) hold repo and matched sale balances from
before the series on FRED begin, for the Fed Treasury buying page (Khalid Dec 27 17:10 UTC). Writes nothing in AWS."""
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "STAGED"))
from ops_17500_repo_lab_survey import get  # noqa: E402

W = "https://www.federalreserve.gov/releases/h41/"


def main():
    from ops_report import report
    with report("ops_17410_h41_archive_look") as r:
        t = get(W, tries=1).decode("utf-8", "replace")
        links = re.findall(r'href="([^"]*h41[^"]*|/?\d{8}[^"]*)"', t, re.I)
        r.log("front %d; links %s" % (len(t), links[:12]))
        years = sorted({x for x in re.findall(r"(?:19|20)\d{6}", t)})
        r.log("dates on the page %d: %s .. %s" % (len(years), years[:5], years[-3:]))
        for u in ("default.htm", "releasedates.htm", "19960620/", "19960627/", "19961226/", "19980604/", "20010913/", "20010920/", "20011227/", "20021205/", "20021219/"):
            b = get(W + u, tries=1)
            r.log("%s %d %s" % (u, len(b), b[:80]))
        for u in ("19961226/", "20010920/", "20021205/"):
            t = re.sub(r"<[^>]+>", "", get(W + u, tries=1).decode("latin-1"))
            r.lines += ["```", u, t[:7000], "```"]


if __name__ == "__main__":
    main()
