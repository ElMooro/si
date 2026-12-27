#!/usr/bin/env python3
"""ops 17411 - read-only: the Fed's repo and reverse repo (matched sale-purchase) balances of every Wednesday from June 1996 to
December 2002, read from its own weekly releases (H.4.1 archive), because FRED's lines start on December 18, 2002. For the Fed
Treasury buying page (Khalid Dec 27 17:10 UTC). Writes nothing in AWS; the rows come back in the report."""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from pathlib import Path
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
W = "https://www.federalreserve.gov/releases/h41/%s/"
N = r"([\d,]+)"


def page(d):
    for k in (0, 1, -1, 4, 3, 2):                                  # Thursday, or the next working day after a holiday
        x = d + timedelta(days=k)
        for _ in range(3):
            try:
                with urllib.request.urlopen(urllib.request.Request(W % x.strftime("%Y%m%d"), headers={"User-Agent": "Mozilla/5.0 (compatible; JustHodl-research/1.0)"}), timeout=40) as r:
                    return x, re.sub(r"<[^>]+>", "", r.read().decode("latin-1"))
            except urllib.error.HTTPError as ex:
                if ex.code == 404:
                    break
            except Exception:  # noqa: BLE001
                pass
    return d, None


def read(t, thursday):
    """(Wednesday, repo, net matched sales, of it foreign, reverse repo with dealers), millions; None where the text has no such line"""
    head = t[:t.find("CONSOLIDATED STATEMENT OF CONDITION")]
    wed = re.search(r"\bOn\s+([A-Z][a-z]+ \d{1,2}, \d{4}), the face amount", head)
    day = datetime.strptime(wed.group(1), "%B %d, %Y").date().isoformat() if wed else (thursday - timedelta(days=1)).isoformat()
    if "matched sale" not in head:                                 # the layout of December 19, 2002 on, which FRED holds
        return None
    last = lambda x: int(re.findall(N, x)[-1].replace(",", ""))  # noqa: E731
    rp = [last(x) for x in re.findall(r"Held under repurchase agreements([^\n]*)", head)] + [last(x) for x in re.findall(r"\n\s*Repurchase agreements\s*-+\s*triparty\s*\(\d\)([^\n]*)", head)]
    rv = [last(x) for x in re.findall(r"Reverse repurchase agreements\s*-+\s*triparty\s*\(\d\)([^\n]*)", head)]
    foot = " ".join(head[head.find("the face amount"):].split())
    m = re.search(r"Net of \$ *%s million matched sale-purchase transactions outstanding at the end of the latest statement week,? of which a net of \$ *%s" % (N, N), foot)
    if m:
        ms, fo = m.group(1), m.group(2)
    else:
        m = re.search(r"Net of \$ *%s million \(daily average[^)]*\) and \$ *%s million \(outstanding on Wednesday[^)]*\) matched sale-purchase transactions,? of which \$ *%s million \(daily average\) and \$ *%s" % (N, N, N, N), foot)
        ms, fo = (m.group(2), m.group(4)) if m else (None, None)
    k = lambda v: None if v is None else int(v.replace(",", ""))  # noqa: E731
    return [day, sum(rp) if len(rp) >= 2 else None, k(ms), k(fo), rv[0] if rv else None]


def main():
    from ops_report import report
    days, d = [], date(1996, 6, 27)
    while d <= date(2003, 1, 9):
        days.append(d)
        d += timedelta(days=7)
    with report("ops_17411_h41_weeks") as r:
        with ThreadPoolExecutor(4) as pool:
            got = list(pool.map(page, days))
        rows, bad = [], []
        for want, (x, t) in zip(days, got):
            q = read(t, want) if t else None
            if not q or q[1] is None or q[2] is None:
                bad.append([x.isoformat(), "no page" if not t else q])
                i = (t or "").find("the face amount")
                if t and len(bad) < 14:
                    r.lines += ["```", x.isoformat(), " ".join(t[max(0, i - 200):i + 500].split()) if i > 0 else "(no matched sale line) " + " ".join(t[t.find("Reserve Bank"):][:2600].split()), "```"]
            if q:
                rows.append(q)
        r.log("asked %d, read %d, incomplete %d: %s" % (len(days), len(rows), len(bad), bad[:60]))
        r.lines += ["ROWS " + json.dumps(rows, separators=(",", ":"))]


if __name__ == "__main__":
    main()
