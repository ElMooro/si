"""The industry's money market fund figures beyond its weekly release page, for justhodl-money-fund-flows (Khalid, 2026-12-30: "add
inflows and outflows in and out of the money market fund").

Three small official files of the Investment Company Institute, read at most four times a week by the ICI release lane:
  the weekly workbook (the newest twenty weeks of assets by kind of fund);
  the monthly release (net new cash flow: money in less money out, without the interest that stays in the funds);
  the fact book's yearly tables 38 and 39 (net new cash flow and reinvested dividends since 1984), once a year.
Kept merged in the private bank money-fund-flows-bank/v1/ici.json.gz. ICI's terms allow personal use with its name on it, not
passing the tables on: nothing of it goes into the repository or a log."""
import base64
import gzip
import io
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-money-fund-flows/source"))
import mf_read as R  # noqa: E402

BUCKET, KEY = "justhodl-dashboard-live", "money-fund-flows-bank/v1/ici.json.gz"
HOME, BOOK, RELEASE = "https://www.ici.org/research/stats/mmf", "https://www.ici.org/mm_summary_data_%d.xls", "https://www.ici.org/research/stats/trends_%s"
FACTS = "https://icifactbook.org/xls/%02d-fb-table-%d.xlsx"
GET = "async (u) => { const r = await fetch(u); const b = new Uint8Array(await r.arrayBuffer()); let s = ''; for (let i = 0; i < b.length; i += 8192) s += String.fromCharCode.apply(null, b.subarray(i, i + 8192)); return [r.status, btoa(s)]; }"


def cells_xls(raw):
    import xlrd
    w = xlrd.open_workbook(file_contents=raw).sheets()[0]
    return [w.row_values(i) for i in range(w.nrows)]


def cells_xlsx(raw):
    import openpyxl
    return [["" if c is None else c for c in r] for r in openpyxl.load_workbook(io.BytesIO(raw), data_only=True).worksheets[0].iter_rows(values_only=True)]


def merge(old, weeks=None, release=None, new=None, left=None):
    """the kept bank with today's readings in it: a newer reading of the same week, month or year replaces the older one"""
    out = {"weeks": [], "months": dict((old or {}).get("months") or {}), "release": (old or {}).get("release"), "new": dict((old or {}).get("new") or {}), "left": dict((old or {}).get("left") or {})}
    by = {w["d"]: w for w in (old or {}).get("weeks") or []}
    by.update({w["d"]: w for w in weeks or []})
    out["weeks"] = [by[d] for d in sorted(by)]
    if release:
        out["months"][release["m"]] = release["all"]["month"]
        y, m = int(release["m"][:4]), int(release["m"][5:7]) - 1
        out["months"]["%d-%02d" % ((y, m) if m else (y - 1, 12))] = release["all"]["before"]
        if not out["release"] or release["m"] >= out["release"]["m"]:
            out["release"] = release
    out["new"].update(new or {})
    out["left"].update(left or {})
    return out


def book(url, tries=5):
    """the fact book's server drops about every second connection: the same small file is asked for again after a pause"""
    for k in range(tries):
        try:
            with urllib.request.urlopen(url, timeout=40) as r:
                return r.read()
        except urllib.error.HTTPError:
            raise
        except OSError:
            if k == tries - 1:
                raise
            time.sleep(4 * (k + 1))


def acquire(old, now, log=print):
    """asks for the workbook and the monthly release in Chrome (ici.org refuses other clients), and for the yearly tables when last year's is missing"""
    from playwright.sync_api import sync_playwright
    got = {}
    with sync_playwright() as p:
        try:
            browser = p.chromium.launch(channel="chrome", headless=True)
        except Exception:  # noqa: BLE001
            browser = p.chromium.launch(headless=True)
        page = browser.new_context(viewport={"width": 1366, "height": 900}, locale="en-US").new_page()
        try:
            page.goto(HOME, wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(1500)
            for year in (now.year, now.year - 1):
                status, b = page.evaluate(GET, BOOK % year)
                raw = base64.b64decode(b)
                if status == 200 and raw[:4] == b"\xd0\xcf\x11\xe0":
                    got["weeks"] = R.workbook_weeks(cells_xls(raw))
                    break
            log(json.dumps({"workbook_weeks": len(got.get("weeks") or []), "newest": (got.get("weeks") or [{}])[-1].get("d")}))
        except Exception as ex:  # noqa: BLE001 - each part on its own: the kept copy stays
            log(json.dumps({"workbook": type(ex).__name__, "why": str(ex)[:120]}))
        try:
            y, m = (now.year, now.month - 1) if now.month > 1 else (now.year - 1, 12)
            page.goto(RELEASE % ("%02d_%02d" % (m, y % 100)), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(1500)
            text = page.evaluate("() => (document.querySelector('main') || document.body).innerText")
            if "Net New Cash Flow" not in text:                        # last month's is not out yet: the page before it is still the newest
                y, m = (y, m - 1) if m > 1 else (y - 1, 12)
                page.goto(RELEASE % ("%02d_%02d" % (m, y % 100)), wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(1500)
                text = page.evaluate("() => (document.querySelector('main') || document.body).innerText")
            got["release"] = R.monthly_release(text)
            log(json.dumps({"release": got["release"]["m"]}))
        except Exception as ex:  # noqa: BLE001
            log(json.dumps({"release": type(ex).__name__, "why": str(ex)[:120]}))
        browser.close()
    if str(now.year - 1) not in ((old or {}).get("new") or {}) or str(now.year - 1) not in ((old or {}).get("left") or {}):
        for edition in (now.year, now.year - 1):                       # the edition of a year holds the year before; it comes out in spring
            for table, part, cols in ((38, "new", {"flow": 1}), (39, "left", {"paid": 1, "reinvested": 5})):
                if part in got or (edition != now.year and (old or {}).get(part)):
                    continue
                try:
                    v = R.book_years(cells_xlsx(book(FACTS % (edition % 100, table))), cols)
                    if len(v) >= 40:
                        got[part] = v
                        log(json.dumps({"table": table, "edition": edition, "years": len(v)}))
                except Exception as ex:  # noqa: BLE001
                    log(json.dumps({"table": table, "edition": edition, "status": type(ex).__name__}))
    return got


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    try:
        old = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()))
    except s3.exceptions.NoSuchKey:
        old = {}
    got = acquire(old, datetime.now(timezone.utc))
    if not got:
        raise SystemExit("nothing came: the kept copy stays")
    doc = merge(old, got.get("weeks"), got.get("release"), got.get("new"), got.get("left"))
    if doc != old:
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=gzip.compress(json.dumps(doc, separators=(",", ":")).encode()), ContentType="application/gzip")
    print(json.dumps({"kept_weeks": len(doc["weeks"]), "kept_months": len(doc["months"]), "years": len(doc["new"]), "changed": doc != old}))


if __name__ == "__main__":
    main()
