#!/usr/bin/env python3
"""ops 7249 - read only, re-runnable: how far back the SEC's Fails-to-Deliver files go and what shape they have.

Khalid, 2026-12-06: "extend the stock and fund to go all the way back to 1996 im more interest in the visual chart
on number of them failing more than anything im more in gaging stress".

The desk reads the SEC records another engine keeps (125 settlement dates). This op looks at the whole archive:

  1. the SEC's own index page: every file it advertises, by kind and folder, the first and the newest, gaps;
  2. six sample files across the years (first quarter of 2004, the quarter of 16 September 2008, the last quarterly
     file, the first half-month file, one of 2018, the newest): members, columns, control lines, dates, rows a date,
     rows of 10,000 shares or more, prices present;
  3. what the warehouse already keeps of these files.
Nothing is written. No CUSIP is printed (a count or a symbol only). The SEC is asked about eight requests, slowly,
under the fleet's own declared client (aws/shared/edgar.py), which is never printed.
"""
from pathlib import Path
import io
import re
import sys
import time
import urllib.request
import zipfile
from collections import Counter
from html.parser import HTMLParser
from urllib.parse import urljoin

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7249_sec_ftd_history_study"
BUCKET = "justhodl-dashboard-live"
INDEX = "https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data"
HALF = re.compile(r"cnsfails(20[0-9]{2})(0[1-9]|1[0-2])([ab])\.zip$")
QUARTER = re.compile(r"cnsp_sec_fails_(20[0-9]{2})q([1-4])\.zip$")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def client():
    import edgar
    agent = edgar.USER_AGENT

    def ask(url, timeout=90):
        req = urllib.request.Request(url, headers={"User-Agent": agent, "Accept-Encoding": "identity"})
        with urllib.request.urlopen(req, timeout=timeout) as res:
            return res.read()
    return ask


class Links(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.found = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() == "a":
            for k, v in attrs:
                if k.lower() == "href" and v and v.lower().endswith(".zip"):
                    self.found.append(urljoin(INDEX, v))


def look(raw):
    """Shape of one archive: nothing identifying a security is returned but its symbol."""
    out = {"zip_bytes": len(raw), "members": []}
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        for m in z.infolist():
            body = z.read(m)
            enc = "utf-8"
            try:
                text = body.decode("utf-8-sig")
            except UnicodeDecodeError:
                enc, text = "latin-1", body.decode("latin-1")
            lines = text.splitlines()
            t0 = time.time()
            head = lines[0].strip() if lines else ""
            width = Counter()
            dates, big, priced, odd, dup = Counter(), Counter(), Counter(), 0, 0
            seen = set()
            tail = []
            top = {}
            for ln in lines[1:]:
                f = ln.split("|")
                if len(f) < 4 or not re.fullmatch(r"\d{8}", f[0].strip()):
                    if ln.strip():
                        tail.append(ln.strip()[:70])
                    continue
                width[len(f)] += 1
                d, q = f[0].strip(), f[3].strip()
                if not q.isdigit():
                    odd += 1
                    continue
                key = (d, f[1].strip())
                if key in seen:
                    dup += 1
                seen.add(key)
                q = int(q)
                dates[d] += 1
                if q >= 10000:
                    big[d] += 1
                if len(f) >= 6 and f[5].strip() not in ("", "."):
                    priced[d] += 1
                if d not in top or q > top[d][1]:
                    top[d] = (f[2].strip(), q)
            ds = sorted(dates)
            per = sorted(dates.values())
            out["members"].append({
                "name": m.filename, "bytes": m.file_size, "encoding": enc, "lines": len(lines), "header": head, "fields_a_row": dict(width),
                "other_lines": tail[-4:], "odd_quantities": odd, "repeated_date_and_security": dup,
                "dates": len(ds), "first": ds[0] if ds else None, "last": ds[-1] if ds else None,
                "rows_a_date": [per[0], per[len(per) // 2], per[-1]] if per else None,
                "of_10000_or_more_a_date": [min(big.values()), sorted(big.values())[len(big) // 2], max(big.values())] if big else None,
                "rows_under_10000": sum(dates.values()) - sum(big.values()),
                "priced_share": round(sum(priced.values()) / max(1, sum(dates.values())), 3),
                "largest_on_first_date": top.get(ds[0]) if ds else None, "parse_seconds": round(time.time() - t0, 2)})
    return out


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7249 - the SEC's Fails-to-Deliver archive, whole (read only)")
        ask = client()

        r.section("1. what the SEC advertises")
        urls = []
        try:
            page = ask(INDEX)
            p = Links()
            p.feed(page.decode("utf-8", "replace"))
            urls = sorted(set(p.found))
            r.log("index page: %s B, %d zip links" % (format(len(page), ","), len(urls)))
        except Exception as e:  # noqa: BLE001
            r.fail("the index page was not read: %s %s" % (type(e).__name__, clean(e)[:160]))
            return
        halves, quarters, other = {}, {}, []
        for u in urls:
            name = u.rsplit("/", 1)[-1]
            h, q = HALF.search(name), QUARTER.search(name)
            if h:
                halves[(int(h.group(1)), int(h.group(2)), h.group(3))] = u
            elif q:
                quarters[(int(q.group(1)), int(q.group(2)))] = u
            else:
                other.append(u)
        folders = Counter(u.rsplit("/", 1)[0].replace("https://www.sec.gov", "") for u in urls)
        r.log("half-month files: %d (%s .. %s); quarterly files: %d (%s .. %s); other zip links: %d %s" % (
            len(halves), min(halves) if halves else None, max(halves) if halves else None,
            len(quarters), min(quarters) if quarters else None, max(quarters) if quarters else None, len(other), [clean(u)[-80:] for u in other[:6]]))
        r.log("folders: %s" % dict(folders))
        if halves:
            ords = sorted(y * 24 + (m - 1) * 2 + (h == "b") for y, m, h in halves)
            gaps = [(a, b) for a, b in zip(ords, ords[1:]) if b - a != 1]
            r.log("half-month sequence: %d files, gaps %s" % (len(ords), [("%d-%02d%s" % (a // 24, a % 24 // 2 + 1, "ab"[a % 2]), "%d-%02d%s" % (b // 24, b % 24 // 2 + 1, "ab"[b % 2])) for a, b in gaps][:8]))
        if quarters:
            qo = sorted(y * 4 + q - 1 for y, q in quarters)
            r.log("quarter sequence: %d files, gaps %s" % (len(qo), [(a, b) for a, b in zip(qo, qo[1:]) if b - a != 1][:8]))

        r.section("2. six files across the years")
        picks = []
        if quarters:
            picks += [quarters[min(quarters)]]
            picks += [quarters[k] for k in ((2008, 3),) if k in quarters]
            picks += [quarters[max(quarters)]]
        if halves:
            picks += [halves[min(halves)]]
            picks += [halves[k] for k in ((2018, 3, "a"),) if k in halves]
            picks += [halves[max(halves)]]
        for u in picks:
            time.sleep(1.2)
            try:
                t0 = time.time()
                raw = ask(u)
                got = look(raw)
                r.log("%s: %s B in %.1f s" % (u.rsplit("/", 1)[-1], format(got["zip_bytes"], ","), time.time() - t0))
                for m in got["members"]:
                    r.log("    member %s: %s B, %s, %s lines; columns [%s]; fields a row %s" % (m["name"], format(m["bytes"], ","), m["encoding"], format(m["lines"], ","), clean(m["header"])[:110], m["fields_a_row"]))
                    r.log("        dates %s (%s .. %s); rows a date min/middle/max %s; of 10,000 or more %s; rows under 10,000: %s; priced %s; odd quantities %d; repeated %d; parsed in %s s" % (
                        m["dates"], m["first"], m["last"], m["rows_a_date"], m["of_10000_or_more_a_date"], format(m["rows_under_10000"], ","), m["priced_share"], m["odd_quantities"], m["repeated_date_and_security"], m["parse_seconds"]))
                    r.log("        lines that are not rows (last four): %s; largest on the first date: %s" % ([clean(x) for x in m["other_lines"]], m["largest_on_first_date"]))
            except Exception as e:  # noqa: BLE001
                r.fail("%s not read: %s %s" % (u.rsplit("/", 1)[-1], type(e).__name__, clean(e)[:160]))

        r.section("3. what the warehouse keeps of these files")
        for prefix in ("data/sec-ftd-research/", "data/warm/sec-ftd/", "data/warm/sec-ftd-history/", "sec-ftd/"):
            n, size, newest = 0, 0, None
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix, PaginationConfig={"MaxItems": 5000}):
                for o in page.get("Contents") or []:
                    n += 1
                    size += o["Size"]
                    newest = max(newest, o["LastModified"]) if newest else o["LastModified"]
            r.log("%s: %d objects, %s B, newest %s" % (prefix, n, format(size, ","), str(newest)[:19]))
        seen = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="data/warm/", Delimiter="/"):
            for c in page.get("CommonPrefixes") or []:
                if re.search(r"ftd|fail", c["Prefix"], re.I):
                    seen.append(c["Prefix"])
        r.log("folders under data/warm/ named for fails: %s" % seen)


if __name__ == "__main__":
    main()
