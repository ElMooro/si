"""One day of the world's headlines (GDELT's free 15-minute files) down to the business, market and big national press, and who they name.

GDELT's Global Knowledge Graph gives every article it reads one line: field 4 is the site, field 5 the address, and the page's own title
sits in the last field. Pure apart from fetch(), which asks data.gdeltproject.org for the day's 96 files.
"""
import io
import re
import urllib.error
import urllib.request
import zipfile

import wh_names as N

HOST = "http://data.gdeltproject.org/gdeltv2/"
TITLE = re.compile(r"<PAGE_TITLE>(.*?)</PAGE_TITLE>")
UA = "JustHodl.AI research reader"
SHOW = 4                         # example headlines kept per name
MAX_ZIP = 60_000_000


def stamps(day):
    """'2026-12-30' -> the day's 96 file stamps"""
    d = day.replace("-", "")
    return ["%s%02d%02d00" % (d, h, m) for h in range(24) for m in (0, 15, 30, 45)]


def read_file(raw):
    """one zipped file -> [[site, title, address]] of the sites we count"""
    z = zipfile.ZipFile(io.BytesIO(raw))
    out = []
    with z.open(z.namelist()[0]) as fh:
        for line in io.TextIOWrapper(fh, "utf-8", "replace"):
            f = line.split("\t", 5)
            if len(f) < 6 or f[3] not in N.OUTLETS:
                continue
            m = TITLE.search(line)
            if m:
                out.append([f[3], m.group(1), f[4]])
    return out


def fetch(stamp, tries=3):
    """-> rows, or None when the file can't be had (GDELT skips a few)"""
    for _ in range(tries):
        try:
            req = urllib.request.Request(HOST + stamp + ".gkg.csv.zip", headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=40) as r:
                raw = r.read(MAX_ZIP)
            return read_file(raw)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
        except Exception:  # noqa: BLE001 - asked again
            pass
    return None


def one_day(parts):
    """the day's files -> each different headline once, the first site that ran it kept"""
    seen, out = set(), []
    for rows in parts:
        for site, title, url in rows or []:
            t = N.tidy(title)
            k = N.key_of(t)
            if len(k) < 12 or k in seen or N.JUNK.search(t):
                continue
            seen.add(k)
            out.append([site, t[:240], url if url.startswith("http") and len(url) < 400 else ""])
    return out


def count(rows, stocks, funds):
    """rows of one day, a name finder for companies, one for funds -> {n, s, f, t, x}: how many headlines name each, and a few of them"""
    s, f, t, x = {}, {}, {}, {}

    def put(d, kind, k, row, many):
        d[k] = d.get(k, 0) + 1
        x.setdefault(kind + k, []).append((many, len(x.get(kind + k, ())), row))
    for row in rows:
        named, held = stocks.find(row[1]), funds.find(row[1])
        for k in named:
            put(s, "s:", k, row, len(named))
        for k in held:
            put(f, "f:", k, row, len(held))
        for k in N.themes_of(row[1]):
            put(t, "t:", k, row, 1)
    # the headlines kept are the ones about this name before the ones that list ten, one a site
    for k, l in x.items():
        out, sites = [], set()
        for many, _, row in sorted(l, key=lambda z: z[:2]):
            if row[0] not in sites and len(out) < SHOW:
                sites.add(row[0])
                out.append([row[0], row[1], row[2], many])
        x[k] = out
    return {"n": len(rows), "s": s, "f": f, "t": t, "x": x}
