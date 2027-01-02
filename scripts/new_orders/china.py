"""China's official factory survey: the new orders index in the National Bureau of Statistics' own releases (each carries thirteen months)."""
import html
import re

MN = "January February March April May June July August September October November December".split()
BASE = "https://www.stats.gov.cn/english/PressRelease/"


def read(page):
    """{month: new orders index} from one release: the first table that names a new orders index"""
    t = re.sub(r"(?s)<(script|style).*?</\1>", "", page)
    rows = [[re.sub(r"\s+", " ", html.unescape(re.sub("<[^>]+>", "", x))).strip() for x in re.findall(r"(?s)<t[dh][^>]*>(.*?)</t[dh]>", r)] for r in re.findall(r"(?s)<tr[^>]*>(.*?)</tr>", t)]
    out, year, at = {}, None, None
    for i, r in enumerate(rows):
        y = re.match(r"(20\d\d)$", r[0]) if r else None
        if y and not out:
            year = int(y.group(1))
        if at is None:
            k = next((j for j, x in enumerate(r) if re.search(r"(?i)new orders? index", x)), None)
            if k is not None:
                if not re.search("(?i)production", " ".join(r)):
                    return {}
                at = k + 2                           # the head's first two columns (the month and the PMI itself) stand one row higher
            continue
        m = re.match(r"(?:(20\d\d)\s*-?\s*)?(%s)$" % "|".join(MN), r[0]) if r else None
        if not m:
            if out:
                break
            continue
        year = int(m.group(1)) if m.group(1) else year
        if year is None or len(r) <= at:
            return {}
        k = MN.index(m.group(2)) + 1
        if out and k == 1 and not m.group(1):
            year += 1
        try:
            out["%d-%02d" % (year, k)] = float(r[at])
        except ValueError:
            pass
    return out if all(20 < v < 80 for v in out.values()) else {}


def links(page):
    return [BASE + re.sub(r"^\./", "", u) for u, w in re.findall(r'href="([^"]+)"[^>]*>\s*([^<]*)', page) if re.search(r"(?i)purchasing managers.{0,3} index", w)]
