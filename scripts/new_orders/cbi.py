"""UK factory order books in the CBI's own monthly press releases: the balance the Confederation of British Industry states in words each month
(per cent of factories calling order books above normal less per cent calling them below).  one page a day is read; the older months are in seed.json."""
import html
import re

MN = "January February March April May June July August September October November December".split()
N = r"([+-]?\d{1,2})\s?%"


def plain(page):
    t = re.sub(r"(?s)<script.*?</script>|<style.*?</style>", " ", page)
    t = html.unescape(re.sub(r"<[^>]+>", " ", t))
    for x in "\u2212\u2013\u2011\u2010\u2014":
        t = t.replace(x, "-")
    return re.sub(r"\s+", " ", t)


def before(m):
    y, k = int(m[:4]), int(m[5:]) - 1
    return "%d-%02d" % (y - (k == 0), k or 12)


def read(page):
    """{month: balance}: the month of the release and, when it names it, the month before"""
    t = plain(page)
    t = t[max(0, t.find("Not yet a member")):]           # the menu above the text carries dates of coming events
    d = re.search(r"\b(\d{1,2}) (%s) (20\d\d)\b" % "|".join(MN), t)
    if not d:
        return {}
    now = "%s-%02d" % (d.group(3), MN.index(d.group(2)) + 1)
    for q in re.finditer(r"(?i)(?<!export )(?<!export and total )(?:(?:total )?order books|total new orders were (?:above|below))", t[d.end():]):
        s = t[d.end():][q.end():q.end() + 240]
        s = re.split(r"(?i)long[- ]run average|export order|stock", s)[0]
        a = re.search(N + r"[^%]{0,14}?\bfrom " + N, s)
        if not a:
            a = re.search(r"\(" + N + r"\)[^%]{0,60}\(" + N + r" in \w+\)", s) or re.search(r"(?:to|at|of|in \w+) \(?" + N + r"\)? ?\(?from " + N, s)
        a = a or re.search(r"^ \(" + N + r"\)[^%]{0,60}\(" + N, s)
        if a:
            w = re.match(r"[^)]{0,3} in (%s)" % "|".join(MN), s[a.end():])
            old = before(now)
            if w:                                       # the quarterly release compares with three months earlier
                k = MN.index(w.group(1)) + 1
                old = "%d-%02d" % (int(now[:4]) - (k > int(now[5:])), k)
            return {now: float(a.group(1)), old: float(a.group(2))}
        a = re.search(r"in %s \(" % d.group(2) + N, s) or re.search(r"giving a balance of " + N, s)
        if a:
            return {now: float(a.group(1))}
    return {}


def links(page):
    """the press releases on one page of the media centre that are about this survey"""
    return list(dict.fromkeys(u for u in re.findall(r'href="?(/media-centre/articles/[^"\s>]+)', page) if re.search("industrial-trends|order-book|manufactur", u)))
