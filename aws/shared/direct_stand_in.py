"""direct_stand_in - FRED first, the publisher's own number when FRED is missing or late (Khalid, 2026-12-24: "Keep fred
and also get those numbers from their main sources directly").

`import direct_stand_in` at the top of an engine that asks FRED. Every other address passes straight through, and FRED is
still asked first. Two things change:

  missing   FRED does not answer (429, 5xx, no connection): the same series as its publisher gives it, read from
            data/warm/direct/s/<FRED id>.json.gz, in FRED's own answer shape.
  late      FRED answers, but the publisher already has newer readings: data/direct-late.json (one small file, read once
            per start) names those rows and they are added at the end.
  stopped   FRED's copy ended months ago and the publisher goes on (revised since, so its numbers are not FRED's old ones):
            the same file marks it "whole" and the publisher's own history answers, never glued to FRED's.

justhodl-direct-sources writes both files. A series stands in only while its last comparison with FRED found the same
numbers ("ok" in the file), so a rebased or redefined series never slips in. Questions the stored readings can't answer
exactly (vintages, other frequencies, other file types) keep FRED's own answer or error. An answer that holds direct
numbers says so in "_direct". Never raises on import and never hides an error it can't replace."""
import gzip
import io
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SERIES, LATE = "data/warm/direct/s/%s.json.gz", "data/direct-late.json"
API, GRAPH = "api.stlouisfed.org/fred/series/observations", "fred.stlouisfed.org/graph/fredgraph.csv"
KNOWN = {"series_id", "api_key", "file_type", "limit", "sort_order", "observation_start", "observation_end", "offset", "units"}
UNITS = {"lin", "chg", "pch", "ch1", "pc1"}
_real, _s3, _late, _seen = urllib.request.urlopen, None, None, {}


class Answer(io.BytesIO):
    """what urlopen returns, as far as the engines use it."""
    status = code = 200
    reason = msg = "OK"

    def __init__(self, body, url):
        super().__init__(body)
        self.url = url
        self.headers = {"Content-Type": "application/json" if API in url else "text/csv", "Content-Length": str(len(body))}

    def getcode(self):
        return 200

    def geturl(self):
        return self.url

    def info(self):
        return self.headers

    def getheader(self, name, default=None):
        return self.headers.get(name, default)


def _get(key):
    global _s3
    if _s3 is None:
        import boto3
        _s3 = boto3.client("s3", region_name="us-east-1")
    b = _s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def read(sid):
    """the stored direct series, or None when there is none or it did not match FRED at the last comparison."""
    if sid not in _seen:
        try:
            d = _get(SERIES % sid)
            _seen[sid] = d if d.get("ok") and d.get("obs") else None
        except Exception:  # noqa: BLE001
            _seen[sid] = None
    return _seen[sid]


def late():
    global _late
    if _late is None:
        try:
            _late = _get(LATE).get("series") or {}
        except Exception:  # noqa: BLE001
            _late = {}
    return _late


def _reaches(d, start, asked=None):
    """a publisher's file that starts later than FRED's history answers only questions it holds whole."""
    return not d.get("short") or start >= d["obs"][0][0] or (asked is not None and asked <= len(d["obs"]) - 13)


def _shift(day, months):
    y, m = int(day[:4]), int(day[5:7]) - months
    while m < 1:
        y, m = y - 1, m + 12
    return "%04d-%02d%s" % (y, m, day[7:])


def transform(obs, units):
    if units == "lin":
        return obs
    if units in ("chg", "pch"):
        prev = [None] + obs[:-1]
    else:
        at = dict(map(tuple, obs))
        prev = [(None, at[_shift(d, 12)]) if _shift(d, 12) in at else None for d, _ in obs]
    out = []
    for (d, v), p in zip(obs, prev):
        if p is None or (units in ("pch", "pc1") and not p[1]):
            continue
        out.append([d, v - p[1] if units in ("chg", "ch1") else (v / p[1] - 1) * 100])
    return out


def answer(url, why="FRED did not answer"):
    """FRED's answer to this address, built from the publisher's readings; None when they can't answer it exactly."""
    u = urllib.parse.urlparse(url)
    q = dict(urllib.parse.parse_qsl(u.query))
    if GRAPH in url:
        sid = q.get("id", "")
        d = read(sid) if sid and "," not in sid and set(q) <= {"id", "cosd", "coed"} else None
        if not d or not _reaches(d, q.get("cosd", "")):
            return None
        rows = [o for o in d["obs"] if q.get("cosd", "") <= o[0] <= q.get("coed", "9999")]
        return Answer(("observation_date,%s\n" % sid + "".join("%s,%s\n" % (a, repr(b)) for a, b in rows)).encode(), url)
    units = q.get("units", "lin")
    if set(q) - KNOWN or q.get("file_type") != "json" or units not in UNITS:
        return None
    d = read(q.get("series_id", ""))
    if not d or (units in ("ch1", "pc1") and d.get("freq") not in ("M", "Q", "A")):
        return None
    try:
        limit, off = int(q.get("limit", 100000)), int(q.get("offset", 0))
    except ValueError:
        return None
    a, b = q.get("observation_start", "1776-07-04"), q.get("observation_end", "9999-12-31")
    if not _reaches(d, a, limit + off if q.get("sort_order") == "desc" and "observation_end" not in q else None):
        return None
    rows = [o for o in transform(d["obs"], units) if a <= o[0] <= b]
    if q.get("sort_order", "asc") == "desc":
        rows = rows[::-1]
    today = time.strftime("%Y-%m-%d")
    doc = {"realtime_start": today, "realtime_end": today, "observation_start": a, "observation_end": b, "units": units, "output_type": 1, "file_type": "json",
           "order_by": "observation_date", "sort_order": q.get("sort_order", "asc"), "count": len(rows), "offset": off, "limit": limit,
           "observations": [{"realtime_start": today, "realtime_end": today, "date": x, "value": repr(round(v, 9))} for x, v in rows[off:off + limit]],
           "_direct": {"why": why, "source": d.get("source"), "series": d.get("native")}}
    return Answer(json.dumps(doc).encode(), url)


def instead(url):
    """the publisher's whole history for a series whose copy at FRED has stopped; None for every other question."""
    q = dict(urllib.parse.parse_qsl(urllib.parse.urlparse(url).query))
    x = late().get(q.get("series_id") or q.get("id") or "")
    return answer(url, "FRED's copy has stopped") if x and x.get("whole") else None


def add_late(url, body):
    """FRED's own answer with the publisher's newer rows at its end; the same bytes when there is nothing to add."""
    q = dict(urllib.parse.parse_qsl(urllib.parse.urlparse(url).query))
    x = late().get(q.get("series_id", ""))
    if not x or set(q) - KNOWN or q.get("units", "lin") != "lin" or q.get("file_type") != "json" or q.get("offset", "0") != "0":
        return body
    try:
        doc = json.loads(body)
        obs, desc, limit = doc["observations"], q.get("sort_order", "asc") == "desc", int(q.get("limit", 100000))
    except (ValueError, KeyError, TypeError):
        return body
    if not obs or (not desc and len(obs) >= limit):
        return body
    last = max(o["date"] for o in obs)
    if last < x.get("after", "9999") or not x.get("rows"):          # the end of the answer isn't FRED's end: leave it
        return body
    known = {o["date"] for o in obs if o.get("value") not in (None, "", ".")}
    end = q.get("observation_end", "9999-12-31")
    new = [r for r in x["rows"] if r[0] > x["after"] and r[0] not in known and r[0] <= end]
    if not new:
        return body
    dates = {r[0] for r in new}
    obs = [o for o in obs if o["date"] not in dates]
    t = obs[-1] if obs else {}
    obs += [{"realtime_start": t.get("realtime_start"), "realtime_end": t.get("realtime_end"), "date": a, "value": repr(b)} for a, b in new]
    obs.sort(key=lambda o: o["date"], reverse=desc)
    doc.update(observations=obs[:limit], count=int(doc.get("count") or 0) + len(new),
               _direct={"why": "FRED has not published these yet", "source": x.get("source"), "rows": len(new)})
    return json.dumps(doc).encode()


def urlopen(req, *a, **k):
    url = req if isinstance(req, str) else getattr(req, "full_url", "")
    if API not in url and GRAPH not in url:
        return _real(req, *a, **k)
    for i in (0, 1):
        try:
            r = _real(req, *a, **k)
            break
        except Exception as e:  # noqa: BLE001
            code = getattr(e, "code", None)
            if code is not None and code != 429 and code < 500:
                raise
            if i == 0:
                time.sleep(1.5)
                continue
            try:
                got = answer(url)
            except Exception:  # noqa: BLE001
                got = None
            if got is None:
                raise
            print("[direct] FRED did not answer for %s: the publisher's own number is used" % urllib.parse.parse_qs(urllib.parse.urlparse(url).query).get("series_id", ["?"])[0])
            return got
    if not late():
        return r
    try:
        got = instead(url)
    except Exception:  # noqa: BLE001
        got = None
    if got is not None:
        return got
    if API not in url:
        return r
    q = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
    if (q.get("series_id") or [""])[0] not in late():
        return r
    body = r.read()
    try:
        return Answer(add_late(url, body), url)
    except Exception:  # noqa: BLE001
        return Answer(body, url)


def install():
    global _real
    if urllib.request.urlopen is not urlopen:
        _real = urllib.request.urlopen
        urllib.request.urlopen = urlopen


install()
