"""watch_plug 1.0.0 (2026-12-27) - his watchlists inside an engine's own score.

Khalid, 2026-12-27: "Next add all the different findings and warning and predictions and plug them in the corresponding engines to enhance them
and make them better and smarter".

The free daily run (scripts/watch_barometers/plug.py) tests every engine with and without his lists and writes data/watch-barometers/plug.json:
for each engine whose own job they made better, what the lists say today and two scales, the engine's own past and the past of the mix. An
engine asks turn() with the value it just worked out and gets the same reading with the lists in it, on its own scale, beside the old one.
Nothing here ever stops an engine: no document, an old one, or a finding that stopped helping, and the engine keeps its own score.

An engine that already takes in the lists itself reads `own` of the engines it builds on, so no list is ever counted twice (own_of)."""
import bisect
import gzip
import json
from datetime import datetime, timezone

VERSION = "1.0.0"
KEY = "data/watch-barometers/plug.json"
BUCKET = "justhodl-dashboard-live"
OLD_DAYS = 6


def num(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool) and x == x and abs(x) != float("inf")


def age_days(doc, now=None):
    try:
        t = datetime.fromisoformat(str(doc["generated_at"]).replace("Z", "+00:00"))
        return ((now or datetime.now(timezone.utc)) - (t if t.tzinfo else t.replace(tzinfo=timezone.utc))).total_seconds() / 86400.0
    except (KeyError, TypeError, ValueError):
        return 1e9


def load(client=None, bucket=BUCKET, now=None):
    """The day's document, or None when it cannot be read or is older than six days."""
    try:
        if client is None:
            import boto3
            client = boto3.client("s3")
        raw = client.get_object(Bucket=bucket, Key=KEY)["Body"].read()
        doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        return doc if isinstance(doc.get("targets"), dict) and age_days(doc, now) <= OLD_DAYS else None
    except Exception:  # noqa: BLE001 - never stops an engine
        return None


def place(grid, v):
    """0 to 100: where v stands on a scale of evenly spaced steps of the past (the lowest first)."""
    n = len(grid) - 1
    a, b = bisect.bisect_left(grid, v), bisect.bisect_right(grid, v)
    if a == b:                                                     # between two steps
        if a == 0:
            return 0.0
        if a > n:
            return 100.0
        lo, hi = grid[a - 1], grid[a]
        return 100.0 * (a - 1 + (v - lo) / (hi - lo)) / n
    return 100.0 * (a + b - 1) / 2.0 / n


def value(grid, p):
    """The other way round: the value that stands at p of 100 on the scale."""
    n = len(grid) - 1
    x = min(max(p, 0.0), 100.0) / 100.0 * n
    i = min(int(x), n - 1)
    return grid[i] + (grid[i + 1] - grid[i]) * (x - i)


def mix(t, p):
    """p, the engine's own place of 100, with the lists' say added: its new place of 100."""
    w = t["share"]
    return place(t["mix"], (1 - w) * (p / 50.0 - 1) + w * t["lean"])


def odds(steps, p):
    return round(value(steps, p), 3) if steps else None


def turn(doc, tid, v=None, p=None, places=1):
    """An engine's reading v (or its place p of 100 in its own past) with and without his lists, or None when they have no part in it:
    {score, own, by, place, own_place, odds, own_odds, usual, share, lists, since, text}."""
    t = ((doc or {}).get("targets") or {}).get(tid)
    if not t or not t.get("on") or not num(t.get("lean")) or not (num(v) or num(p)):
        return None
    try:
        a = place(t["own"], v) if num(v) else float(p)
        b = mix(t, a)
        new = value(t["own"], b) if num(v) else None
        out = {"share": t["share"], "own_place": round(a, 1), "place": round(b, 1), "lists": t.get("lists") or [], "what": t.get("what"),
               "test": t.get("say"), "day": doc.get("day"), "page": "/barometers.html"}
        if num(v):
            out.update(own=v, score=round(new, places), by=round(new - v, places))
        if t.get("odds"):
            out.update(odds=odds(t["odds"]["mix"], b), own_odds=odds(t["odds"]["own"], a), usual=t["odds"]["usual"], hit=t["odds"]["hit"])
        return out
    except (KeyError, TypeError, ValueError, ZeroDivisionError, IndexError):
        return None


def own_of(x, field="score"):
    """The reading of another engine's document without his lists in it."""
    o = (x or {}).get("without_lists")
    return o[field] if isinstance(o, dict) and field in o else (x or {}).get(field)
