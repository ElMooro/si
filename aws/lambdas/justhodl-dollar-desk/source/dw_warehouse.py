"""The Dollar desk's readers.  It reads the site's own bucket and nothing else: no provider is asked.

  data/warm/fmp/historical-price-eod-full/<SYMBOL>.json.gz   daily rows {date, close, ...}, written by the FMP price bank
                                                             (justhodl-fmp-bank) each evening about 22:45 UTC
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date
import gzip
import json

import gm_math as M

FMP_ROOT = "data/warm/fmp/historical-price-eod-full/"
SPIKE = 2.0            # a one-day move of at least this many percent ...
UNDONE = 0.25          # ... that the next close takes back to within this share of it, is a bad print, not a session


class Store:
    """The bucket, read only.  Every read is counted so a run can say what it read."""

    def __init__(self, s3, bucket):
        self.s3, self.bucket, self.reads, self.missing = s3, bucket, 0, []

    def raw(self, key):
        body = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        self.reads += 1
        return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body

    def get(self, key):
        return json.loads(self.raw(key))

    def optional(self, key):
        try:
            return self.get(key)
        except Exception as exc:                            # noqa: BLE001 - a series that is not there is named, never guessed
            self.missing.append("%s (%s)" % (key, type(exc).__name__))
            return None


def price_key(symbol):
    return FMP_ROOT + "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in str(symbol)) + ".json.gz"


def weekday_series(doc, invert=False):
    """[(date, close)] oldest first from a price-bank document, Saturdays and Sundays left out.  Pure.

    The currency market's week opens on Sunday evening and the bank keeps that stub as a bar of its own (and now and then
    a Saturday one).  A day's move is measured from one full session to the next, so the stubs are not sessions."""
    rows = doc if isinstance(doc, list) else (doc or {}).get("rows") or (doc or {}).get("historical") or (doc or {}).get("data") or []
    series = M.clean([(x.get("date"), x.get("close")) for x in rows if isinstance(x, dict)], invert=invert)
    return [(d, v) for d, v in series if date.fromisoformat(d).weekday() < 5]


def despike(series, least=SPIKE, undone=UNDONE):
    """(series without bad prints, [the days left out]).  Pure.

    A bad print is a close that jumps by `least` percent or more and is taken back by the very next close: the quote
    flipped to another source for a day.  The last close has no next one and is never dropped."""
    if len(series) < 3:
        return list(series), []
    keep, dropped, i = [series[0]], [], 1
    while i < len(series):
        d, v = series[i]
        if i + 1 < len(series):
            before, after = keep[-1][1], series[i + 1][1]
            move = (v / before - 1.0) * 100.0
            if abs(move) >= least and abs((after / before - 1.0) * 100.0) <= undone * abs(move):
                dropped.append(d)
                i += 1
                continue
        keep.append((d, v))
        i += 1
    return keep, dropped


def load(store, symbols, threads=16):
    """{symbol: raw document} for the symbols the bank holds; a symbol it lacks is absent (and named in store.missing)."""
    def one(sym):
        return sym, store.optional(price_key(sym))

    with ThreadPoolExecutor(max_workers=threads) as pool:
        return {sym: doc for sym, doc in pool.map(one, symbols) if doc is not None}
