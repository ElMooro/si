"""A US stock or fund whose chart bank stopped, carried on to the last finished session from the end-of-day bank.

Found 2026-12-22: 153 names (SOXX and ITA since their 3-for-1 splits on Nov 5, many stocks since Dec 11) had stopped banks, and
today's forming bar was joined straight onto them. A chart then jumped from Nov 4 to today, a 3-for-1 split read as a 67% crash,
and "one month" on every page that counts bars was really two or three.

The missing sessions come from data/warm/polygon-full/eod/<T>.json.gz (every US stock and fund, folded each night). They are
joined only where both banks give the same close on the last shared session, and an older history is put on the new share basis
only for a split in Polygon's own split list that also shows in the prices. Anything else is left as it was, with no bar joined on.
"""
import gzip
import json
import math
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
EOD = "data/warm/polygon-full/eod/%s.json.gz"
SPLITS = "data/warm/polygon-bank/splits/%s.json.gz"
SAME = 0.015          # the two banks' closes on the shared session
SHOWS = math.log(1.15)


def utc_day(t):
    return datetime.fromtimestamp(int(t), tz=timezone.utc).date()


def missed(last, session):
    """weekdays strictly between the bank's last day and the session"""
    n, d = 0, last + timedelta(days=1)
    while d < session and n < 400:
        n += d.weekday() < 5
        d += timedelta(days=1)
    return n


def _read(s3, bucket, key):
    try:
        raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001 - no tail bank: the caller serves what it has
        return None


def eod_rows(doc):
    """[(session date, [o, h, l, c, v])] of an end-of-day bank document, oldest first."""
    f = (doc or {}).get("fields") or []
    if not all(k in f for k in "tohlc"):
        return []
    ix = [f.index(k) for k in "ohlc"] + [f.index("v") if "v" in f else None]
    out = []
    for r in doc.get("rows") or []:
        try:
            d = datetime.fromtimestamp(r[f.index("t")] / 1000, ET).date()
            px = [float(r[i]) for i in ix[:4]]
            v = float(r[ix[4]]) if ix[4] is not None and r[ix[4]] is not None else None
        except (TypeError, ValueError, IndexError):
            continue
        if all(math.isfinite(x) and x > 0 for x in px):
            out.append((d, px + [v]))
    out.sort(key=lambda x: x[0])
    return out


def split_list(s3, bucket, ticker, after, upto):
    """[(execution date, new shares / old shares)] executed after `after`, up to `upto`; None when a month cannot be read."""
    out, m = [], after.replace(day=1)
    while m <= upto:
        doc = _read(s3, bucket, SPLITS % m.isoformat()[:7])
        if not isinstance(doc, list):
            return None
        for r in doc:
            if isinstance(r, dict) and r.get("ticker") == ticker:
                try:
                    d, a, b = date.fromisoformat(str(r["execution_date"])[:10]), float(r["split_from"]), float(r["split_to"])
                except (KeyError, TypeError, ValueError):
                    continue
                if after < d <= upto and a > 0 and b > 0:
                    out.append((d, b / a))
        m = (m.replace(day=28) + timedelta(days=4)).replace(day=1)
    return sorted(set(out))


def join(bars, tail, splits):
    """bank bars + the sessions after them, on the newest share basis, or None when they do not fit. Pure."""
    last = utc_day(bars[-1][0])
    at = next((x for x in tail if x[0] == last), None)
    after = [x for x in tail if x[0] > last]
    if at is None or not after or abs(bars[-1][4] / at[1][3] - 1) > SAME:
        return None
    clock = int(bars[-1][0]) - int(datetime(last.year, last.month, last.day, tzinfo=timezone.utc).timestamp())
    out = [list(b) for b in bars]
    out += [[int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp()) + clock] + r for d, r in after]
    days = [utc_day(b[0]) for b in out]
    for d, k in splits:
        i = next((n for n, x in enumerate(days) if x >= d), None)
        if i is None:
            continue
        move = math.log(out[i][4] / out[i - 1][4])
        if abs(move) < abs(math.log(k)) / 2 and abs(math.log(k)) > SHOWS:
            continue                            # the prices were already on the new basis
        if abs(move + math.log(k)) > SHOWS:
            return None                         # listed, but the prices say something else
        for n in range(i):
            b = out[n]
            out[n] = [b[0]] + [x / k for x in b[1:5]] + [b[5] * k if len(b) > 5 and b[5] is not None else None]
    if any(abs(math.log(out[n][4] / out[n - 1][4])) > math.log(2.5) for n in range(len(bars), len(out))):
        return None                             # a move this size with no split behind it is not joined
    return out


def sound_length(bars, saved):
    """How many bars can be trusted: up to a hole in the last half year (a forming bar once joined over missing sessions and
    kept), and without the last one of a saved answer (it was kept while that day was still trading)."""
    for i in range(len(bars) - 1, max(0, len(bars) - 130), -1):
        if missed(utc_day(bars[i - 1][0]), utc_day(bars[i][0])) > 1:
            return i
    return len(bars) - 1 if saved else len(bars)


def catch_up(s3, bucket, result, ticker, session):
    """The bank result carried on to the last finished session before `session` (a date) when its bank stopped earlier."""
    bars = result.get("bars") or []
    if len(bars) < 2:
        return result
    last = utc_day(bars[-1][0])
    saved = str(result.get("warehouse_key") or "").startswith("data/series-cache/") and last < session
    n = sound_length(bars, saved)
    if n == len(bars) and missed(last, session) < 1:
        return result
    t = ticker.replace("-", ".")
    tail = eod_rows(_read(s3, bucket, EOD % t))
    if not tail:
        return result
    out = dict(result)
    base = utc_day(bars[n - 1][0])
    if tail[-1][0] <= base:
        out["caught_up"] = base.isoformat()     # it has not traded since: nothing is missing
        return out
    splits = split_list(s3, bucket, t, base, session)
    new = join(bars[:n], tail, splits) if splits is not None else None
    if new is None or utc_day(new[-1][0]) < last and n < len(bars) - 1:
        return result
    if utc_day(new[-1][0]) < last:
        new.append(bars[-1])                    # today's own bar, not in the end-of-day bank yet
    labels = list(result.get("bar_sources") or [])[:n]
    out["bars"] = new
    out["bar_sources"] = labels + ["polygon-grouped-daily:" + utc_day(b[0]).isoformat() for b in new[len(labels):]]
    out["caught_up"] = utc_day(new[-1][0]).isoformat()
    if n < len(bars) - 1 or missed(last, session) >= 1:
        out["bank_stopped"] = base.isoformat()
    return out


def split_today(s3, bucket, result, ticker, session, row):
    """On the morning of a split the bank is still on the old shares: put it on the new ones before today's bar joins it."""
    bars = result.get("bars") or []
    try:
        ratio = float(row[3]) / bars[-1][4]
    except (TypeError, ValueError, IndexError, ZeroDivisionError):
        return result
    if 0.6 < ratio < 1.6 or utc_day(bars[-1][0]) >= session:
        return result
    for _, k in split_list(s3, bucket, ticker.replace("-", "."), utc_day(bars[-1][0]), session) or []:
        if abs(math.log(ratio) + math.log(k)) <= SHOWS:
            return dict(result, bars=[[b[0]] + [x / k for x in b[1:5]] + [b[5] * k if len(b) > 5 and b[5] is not None else None] for b in bars])
    return result


def fits(result, session):
    """a forming bar is joined only to the session before it (one weekday between is a holiday), or to a bank known complete."""
    bars = result.get("bars") or []
    return not bars or bool(result.get("caught_up")) or missed(utc_day(bars[-1][0]), session) <= 1
