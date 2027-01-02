"""Share splits a stored close series was never adjusted for (2026-12-23).

A session's close is stored as it was fetched, so a split that happens later leaves every earlier close on the old share
count and reads as a 50 to 98% fall: SOXX, MTUM, SNDK and CRWD all carried one. The idea is the accumulation radar's
heal_splits; these callers keep closes, not volumes, so the test is stricter:

  * the one-session ratio must land within 3% of a common split ratio (2:1 to 50:1, either way), or within 10% when the
    warehouse has recorded a split of that ratio for the ticker within a week, or soon after (see _near);
  * where the recorded list covers the day and names no such split, the move is real and nothing is touched;
  * where volumes are given, trading that rose far more than the split explains is a crash.

heal_closes and recorded_splits are pure; load_recorded reads one document and never raises.
"""
from datetime import date
import json
import math

RATIOS = [float(x) for x in (2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 25, 30, 40, 50)]
COMMON_RATIOS = [1 / x for x in RATIOS] + RATIOS
TOL, TOL_RECORDED = math.log(1.03), math.log(1.10)
NEAR_DAYS = 7
JOIN_DAYS = 120         # how long before a recorded split a stored file may have ended
MAX_GAP = 5             # rows further apart may be two different listings of one ticker
RECORDED_KEY = "data/warm/katlin/splits.json"


def recorded_splits(doc):
    """{"since", "until", "by": {ticker: [(date, price factor)]}} from the banked split calendar, or None."""
    try:
        by = {}
        for r in doc["splits"]:
            if r["split_from"] > 0 and r["split_to"] > 0:
                by.setdefault(r["ticker"], []).append((r["execution_date"], r["split_from"] / r["split_to"]))
        return {"since": doc["since"], "until": doc["banked_at"], "by": by} if by else None
    except (KeyError, TypeError):
        return None


def load_recorded(s3, bucket):
    try:
        return recorded_splits(json.loads(s3.get_object(Bucket=bucket, Key=RECORDED_KEY)["Body"].read()))
    except Exception as e:  # noqa: BLE001 - without the calendar the ratio test stands alone
        print("[split-heal] no recorded splits: %s" % str(e)[:80])
        return None


def _near(split_day, jump_day):
    """The jump stands on the split's day, or before it: a stored history joined to newer closes changes its share count
    where the two meet, not on the split day (MTUM's 4:1 of Nov 5 stood at Oct 16, the last day of the stored file)."""
    after = (date.fromisoformat(split_day[:10]) - date.fromisoformat(jump_day[:10])).days
    return -NEAR_DAYS <= after <= JOIN_DAYS


def _crash(volumes, i, j, factor):
    before, after = [v for v in volumes[max(0, i - 4):i + 1] if v], [v for v in volumes[j:j + 5] if v]
    if len(before) < 3 or not after:
        return False
    return (sum(after) / len(after)) * factor > 4 * (sum(before) / len(before))


def heal_closes(ticker, dates, closes, volumes=None, recorded=None, log=print):
    """Put earlier closes (and volumes) on the newest share count, in place. Returns the splits found; running it again
    on healed closes finds nothing. Every adjustment, and every split-sized move left alone, is logged."""
    found, i = [], None
    for j, c in enumerate(closes):
        if not c or c <= 0:
            continue
        prev, i = i, j
        if prev is None or j - prev > MAX_GAP:
            continue
        r = c / closes[prev]
        if 0.56 < r < 1.8:
            continue
        snap = min(COMMON_RATIOS, key=lambda x: abs(math.log(x / r)))
        off, known, why = abs(math.log(r / snap)), False, None
        if recorded:
            for day, factor in recorded["by"].get(ticker, ()):
                if _near(day, dates[j]) and abs(math.log(r / factor)) <= TOL_RECORDED:
                    snap, off, known = factor, 0.0, True
        if not known:
            if off > TOL:
                why = "not a common split ratio"
            elif recorded and recorded["since"] <= dates[prev] and dates[j] <= recorded["until"]:
                why = "no split recorded"
            elif volumes and _crash(volumes, prev, j, snap):
                why = "volume says a real move"
        if why:
            log("[split-heal] %s %s: close moved x%.4f, left as it is (%s)" % (ticker, dates[j], r, why))
            continue
        for k in range(j):
            if closes[k]:
                closes[k] = round(closes[k] * snap, 4)
            if volumes and volumes[k]:
                volumes[k] = volumes[k] / snap
        found.append({"date": dates[j], "factor": round(snap, 6), "ratio": round(r, 4), "recorded": known})
        log("[split-heal] %s %s: close moved x%.4f, a split of x%.4f; %d earlier closes adjusted" % (ticker, dates[j], r, snap, j))
    return found
