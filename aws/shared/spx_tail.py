"""The S&P 500's daily closes, carried on past the last day of the chart bank.

data/warm/tv-bars/universe/I__SPX.json.gz holds the long history, but the engine that adds its new days (justhodl-tv-bars) can be
held by the spending guard: on 2026-12-16 the bank stopped at 6893.46 while the index went on to 7348.56, and the crisis score
kept reading the old low. data/quant-tools/spx.json has the same closes written every night. Its newer days are added only when
the two agree on the last shared sessions; the bank's own days are never changed. Pure: no reads, no clock."""
from datetime import datetime, timezone

DOC = "data/quant-tools/spx.json"
SHARED, SAME = 5, 0.002


def _day(t):
    return datetime.fromtimestamp(int(t), tz=timezone.utc).date().isoformat()


def carry_on(bank, closes):
    """bank: the chart bank's document. closes: the quant tools document {"d": [...], "c": [...]}. Returns a document like the
    bank with the missing days as [seconds, close, close, close, close, None], or the bank itself when nothing can be added."""
    bars = (bank or {}).get("bars") or []
    d, c = (closes or {}).get("d") or [], (closes or {}).get("c") or []
    if not bars or not d or len(d) != len(c):
        return bank
    other = {k: float(v) for k, v in zip(d, c) if v}
    try:
        mine = {_day(b[0]): float(b[4]) for b in bars[-40:] if b[4]}
    except (TypeError, ValueError, IndexError):
        return bank
    last = max(mine)
    shared = [k for k in sorted(mine) if k in other][-SHARED:]
    if len(shared) < SHARED or any(abs(mine[k] / other[k] - 1) > SAME for k in shared):
        return bank
    tail = []
    for k in d:
        if k > last and other.get(k):
            y, m, n = map(int, k.split("-"))
            v = other[k]
            tail.append([int(datetime(y, m, n, 14, 30, tzinfo=timezone.utc).timestamp()), v, v, v, v, None])
    if not tail:
        return bank
    return dict(bank, bars=list(bars) + tail, carried_on={"after": last, "days": len(tail), "from": DOC})
