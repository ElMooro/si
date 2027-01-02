"""justhodl-live-scorecard: what was found wrong with readings after they were logged. Append only.

The log is never edited: a call made on a faulty reading stays in it. When a fault is found, one entry is added here; the next log
entry carries it (so the correction itself has a date and a fingerprint) and the page shows it. A call its engine drops before the
first close after the log never became a position, by the rule fixed before the first log, and is counted as withdrawn.

part     the log entry the readings are in
found    the day the fault was found
lists    the lists whose calls that day came from a faulty reading (ids in ls_sources.SOURCES)
text     what was wrong, in plain words
"""
from __future__ import annotations

CORRECTIONS = [
    {"id": "2026-12-22-a", "part": "2026-12-21-1", "found": "2026-12-22",
     "lists": ["sell_now", "sell_watch", "ap_ast", "opp", "lean_buy"],
     "text": "Currencies were mixed up with stocks: the rupee, krone and yen codes INR, NOK and JPY are also stock tickers, so stock prices "
             "stood behind currency calls and the other way round, and calls on dollar pairs were followed upside down."},
    {"id": "2026-12-22-b", "part": "2026-12-21-1", "found": "2026-12-22",
     "lists": ["theme_hot", "theme_etf", "theme_stk", "best_trades"],
     "text": "Theme heat read some share splits as crashes and some funds' prices were weeks old, so the hottest themes and names were ranked "
             "on wrong returns."},
    {"id": "2026-12-22-c", "part": "2026-12-21-1", "found": "2026-12-22",
     "lists": ["dec_buy", "dec_sell", "dec_spy", "cs_sell", "score_spx"],
     "text": "The final decision on the S&P 500 was graded better than its own record: after 2010 the index did better when this reading said "
             "reduce than when it said favor."},
    {"id": "2026-12-22-d", "part": "2026-12-21-1", "found": "2026-12-22",
     "lists": ["lean_buy"],
     "text": "The lean buy list let in volatility funds, daily leveraged funds and option income funds that lose value by design."},
]


def pending(recorded):
    """the corrections no log entry carries yet."""
    return [c for c in CORRECTIONS if c["id"] not in recorded]
