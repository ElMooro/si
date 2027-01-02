"""The symbol directory's entry point: Massive's stand-in is put in place, then the engine's own handler answers.

The engine's own file belongs to other lanes' ledgers and is not edited. At every build it reads five of Massive's
lists (stocks, otc, indices, crypto, fx: /v3/reference/tickers?market=...). The day Massive ends those five would fail
and the search would keep only what finviz and the TradingView dictionary name. Through this door the same requests
are answered from the warehouse when Massive refuses or is switched off (aws/shared/massive_standin.py):

    stocks      the shelf's list, kept current every day by justhodl-reference-shelf
    indices, crypto, fx, otc   Massive's own last lists, as the Polygon bank keeps them

Two settings are this engine's alone (the fleet's stand-in is not changed by them):
  - the OTC list is one the fleet's stand-in does not answer; only this engine asks for it
  - a list of names stays a list of names after Massive's copies stop: this engine reads them however old they are
    (the answer's label carries the day the list was written); every other engine keeps the 45-day rule

Measured 2026-12-07 (ops 7279, 7280): what the chart draws of these names is the same with Massive on and off.
Rehearsed on the real warehouse with Massive off (ops 7283): 46,651 names in the five lists, the counts of the
directory's last own build, read by the engine's own HTTP helper and paging loop; nothing reached Massive.
To take the door out: config.json's handler back to lambda_function.lambda_handler.
"""
LISTS_KEPT_DAYS = 3650
try:
    import massive_standin
    massive_standin.LISTS.setdefault("otc", "tickers-otc")
    massive_standin.REFERENCE_STALE_DAYS = max(massive_standin.REFERENCE_STALE_DAYS, LISTS_KEPT_DAYS)
    massive_standin.install()
except Exception as _exc:  # noqa: BLE001 - the engine starts whatever happens here
    print("[lists-door] the stand-in is not in place: %s" % str(_exc)[:120])

import time  # noqa: E402

import lambda_function  # noqa: E402
note = None
try:
    from asked import note
    import slow_guard                                   # 2026-12-25: no lookup runs for minutes, no failed one is repeated at once
    slow_guard.install(lambda_function)
except Exception as _exc:  # noqa: BLE001 - the engine starts whatever happens here
    print("[lists-door] the count or the limits are not in place: %s" % str(_exc)[:120])


def lambda_handler(event, context):
    t0 = time.time()
    try:
        return lambda_function.lambda_handler(event, context)
    finally:
        note and note(event, time.time() - t0)
