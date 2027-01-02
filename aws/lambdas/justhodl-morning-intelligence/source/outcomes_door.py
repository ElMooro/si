"""Entry module for justhodl-morning-intelligence (2026-12-13).

lambda_function.py is held byte for byte by other lanes' edit ledgers, so this module only replaces its
get_outcomes() before the engine's own handler runs. The old scan loaded every whole outcome row checked in the
last seven days; on 2026-12-11 the grading catch-up wrote about 122,000 rows in one day, the seven-day window
grew to about 127,000 whole rows, and every run since stopped at 1,536 MB / 300 s right after the [DATA] line.

The replacement asks DynamoDB for the five fields the brief reads (signal_type, correct, checked_at and the two
returns under outcome), so a page is a few hundred bytes a row instead of the whole record. Same filter, same
seven days, same row shape for perf_summary(); nothing else in the engine changes.
"""
from datetime import datetime, timedelta, timezone

import lambda_function as engine

VERSION = "1.0.0"
FIELDS = "#st, #ok, #ca, #oc.#rp, #oc.#er"
NAMES = {"#st": "signal_type", "#ok": "correct", "#ca": "checked_at", "#oc": "outcome",
         "#rp": "return_pct", "#er": "excess_return"}


def get_outcomes(days=7):
    table = engine.dynamodb.Table("justhodl-outcomes")
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
    kw = {"FilterExpression": "#ca >= :c", "ProjectionExpression": FIELDS,
          "ExpressionAttributeNames": NAMES, "ExpressionAttributeValues": {":c": cutoff}}
    rows = []
    try:
        while True:
            res = table.scan(**kw)
            rows.extend(engine.d2f(i) for i in res.get("Items") or [])
            lek = res.get("LastEvaluatedKey")
            if not lek:
                break
            kw["ExclusiveStartKey"] = lek
    except Exception as e:  # noqa: BLE001 - same soft failure as the engine's own scan
        print("[OUT] " + str(e))
        return []
    print("[OUT] outcomes_door %s: %d outcome rows in the last %d days (5 fields each)" % (VERSION, len(rows), days))
    return rows


def lambda_handler(event, context):
    engine.get_outcomes = get_outcomes
    return engine.lambda_handler(event if isinstance(event, dict) else {}, context)
