import json, lab_tape as T, lab_rules as R
def go():
    F = T.frame(("etf",), "sfp"); return json.dumps({k: T.judge(F, v) for k, v in T.fire(F, R.rules).items()})
