"""lab: the marks the chart has today (Acc, Bot, Dist icons), judged on every stock"""
import json, os, sys
import numpy as np, lab_tape as T
sys.path.insert(0, T.R + "/aws/lambdas/justhodl-campaign-scan/source")
def marks(B):
    import chart_scans as S
    n = len(B["c"]); t = list(range(n)); a = [B[k].tolist() for k in ("o", "h", "l", "c", "v")]
    st, sc = S.structure_scan(t, *a), S.selling_climax_scan(t, *a); ds = S.distribution_scan(t, *a)
    lo = [e for e in st if e["kind"] == "bottom"]
    out = {"bottom_mark": [e["i"] + 40 for e in lo], "top_mark": [e["i"] + 40 for e in st if e["kind"] == "top"],
           "acc_mark": [max(e["i"], e["from"] + 40) for e in st if e["kind"] == "eoa"], "acc_mark_bar": [e["i"] for e in st if e["kind"] == "eoa" and e["i"] >= e["from"] + 12],
           "climax": [e["i"] + 8 for e in sc], "climax4": [e["i"] + 8 for e in sc if e["score"] >= 4], "dist_mark": [e["i"] for e in ds]}
    return {k: [i for i in v if i < n] for k, v in out.items()}
def go():
    F = T.frame(); print("base", [round(x, 4) for x in F["base"]])
    Z = T.fire(F, marks)
    return json.dumps({k: T.judge(F, v) for k, v in Z.items()})
