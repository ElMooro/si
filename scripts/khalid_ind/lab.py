"""lab only, never on main: what the video transcripts hold on trends, accumulation, distribution and tops. Nothing readable is printed."""
import json, os, re, sys
H = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(H))
sys.path[:0] = [H, R + "/scripts/market_ai", R + "/aws/ops/checks"]
import sealed_report as SR
CERT = open(H + "/lab_cert.pem").read()
TOPIC = {
 "accum": r"accumulat|spring\b|selling climax|automatic rally|secondary test|last point of support|sign of strength|absorb|cause and effect|shake ?out|composite (?:man|operator)|stealth|smart money (?:is )?buy",
 "distrib": r"distribut|upthrust|utad|buying climax|sign of weakness|last point of supply|smart money (?:is )?sell|unload|churn|stalling",
 "top": r"\btop(?:s|ped|ping)?\b|blow[- ]?off|climax|euphori|parabolic|exhaust|overextended|too extended|head and shoulders|double top|negative divergen|bearish divergen",
 "start": r"break ?out|stage (?:two|2|one|1)\b|new bull|bull market (?:start|begin)|follow[- ]through|thrust|pivot|cup (?:and|with)|handle|volatility contraction|vcp|explosive|base\b|basing|tight|relative strength|leaders?\b|new highs?|200[- ]day|50[- ]day",
 "end": r"trend (?:is )?(?:over|end|chang|break|revers)|change of character|break(?:s|ing)? (?:the )?trend ?line|lower high|loses? (?:the )?(?:50|200)|sell (?:rule|signal)|stop loss|trailing|climax run|distribution days?",
 "volume": r"volume|effort (?:and|versus|vs)|point and figure|supply (?:and|dr)|demand",
}
TOPIC = {k: re.compile(v, re.I) for k, v in TOPIC.items()}
def videos():
    import boto3, shelf, brain as B
    tok = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    import time
    def ask(*a):
        for w in (3, 8, 20, 45, None):
            try: return B.ask(*a)
            except Exception:
                if w is None: raise
                time.sleep(w)
    notes, total, whole = shelf.pages(lambda at: ask("%s/owner-api/brain-videos?notes=%s&since=0&uid=%s" % (B.PROXY, at, B.STORE), {"X-JH-Service-Token": tok}, 90))
    V = {}
    for i, n in sorted(notes.items(), key=lambda kv: int((kv[1].get("about") or {}).get("part") or 0)):
        v = V.setdefault(str(n.get("video")), {"about": {k: x for k, x in (n.get("about") or {}).items() if k != "part"}, "keys": sorted(n), "checked": True, "created": n.get("created"), "text": []})
        v["text"].append(shelf.body(n)); v["checked"] &= "doubt" in n
    return V, total, whole
def survey():
    V, total, whole = videos()
    rows = []
    for k, v in V.items():
        t = " ".join(v["text"]); w = len(t.split())
        rows.append([k, v["about"].get("title"), v["about"].get("channel"), w, v["checked"], v["created"], {a: len(r.findall(t)) for a, r in TOPIC.items()}])
    any_ = next(iter(V.values()))
    return json.dumps({"total": total, "whole": whole, "n": len(V), "keys": any_["keys"], "about": sorted(any_["about"]), "rows": rows})
if __name__ == "__main__":
    try:
        if sys.argv[1] == "survey": out = survey()
        elif sys.argv[1] == "read":
            import lab_read; out = lab_read.go(int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4]))
        else:
            out = __import__(sys.argv[1]).go(*sys.argv[2:])
    except Exception as ex:
        tb = ex.__traceback__; at = []
        while tb: at.append("%s:%d" % (os.path.basename(tb.tb_frame.f_code.co_filename), tb.tb_lineno)); tb = tb.tb_next
        print("FAILED", type(ex).__name__, " < ".join(at[::-1][:5])); raise SystemExit(1)
    print(SR.seal(out, CERT))
