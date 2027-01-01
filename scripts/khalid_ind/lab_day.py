"""lab: what the slower readings of the notes hold today, in the readers' own fixed names, sealed; and how many notes are new"""
import json, collections, datetime as dt
def go():
    import os, sys
    H = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(H)); sys.path[:0] = [H, R + "/scripts/market_ai", R + "/aws/shared"]
    import load as L, absorb as AB, store as S
    d = L.private("khalid-ind/lens.json"); k = S.get("market-ai/brain/links.json", S.PRIVATE) or {}; rows = k.get("links") or k.get("rows") or []
    doc = {"lens": {a: d.get(a) for a in ("read", "with", "at", "signs", "signs_videos")}, "links": [[x.get("key"), x.get("n"), x.get("videos") or x.get("nv"), (x.get("rule") or {}).get("expr"), (x.get("rule") or {}).get("target"), (x.get("rule") or {}).get("dir")] for x in rows]}
    mat, why = AB.material(); C = collections.Counter()
    for m in mat:
        if len(m) > 5 and m[5] > 1798675200000: C["%s %s" % (m[2], dt.datetime.utcfromtimestamp(m[5] / 1000).strftime("%m-%d"))] += 1
    doc["new"] = dict(C); doc["notes"] = len(mat); doc["why"] = why
    import lab; V, total, whole = lab.videos(); doc["videos"] = [len(V), total, whole]; doc["newvideos"] = [[i, v["about"].get("title"), v["created"], v["checked"], sum(len(t.split()) for t in v["text"])] for i, v in V.items() if str(v["created"]) > "1798786800000" or str(v["created"]) > "2027-01-01T07"]
    return json.dumps(doc)
