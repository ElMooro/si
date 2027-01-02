#!/usr/bin/env python3
"""claims_study - how well claims are read and checked. Of the notes: counts only, never a word, a number or a title. Of the web: what was
read, claim by claim, in our own words. Writes nothing."""
import collections
import os
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import brain as B  # noqa: E402
import claims as N  # noqa: E402

T0 = time.time()
today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
ns, why = B.raw_notes()
day = lambda n: datetime.fromtimestamp(int(n.get("created") or 0) / 1000, timezone.utc).strftime("%Y-%m-%d")  # noqa: E731
own = [n for n in ns if not B.video_of(n)]
c = collections.Counter(day(n) for n in own)
print("notes", len(own), why, "| days they carry:", len(c), "| busiest:", c.most_common(8), flush=True)
print("fields", collections.Counter(k for n in ns for k in n).most_common(16))
tab = collections.Counter()
for n in own:
    for f in N.facts(str(n.get("text") or ""), day(n), True):
        s, w = N.verify(f)
        dated = "dated" if N.DATE.search(f["words"]) and "said in" not in f["words"] and f["b"] - f["a"] != 9 else "now"
        gap = abs(f.get("v", 0) - min((v for v in N.between(f["key"], f["a"], f["b"])), key=lambda v: abs(v - f.get("v", 0)), default=0)) if f["what"] == "level" else None
        print("      ", f["key"], f["what"], s, "gap", None if gap is None else "small" if gap < .3 else "middling" if gap < 1.5 else "large", "days in the window", f["b"] - f["a"] + 1, "subjects", len(N._subjects(str(n.get("text"))[:4000])) > 3)
        tab[(f["key"], f["what"], dated, s, "imported" if c[day(n)] > 200 else "written")] += 1
for k, v in sorted(tab.items()):
    print("  ", v, *k)
led = {}
for by, url in N.FEEDS:
    try:
        x = N.feed(N.S.http(url, 40, 1))
        print("feed ok ", by, len(x), x[0][2] if x else None, flush=True)
    except Exception as ex:  # noqa: BLE001
        print("feed NO ", by, type(ex).__name__, str(ex)[:80], flush=True)
if 'notes' in sys.argv:
    sys.exit()
texts, notes = N.read_web(led, today, list(N.STUDY), log=print)
rs = []
for src, when, text in texts:
    fs = N.facts(text, when)
    rr = N.rules_in(text)
    rs += rr
    if not fs and not rr:
        continue
    print("%s | %s | %d words | %d facts %d rules" % (src["by"], when, len(text.split()), len(fs), len(rr)))
    for f in fs:
        print("     fact", *N.verify(f), "|", f["words"])
    for r in rr:
        print("     rule", r["words"])
if rs:
    v, data, tg = N.test_rules(rs)
    print({r["words"]: N.settle(rs, v, data, tg)[B.fingerprint(r)] for r in rs})
print("%.0fs" % (time.time() - T0))
