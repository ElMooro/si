import json, os, subprocess, sys, time
sys.path[:0] = [os.getcwd() + "/scripts/money_markets"]
import sources as X, run
O = sys.argv[1]; t = time.time()
D, docs, state = X.everything(write=False)
print("all in %.0f s" % (time.time() - t), [(x["k"], x["newest"]) for x in state if not x["ok"]], flush=True)
doc, L = run.build(D, docs, state)
B = O + "/site/data"; os.makedirs(B + "/money-markets/h")
w = lambda p, d: open(B + p, "w").write(json.dumps(d, separators=(",", ":"), allow_nan=False, ensure_ascii=False))
w("/money-markets.json", doc); w("/money-markets/phone.json", run.phone(doc))
for k, s in L.items(): w("/money-markets/h/%s.json" % k, run.pack(s))
print(json.dumps(doc["read"], ensure_ascii=False), flush=True)
for k, v in (("D", D), ("docs", docs), ("state", state)): json.dump(v, open(O + "/%s.json" % k, "w"), separators=(",", ":"))
subprocess.run("pip install -q playwright && python3 -m playwright install --with-deps chromium > /dev/null 2>&1", shell=True, check=True)
subprocess.run([sys.executable, "scripts/money_markets/look.py", O + "/site", O + "/pics"])
