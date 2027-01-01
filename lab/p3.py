import json, os, pickle, sys, time
sys.path[:0] = [os.getcwd() + "/scripts/money_markets"]
import sources as X
t = time.time()
D, docs, state = X.everything(write=False)
print("all in %.0f s" % (time.time() - t))
json.dump(D, open(sys.argv[1] + "/D.json", "w"), separators=(",", ":"))
json.dump(docs, open(sys.argv[1] + "/docs.json", "w"), separators=(",", ":"))
json.dump(state, open(sys.argv[1] + "/state.json", "w"))
