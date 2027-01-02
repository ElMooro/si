import sys; sys.path[:0]=["lab"]
from common import *
d=js("data/khalid-bases/record.json"); gzip.open(OUT+"/record.json.gz","wt").write(json.dumps(d)); gzip.open(OUT+"/kb.json.gz","wt").write(json.dumps(js("data/khalid-bases.json"))); print("\n".join(d["verdict"])); print([(c["crisis"],c["stage"],c["all"].get("n"),c["all"].get("avg12"),c["all"].get("peer12"),c["open"]) for c in d["crises"]])
