import sys, json; sys.path[:0] = ["si/aws/lambdas/justhodl-risk-on-off/source", "si/aws/shared"]
import lambda_function as E
from datetime import datetime, timezone
real = E.put_json; kept = {}
def put(s3, key, doc, public=True): kept[key] = doc; return len(json.dumps(doc))
E.put_json = put
r = E.run({}, datetime.now(timezone.utc)); print(json.dumps(r, default=str)[:5000])
d = kept[E.DOC]; json.dump({"doc": d, "hist": kept[E.HIST], "ones": {k.split("/")[-1][:-5]: v for k, v in kept.items() if "/m/" in k}}, open("out/d/engine.json", "w"))
