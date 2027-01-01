# read-only: the watchlists whose names could be about risk appetite, and how the barometers read them
import json, gzip, os, re, boto3
s3 = boto3.client("s3"); B, P = "justhodl-dashboard-live", "justhodl-ai-857687956942"
os.makedirs("out/d", exist_ok=True)
def raw(k, b=B):
    x = s3.get_object(Bucket=b, Key=k)["Body"].read(); return gzip.decompress(x) if x[:2] == b"\x1f\x8b" else x
h = s3.head_object(Bucket=B, Key="data/tv-watchlists.json"); print("lists file", h["LastModified"], h["ContentLength"])
tv = json.loads(raw("data/tv-watchlists.json")); print({k: (v if not isinstance(v, (list, dict)) else len(v)) for k, v in tv.items()})
L = tv["lists"]; print("lists", len(L), "fields", sorted({k for l in L for k in l}))
for l in sorted(L, key=lambda l: str(l.get("name"))): print(l["id"], "|", l.get("name"), "|", len(l.get("symbols") or []), "|", l.get("modified") or l.get("updated") or "")
json.dump(tv, open("out/d/tv.json", "w"))
for k in ("data/watch-barometers.json", "data/risk-on-off.json"):
    open("out/d/" + k.split("/")[-1], "wb").write(raw(k)); print(k, s3.head_object(Bucket=B, Key=k)["LastModified"])
for p in ("watch-barometers/v1/",):
    for o in s3.list_objects_v2(Bucket=P, Prefix=p).get("Contents", []): print(o["Key"], o["Size"], o["LastModified"])
open("out/d/bank.npz", "wb").write(raw("watch-barometers/v1/bank.npz", P))
