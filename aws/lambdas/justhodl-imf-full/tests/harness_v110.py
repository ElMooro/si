"""Harness justhodl-imf-full v1.1.0 (ops 7967). Proves on a fake clock: a flow that streams forever is cut by
FLOW_CAP_S (named too_large strike, popped, the link still ends and publishes), a held flow cut on refresh keeps
its copy, the redrain is applied while rediscovery has queued new flows, a queue head at 3 attempts becomes a named
failure (not silently re-queued), an unchanged body is not re-uploaded, and every link ends before its deadline.
Exit 0 = OK."""
import gzip, io, json, sys, types

S3MEM, UPLOADS = {}, []
class _Body:
    def __init__(s, b): s.b = b
    def read(s): return s.b
class _S3:
    def get_object(s, Bucket, Key):
        if Key not in S3MEM: raise KeyError(Key)
        return {"Body": _Body(S3MEM[Key])}
    def put_object(s, Body, Bucket, Key, **kw): S3MEM[Key] = Body
    def upload_file(s, fn, Bucket, Key, ExtraArgs=None):
        UPLOADS.append(Key)
        S3MEM[Key] = open(fn, "rb").read()
boto3 = types.ModuleType("boto3"); boto3.client = lambda *a, **k: _S3()
sys.modules["boto3"] = boto3
sys.path.insert(0, "aws/lambdas/justhodl-imf-full/source")
sys.path.insert(0, "aws/shared")
import lambda_function as L

CLOCK = [1_800_000_000.0]
L.time = types.SimpleNamespace(time=lambda: CLOCK[0], sleep=lambda *_: None)
L.SPACING = 0
CHAINS = []
L.chain_guard.begin = lambda *a, **k: 0
L.chain_guard.chain_invoke = lambda payload, **k: CHAINS.append(payload) or {"chained": True}

CAT = {"BOP": "Balance of Payments", "SLOWNEW": "streams forever", "SLOWHELD": "slow on refresh",
       "NEW_2026_MAY_VINTAGE": "new vintage"}
PAD = b"<!--" + b"x" * 240 + b"-->"
BODIES = {"BOP": PAD + b"<Obs/>", "NEW_2026_MAY_VINTAGE": PAD + b"<Obs/><Obs/>", "SLOWHELD": PAD + b"<Obs/>"}
SLOW = {"SLOWNEW"}

def cat_xml():
    return (("<!-- " + "c" * 5200 + " -->") + "".join(
        '<str:Dataflow id="%s"><com:Name>%s</com:Name></str:Dataflow>' % kv for kv in CAT.items())).encode()

class Resp:
    def __init__(s, b): s._b = b
    def read(s, amt=None):
        CLOCK[0] += 0.5
        b, s._b = (s._b, b"") if amt is None else (s._b[:amt], s._b[amt:])
        return b
    def __enter__(s): return s
    def __exit__(s, *a): return False

class Forever(Resp):
    def read(s, amt=None):
        CLOCK[0] += 10.0
        return b"<Obs/>" * 1000

def fake_urlopen(req, timeout=None):
    url = req.full_url
    if "/dataflow" in url:
        return Resp(cat_xml())
    assert timeout is not None and timeout <= 60, timeout
    fid = url.split("/data/")[1].split("?")[0]
    if fid in SLOW:
        return Forever(b"")
    return Resp(BODIES[fid])

L.urllib.request.urlopen = fake_urlopen
fails = []
def ck(n, c, d=""):
    print(("PASS " if c else "FAIL ") + n + (" " + str(d)[:300] if d else ""))
    if not c: fails.append(n)

def run(ev):
    t = CLOCK[0]
    o = L.lambda_handler(ev, None)
    o["_secs"] = CLOCK[0] - t
    return o

# 1) first walk: SLOWNEW streams forever -> too_large strike, dropped, walk completes
outs = [run({})]
while CHAINS:
    CHAINS.pop()
    outs.append(run({"chain_depth": len(outs)}))
st = json.loads(S3MEM[L.STATE_KEY])
ck("every link ended inside the budget", all(o["_secs"] <= L.BUDGET_S + 15 for o in outs), [o["_secs"] for o in outs])
ck("slow new flow is a named too_large strike", "too_large" in (st["failures"].get("SLOWNEW") or {}).get("err", ""),
   st["failures"].get("SLOWNEW"))
ck("walk COMPLETE and published", st["phase"] == "COMPLETE" and json.loads(S3MEM[L.MANIFEST_KEY])["phase"] == "COMPLETE",
   st["phase"])
ck("others banked", {"BOP", "SLOWHELD", "NEW_2026_MAY_VINTAGE"} <= set(st["have"]), list(st["have"]))
man = json.loads(S3MEM[L.MANIFEST_KEY])
ck("manifest version 1.1.0", man["version"] == "1.1.0", man["version"])

# 2) rediscovery a day later: the struck flow is NOT retried yet; a week later it is
CLOCK[0] += 86400
run({"rediscover": True})
st = json.loads(S3MEM[L.STATE_KEY])
ck("struck flow waits a week", st["failures"]["SLOWNEW"]["tries"] == 1, st["failures"]["SLOWNEW"])

# 3) weekly redrain while rediscovery queues a NEW flow: redrain still applied; SLOWHELD now slow -> copy kept
CLOCK[0] += 7 * 86400
CAT["NEW2_2026_JUN_VINTAGE"] = "another"; BODIES["NEW2_2026_JUN_VINTAGE"] = PAD + b"<Obs/>"
BODIES["BOP"] = PAD + b"<Obs/><Obs/><Obs/>"
SLOW.add("SLOWHELD")
held_key = L.ROOT + "src/SLOWHELD.xml.gz"; held_before = S3MEM[held_key]
UPLOADS.clear()
outs = [run({"redrain": True})]
while CHAINS:
    CHAINS.pop()
    outs.append(run({"chain_depth": len(outs)}))
st = json.loads(S3MEM[L.STATE_KEY])
ck("redrain applied with new flows queued", st["have"]["BOP"]["obs_hint"] == 3, st["have"]["BOP"])
ck("new vintage banked in the same walk", "NEW2_2026_JUN_VINTAGE" in st["have"], None)
ck("held slow flow kept its copy", S3MEM[held_key] == held_before and "refresh_cut" in st["have"]["SLOWHELD"],
   st["have"]["SLOWHELD"])
ck("struck flow retried after a week (2nd strike)", st["failures"]["SLOWNEW"]["tries"] == 2, st["failures"]["SLOWNEW"])
ck("vintage not redrained", L.ROOT + "src/NEW_2026_MAY_VINTAGE.xml.gz" not in UPLOADS, UPLOADS)
ck("links bounded", all(o["_secs"] <= L.BUDGET_S + 15 for o in outs), [o["_secs"] for o in outs])
ck("redrain finished", (st.get("redrain") or {}).get("finished"), st.get("redrain"))

# 4) unchanged body not re-uploaded
UPLOADS.clear(); SLOW.discard("SLOWHELD")
run({"redrain": True})
ck("unchanged BOP not re-uploaded", L.ROOT + "src/BOP.xml.gz" not in UPLOADS and
   json.loads(S3MEM[L.STATE_KEY])["have"]["BOP"]["unchanged"] is True, UPLOADS)

# 5) a queue head at 3 attempts becomes a named failure, not a silent pop
st = json.loads(S3MEM[L.STATE_KEY])
st["queue"] = [["GHOST_2026_MAY_VINTAGE", 3]]; st["phase"] = "DRAIN"
S3MEM[L.STATE_KEY] = json.dumps(st).encode()
run({})
st = json.loads(S3MEM[L.STATE_KEY])
ck("3-attempt head named", st["failures"].get("GHOST_2026_MAY_VINTAGE", {}).get("tries") == 1, st["failures"].get("GHOST_2026_MAY_VINTAGE"))
print("HARNESS " + ("GREEN" if not fails else "RED: " + ",".join(fails)))
sys.exit(1 if fails else 0)
