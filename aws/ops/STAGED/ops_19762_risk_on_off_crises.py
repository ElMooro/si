"""ops 19762 - Risk on, risk off 2.0.0 (Khalid, 2027-01-01 20:45 UTC: his own risk lists, and "they must have sustained 1998 crisis, 2008, 2019 crisis"): wait for
the deploys, run the engine and its readers in their daily order, and check that every vote held up in the three crises and that all of them give the same call.
Counts, dates and the call only. The list job (risk-lists.yml) runs first: it puts the peso's official rates in the bank."""
from pathlib import Path
import base64
import gzip
import io
import json
import sys
import time
import urllib.request
import zipfile

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"
CHAIN = ("justhodl-risk-on-off", "justhodl-regime-verdict", "justhodl-decision-desk", "justhodl-best-trades", "justhodl-tool-verdicts", "justhodl-moves")
s3 = boto3.client("s3", region_name="us-east-1")
lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))


def get(key):
    raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def has_it(fn):
    f = lam.get_function(FunctionName=fn)
    if f["Configuration"].get("LastUpdateStatus") != "Successful" or f["Configuration"].get("State") != "Active":
        return False
    z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()))
    return all(p.name in z.namelist() and z.read(p.name) == p.read_bytes() for p in (ROOT / "aws/lambdas" / fn / "source").glob("*.py"))


with report("ops_19762_risk_on_off_crises") as r:
    t0, bad = time.time(), []
    for fn in CHAIN:
        while not has_it(fn):
            if time.time() - t0 > 2400:
                r.fail(fn + " is not deployed")
                sys.exit(1)
            time.sleep(15)
        r.log("%s deployed after %d s" % (fn, time.time() - t0))
    peso = get("risk-on-off-bank/v1/before-CLP.json.gz")["rows"]
    r.log("peso rates %d, %s to %s" % (len(peso), peso[0][0], peso[-1][0]))
    for fn in CHAIN:
        a = lam.invoke(FunctionName=fn, Payload=b"{}", LogType="Tail")
        tail = base64.b64decode(a.get("LogResult", "")).decode(errors="replace")
        r.log("%s: %s" % (fn, a["Payload"].read().decode()[:3000 if fn == CHAIN[0] else 500]))
        r.log("REPORT: " + " ".join(x for x in tail.splitlines() if x.startswith("REPORT")))
        if a.get("FunctionError"):
            r.log(tail[-2500:])
            r.fail(fn + " stopped")
            sys.exit(1)
    d, rv, dd, bt, mv, li = (get("data/%s.json" % x) for x in ("risk-on-off", "regime-verdict", "decision-desk", "best-trades", "moves", "risk-on-off/lists"))
    c, side = d["call"], d["call"]["state"]
    ax = next(x for x in rv["axes"] if x["id"] == "risk")
    topic = next((x for x in dd.get("topics") or dd.get("macro") or [] if x.get("id") == "risk"), {})
    r.log("call %s since %s, %d on %d off of %d; regime %s %s; decisions %s (%s); best trades %s %s" % (side, c["since"], c["on"], c["off"], c["of"], rv["headline"]["risk"], ax["score"], topic.get("label"), topic.get("score"), bt["market"]["action"], bt["market"].get("by")))
    want = {"on": ("up", "buy"), "off": ("down", "wait")}[side]
    if ax["call"] != want[0] or (ax.get("by") or {}).get("of") != c["of"]:
        bad.append("Market regime")
    if topic and topic.get("call") != want[0]:
        bad.append("Final decisions")
    if bt["market"]["action"] != want[1]:
        bad.append("Best trades")
    v = [m for m in d["metrics"] if m["votes"]]
    if c["of"] != 28 or d["slipped"] or not all(m["crisis"]["all3"] for m in v):
        bad.append("votes %d, slipped %s" % (c["of"], d["slipped"]))
    if d["missing"]:
        r.log("missing %s" % d["missing"])
    for m in d["metrics"]:
        k = m["crisis"]
        r.log("%-8s %s %s %s %s repo %s luck %s vote %s since %s from %s" % (m["id"], "votes" if m["votes"] else "shown", k["c98"]["s"], k["c08"]["s"], k["c20"]["s"], k["repo"]["s"], k["luck"], m["vote"], m["since"], m["from"]))
    q = d["record"]
    r.log("record " + json.dumps({"early": {k: q["early"][k] for k in ("fall_on", "fall_off", "luck", "order")}, "late": {k: q["late"][k] for k in ("fall_on", "fall_off", "luck", "order", "no_covid")}, "outside": q["outside"], "alarms": q["alarms"], "before": {k: q["before"][k] for k in ("state", "since", "on", "late", "no_covid", "alarms", "spells")}}))
    r.log("lists %s %s %s %s" % (li["as_of"], li["captured"], json.dumps(li["onoff"]), json.dumps(li["about"])))
    r.log("moves %s" % json.dumps(next((x for x in mv.get("rows") or [] if x.get("id") == "riskon"), None))[:400])
    if bad:
        r.fail("not as it should be: " + "; ".join(map(str, bad)))
        sys.exit(1)
