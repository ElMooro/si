"""Crypto tools, step 7: first real run of the strategies engine's documents on the runner (arg writes), then the crypto desk engine dry: its
tool lines, the fees table's shape and the screener's coverage. DefiLlama figures are public."""
from pathlib import Path
import importlib.util
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def engine(n):
    src = ROOT / "aws" / "lambdas" / n / "source"
    sys.path.insert(0, str(src))
    spec = importlib.util.spec_from_file_location(n.replace("-", "_"), src / "lambda_function.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


with report("ops_19907_crypto_desk_first_run") as r:
    r.log(json.dumps(engine("justhodl-crypto-strategies").run({}, log=r.log)))
    o = engine("justhodl-crypto-desk").run({"dry": True}, log=r.log)
    d, s, f = o["desk"], o["screener"], o["fees"]
    r.log("missing %s notes %s" % (d["missing"], d["notes"]))
    for t in d["tools"]:
        r.log("TOOL %s | %s | %s | %s" % (t["g"], t["n"], t["now"], t["at"]))
    r.log("fees n %s with coin %s total %s chains %s history %s" % (f["n"], f["with_coin"], f["total30"], f["chain30"], {k: (v["n"], len(v["v"]), v["d"][0]) for k, v in f.get("history", {}).items()}))
    for x in f["apps"][:25] + f["chains"][:14]:
        r.log("FEE %s" % {k: v for k, v in x.items() if k not in ("id",)})
    r.log("PAY %s" % [(x["n"], x["s"], x["hy"]) for x in f["paying"][:15]])
    cov = {}
    for x in s["rows"]:
        for k in x:
            cov[k] = cov.get(k, 0) + 1
    r.log("screener n %s sum %s coverage %s" % (s["n"], s["sum"], cov))
    r.log("spy %s" % s["spy"])
    fl = {}
    for x in s["rows"]:
        for k in x.get("fl") or []:
            fl[k] = fl.get(k, 0) + 1
    r.log("flags %s sizes %s" % (fl, {k: len(json.dumps(v)) // 1024 for k, v in o.items()}))
