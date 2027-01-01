"""ops 18765 - a playlist whose address came in cut short: its mark (not the address) to compare with, and its name given to his own computer to look up
on YouTube. arg "find" asks his devices; without it only what is there is read. No name of a list and no address is printed."""
from collections import Counter
from pathlib import Path
import hashlib
import importlib.util
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import boto3  # noqa: E402
from ops_report import report  # noqa: E402

spec = importlib.util.spec_from_file_location("look", ROOT / "aws/ops/staged/ops_18769_channel_and_devices.py")
L = importlib.util.module_from_spec(spec)
spec.loader.exec_module(L)


def main():
    tok = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    print("::add-mask::" + tok)
    with report("ops_18765_cut_list") as rep:
        cut = [x for x in L.ask(L.R + "?lists=1", tok).get("lists", []) if x["id"].startswith("PL") and len(x["id"]) not in (18, 34)]
        for x in cut:
            rep.log("cut list: %d signs, mark %s" % (len(x["id"]), hashlib.sha256(("jh" + x["id"]).encode()).hexdigest()[:24]))
        f = L.ask(L.R + "?find=1", tok)
        if cut and not f.get("asked"):
            f = L.put({"find": "Richard Wyckoff"}, tok)
            rep.log("his devices are asked to look the name up: %s" % bool(f.get("asked")))
        rep.log("looked up: asked %s, answered %s, %s" % (L.ago(f.get("asked")), L.ago(f.get("at")), dict(Counter(str(m.get("kind")) for m in f.get("matches", [])))))
        for x in cut:
            rep.log("matches that begin with the cut address: %d" % sum(m["id"].startswith(x["id"]) for m in f.get("matches", [])))


if __name__ == "__main__":
    main()
