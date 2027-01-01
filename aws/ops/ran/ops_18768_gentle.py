"""ops 18768 - while his laptop is slow: one video at a time (the shared speed goes down by itself to one every two minutes) and no second listening.
What is saved stays and the lists go on. ops_18764 switches the second listening on again. Counts only."""
from pathlib import Path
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
    with report("ops_18768_gentle") as rep:
        d = L.ask(L.R + "?lists=1", tok)
        for _ in range(3):
            if d.get("every", 0) < 110000:
                L.put({"hold": {"why": "", "ms": 0}}, tok)
                d = L.ask(L.R + "?lists=1", tok)
        L.put({"better": False}, tok)
        q = L.ask(L.R, tok)
        p = [x for x in d["lists"] if x["id"].startswith("PL")]
        rep.log("one video every %d s, rest %s, second listening %s" % (d["every"] / 1000, d.get("pause"), q.get("better")))
        rep.log("seen %s" % {k: (L.ago(v["at"]), v["v"], v.get("did")) for k, v in d["seen"].items()})
        rep.log("playlists %d, read %d, rows %d, saved %d, to go %d, not readable %d, in his brain %d" % (len(p), sum(x.get("kept") is not None for x in p), sum(x.get("kept") or 0 for x in p), sum(x["done"] for x in p), sum(x["left"] for x in p), sum(x["failed"] for x in p), q.get("total")))
        rep.log("each: %s" % [(x.get("kept"), x["done"]) for x in p])


if __name__ == "__main__":
    main()
