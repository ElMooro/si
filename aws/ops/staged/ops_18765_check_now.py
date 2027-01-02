"""ops 18765 - Khalid, 2027-01-01: "you should scan my playlists daily and add anything new". Presses Check now once, so the next visit of his own laptop or
phone looks through every list and his channel. Counts only."""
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
    with report("ops_18765_check_now") as rep:
        d = L.put({"scan": True}, tok)
        y = d.get("daily") or {}
        rep.log("lists %s, due now %s, code %s" % (y.get("n"), y.get("waiting"), d.get("code")))


if __name__ == "__main__":
    main()
