"""ops 18767 - his own playlists, most of them private: read in his own signed-in Chrome, they come here sealed to a key only this account holds, and go on
his list of videos. Without a payload it makes the key and shows its public half. Counts only are printed, no name, no address, no title."""
from pathlib import Path
import gzip
import importlib.util
import json
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import boto3  # noqa: E402
from ops_report import report  # noqa: E402

spec = importlib.util.spec_from_file_location("look", ROOT / "aws/ops/staged/ops_18769_channel_and_devices.py")
L = importlib.util.module_from_spec(spec)
spec.loader.exec_module(L)
NAME, SEALED = "/justhodl/ops/playlists-seal", Path(__file__).with_name("ops_18767_sealed.pem")


def main():
    ssm = boto3.client("ssm", region_name="us-east-1")
    tok = ssm.get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    print("::add-mask::" + tok)
    with report("ops_18767_his_playlists") as rep, tempfile.TemporaryDirectory() as d:
        key, cert = Path(d) / "k.pem", Path(d) / "c.pem"
        if not SEALED.exists():
            subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:3072", "-nodes", "-days", "30", "-subj", "/CN=playlists", "-keyout", str(key), "-out", str(cert)], check=True, capture_output=True)
            ssm.put_parameter(Name=NAME, Value=key.read_text(), Type="SecureString", Overwrite=True)
            rep.log("certificate\n" + cert.read_text())
            return
        key.write_text(ssm.get_parameter(Name=NAME, WithDecryption=True)["Parameter"]["Value"])
        lists = json.loads(gzip.decompress(subprocess.run(["openssl", "cms", "-decrypt", "-binary", "-inform", "PEM", "-in", str(SEALED), "-inkey", str(key)], check=True, capture_output=True).stdout))
        home = lists.pop("home", "") if isinstance(lists, dict) else ""                            # his own channel, for the daily look for new playlists
        lists = lists.get("lists", []) if isinstance(lists, dict) else lists
        if home:
            rep.log("his channel is known: %s" % ("lists" in L.put({"home": home}, tok)))
        have = {v for x in L.ask(L.R + "?lists=1", tok).get("lists", []) for v in [x["id"]]}
        good = 0
        for x in lists:
            if x["id"] in have:                                                                 # it was tried while it was private: fresh again
                L.put({"droplist": x["id"]}, tok)
            good += "lists" in L.put({"addlist": x["id"], "title": x["title"]}, tok)
        doc = L.ask(L.R + "?lists=1", tok)
        new = [x for x in doc["lists"] if x["id"] in {y["id"] for y in lists}]
        rep.log("playlists sent %d, put on the list %d, on it before %d, ticked %d" % (len(lists), good, sum(x["id"] in have for x in lists), sum(bool(x["on"]) for x in new)))
        if good == len(lists):
            ssm.delete_parameter(Name=NAME)
            rep.log("the key is gone again")


if __name__ == "__main__":
    main()
