"""ops 18416 (read only in effect) - failing-engines task, Dec 27: a PUT to the private file route for a kind that does not exist
(the route answers 404 "unknown artifact" before it stores anything) tells whether a PUT with the current secret gets past the
sign-in checks. Also the same PUT shaped exactly as the engines' publish_private (urllib, same headers). Status codes only."""
from pathlib import Path
import json
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
BASE = "https://justhodl-data-proxy.raafouis.workers.dev/private-artifact?kind="


def put(url, headers, body=b"{}", plain=True):
    import jh_pass
    req = urllib.request.Request(url, data=body, method="PUT", headers=headers)
    try:
        opener = urllib.request.build_opener()
        with (jh_pass.plain_open(opener, req, timeout=20) if plain else opener.open(req, timeout=20)) as r:
            return r.status, ""
    except urllib.error.HTTPError as e:
        try:
            return e.code, str(json.loads(e.read() or b"{}").get("error", ""))[:40]
        except Exception:  # noqa: BLE001
            return e.code, ""


def main():
    import boto3
    from ops_report import report
    token = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    hdr = {"User-Agent": "JustHodl-PrivateArtifacts/20260909", "X-JH-Service-Token": token, "Content-Type": "application/json"}
    with report("ops_18416_private_put_check") as r:
        r.heading("ops 18416 - PUT past the sign-in checks?")
        for label, h, plain in (("secret only", hdr, True), ("secret, patched opener", hdr, False),
                                ("no secret", {k: v for k, v in hdr.items() if k != "X-JH-Service-Token"}, True)):
            code, word = put(BASE + "no-such-kind-ops18416", h, plain=plain)
            r.log("PUT unknown kind with %s: HTTP %s %s" % (label, code, word))


if __name__ == "__main__":
    main()
