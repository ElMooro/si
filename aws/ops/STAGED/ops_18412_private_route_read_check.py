"""ops 18412 (read only) - failing-engines task, Dec 27: does the data proxy accept the current service secret on the private
file route? GET (never PUT) /private-artifact for the risk sizer's and the snapshot's kinds, with the current secret, with
nothing, and with the engines' own sign-in pass. Only HTTP status codes and the short refusal word are printed; no value, no
body content."""
from pathlib import Path
import json
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
BASE = "https://justhodl-data-proxy.raafouis.workers.dev/private-artifact?kind="


def ask(url, headers):
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-PrivateArtifacts/20260909", **headers})
    opener = urllib.request.build_opener()
    try:
        import jh_pass
        with jh_pass.plain_open(opener, req, timeout=20) as r:   # the unpatched open: only the headers given here are sent
            return r.status, ""
    except urllib.error.HTTPError as e:
        word = ""
        try:
            word = str(json.loads(e.read() or b"{}").get("error", ""))[:40]
        except Exception:  # noqa: BLE001
            pass
        return e.code, word


def main():
    import boto3
    from ops_report import report
    import jh_pass
    token = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    with report("ops_18412_private_route_read_check") as r:
        r.heading("ops 18412 - private file route, read only")
        for kind in ("risk-sizer", "portfolio-snapshot", "portfolio-risk", "portfolio-sizer"):
            url = BASE + kind
            for label, hdr in (("service secret", {"X-JH-Service-Token": token}),
                               ("engine pass", jh_pass.headers(url)),
                               ("secret + pass", {"X-JH-Service-Token": token, **jh_pass.headers(url)})):
                code, word = ask(url, hdr)
                r.log("%s with %s: HTTP %s %s" % (kind, label, code, word))


if __name__ == "__main__":
    main()
