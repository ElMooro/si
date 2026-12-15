"""ops 7967 - after the v1.1.0 deploy of justhodl-imf-full: confirm the live code is 1.1.0 (zip read, nothing
printed but the version line), snapshot state and manifest, then start one run with the weekly schedule's own input
{"redrain": true} as an Event (the link takes up to ~11 min; ops 7968 reads the outcome)."""
from pathlib import Path
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-imf-full"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_7967_imf_full_invoke") as r:
        r.heading("ops 7967 - justhodl-imf-full v1.1.0 live run (Event, redrain)")
        f = lam.get_function(FunctionName=FN)
        c = f["Configuration"]
        r.kv(modified=c["LastModified"], sha=c["CodeSha256"][:16], timeout=c["Timeout"], memory=c["MemorySize"], state=c.get("State"),
             update=c.get("LastUpdateStatus"))
        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()))
        src = z.read("lambda_function.py").decode()
        ver = [ln for ln in src.splitlines() if ln.startswith("ENGINE_VERSION")]
        r.log("live %s; chain_guard bundled=%s" % (ver, "chain_guard.py" in z.namelist()))
        if "v1.1.0" not in (ver[0] if ver else ""):
            r.fail("live code is not v1.1.0 - not invoking")
            sys.exit(1)
        for key in ("data/warm/imf-full/manifest.json", "data/warm/imf-full/_state/state.json"):
            o = s3.get_object(Bucket=B, Key=key)
            d = json.loads(o["Body"].read())
            r.log("before %s written %s as_of=%s phase=%s queue=%s" % (key.split("/")[-1], o["LastModified"], d.get("as_of"), d.get("phase"),
                                                                   d.get("queue_left", len(d.get("queue") or []))))
        t = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="Event", Payload=json.dumps({"redrain": True}).encode())
        r.kv(invoked_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t)), status=resp["StatusCode"])
        r.ok("Event invoke accepted" if resp["StatusCode"] == 202 else "unexpected status")


if __name__ == "__main__":
    main()
