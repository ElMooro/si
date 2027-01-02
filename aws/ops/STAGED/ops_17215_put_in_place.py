"""ops 17215 (Khalid 2026-12-24 13:54 UTC) - three small, tested changes put in place now, because the deploy queue is hours deep: only the named files
of the running code are replaced by the ones on main (the queue will deploy the same again).  Then the research track record runs once.
Way back: git revert of the commits and a deploy."""
from pathlib import Path
import base64
import hashlib
import io
import subprocess
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
WHAT = {"justhodl-symdir": ["directory_index.py", "asked.py", "lists_door.py"], "justhodl-research-backtest": ["lambda_function.py"], "justhodl-dr-snapshot": ["lambda_function.py"]}


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_17215_put_in_place") as r:
        r.heading("ops 17215 - three small changes put in place")
        r.log("main at %s" % subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=ROOT).stdout.strip())
        for fn, files in WHAT.items():
            f = lam.get_function(FunctionName=fn)
            c = f["Configuration"]
            old = urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()
            assert base64.b64encode(hashlib.sha256(old).digest()).decode() == c["CodeSha256"], "download differs"
            src, buf, changed = ROOT / "aws/lambdas" / fn / "source", io.BytesIO(), []
            with zipfile.ZipFile(io.BytesIO(old)) as a, zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
                for i in a.infolist():
                    if i.filename not in files:
                        z.writestr(i, a.read(i.filename), zipfile.ZIP_DEFLATED)
                for name in files:
                    new = (src / name).read_bytes()
                    if name not in a.namelist() or a.read(name) != new:
                        changed.append(name)
                    info = zipfile.ZipInfo(name, (2026, 12, 24, 0, 0, 0))
                    info.external_attr = 0o644 << 16
                    z.writestr(info, new, zipfile.ZIP_DEFLATED)
            if not changed:
                r.log("%s: already there" % fn)
                continue
            lam.update_function_code(FunctionName=fn, ZipFile=buf.getvalue(), RevisionId=c["RevisionId"])
            for _ in range(40):
                s = lam.get_function_configuration(FunctionName=fn)
                if s["LastUpdateStatus"] != "InProgress":
                    break
                time.sleep(1.5)
            r.log("%s: %s, %s" % (fn, ", ".join(changed), s["LastUpdateStatus"]))
        x = lam.invoke(FunctionName="justhodl-research-backtest", InvocationType="Event", Payload=b"{}")
        r.ok("the track record was started (%d)" % x["StatusCode"])


if __name__ == "__main__":
    main()
