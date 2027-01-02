"""ops 16037 - read-only: names and dates of a few stored versions of the public code (by their git hash), never their content. Sealed."""
from pathlib import Path
import json
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))


def main():
    import boto3
    import door_bucket
    import sealed_report
    import service_secret as s
    from ops_report import report
    sys.path.insert(0, str(ROOT / "aws/ops/ran"))
    from ops_16036_was_the_pass_ever_public import objects, opened
    ssm = boto3.client("ssm", region_name="us-east-1")
    words = [door_bucket.made(s.value(ssm), u).encode() for u in ("key", "pass", "bucket")]
    with report("ops_16037_which_old_versions") as r:
        r.heading("ops 16037 - which old versions")
        with tempfile.TemporaryDirectory() as d:
            m = d + "/m"
            subprocess.run(["git", "clone", "-q", "--mirror", "https://github.com/ElMooro/si.git", m], check=True)
            git = lambda *a: subprocess.run(["git", *a], cwd=m, check=True, capture_output=True, text=True).stdout  # noqa: E731
            found = sorted({sha for sha, data in objects(m) if any(w in opened(data) for w in words)})
            out = []
            for sha in found:
                kind = git("cat-file", "-t", sha).strip()
                seen = git("log", "--all", "--format=%H %cI %an", "--name-status", "--find-object=" + sha).strip().splitlines()
                commits = [x.split()[0] for x in seen if x.strip() and len(x.split()[0]) == 40]
                on_main = [c for c in commits if subprocess.run(["git", "merge-base", "--is-ancestor", c, "refs/heads/main"], cwd=m).returncode == 0]
                refs = git("for-each-ref", "--contains", commits[-1], "--format=%(refname)").split()[:6] if commits else []
                out.append({"version": sha[:12], "kind": kind, "bytes": int(git("cat-file", "-s", sha)), "seen": seen[:30], "on_main": len(on_main), "refs": refs})
        r.log("versions: %d" % len(found))
        for line in sealed_report.seal(json.dumps(out)).splitlines():
            r.log(line)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
