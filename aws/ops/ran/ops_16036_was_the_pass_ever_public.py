"""ops 16036 - read-only: does any stored version of the public code, or any commit message, hold the service secret, an earlier one, or a word made
from one (door key, pass, bucket word)? The values stay in memory. Public: yes or no and counts; places, if any, only sealed."""
from pathlib import Path
import json
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))


def objects(mirror):
    """Every stored version with its bytes; archives are opened."""
    names = subprocess.run(["git", "cat-file", "--batch-all-objects", "--batch-check=%(objectname) %(objecttype)"], cwd=mirror, check=True, capture_output=True, text=True).stdout.split("\n")
    want = [n.split()[0] for n in names if n.endswith((" blob", " commit", " tag"))]
    p = subprocess.Popen(["git", "cat-file", "--batch"], cwd=mirror, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    for w in want:
        p.stdin.write((w + "\n").encode())
        p.stdin.flush()
        size = int(p.stdout.readline().split()[2])
        data = p.stdout.read(size)
        p.stdout.read(1)
        yield w, data
    p.stdin.close()
    p.wait()


def opened(data):
    import zlib
    if data[:2] != b"\x1f\x8b":
        return data
    try:
        return zlib.decompressobj(31).decompress(data, 400_000_000)
    except zlib.error:
        return data


def main():
    import base64
    import boto3
    import door_bucket
    import sealed_report
    import service_secret as s
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    with report("ops_16036_was_the_pass_ever_public") as r:
        r.heading("ops 16036 - was the lock's own secret ever in the public code")
        secrets = {}
        for name in (s.FIRST, s.SECOND):
            try:
                for v in ssm.get_parameter_history(Name=name, WithDecryption=True)["Parameters"]:
                    secrets.setdefault(v["Value"], "%s v%s" % (name.rsplit("/", 1)[1], v["Version"]))
            except ssm.exceptions.ParameterNotFound:
                pass
        look = {}
        for value, which in secrets.items():
            for use, word in [("secret", value)] + [(u, door_bucket.made(value, u)) for u in ("key", "pass", "bucket")]:
                look[word.encode()] = "%s of %s" % (use, which)
                look[base64.b64encode(word.encode()).rstrip(b"=")] = "%s of %s, base64" % (use, which)
        r.log("secrets known to the store: %d; words looked for: %d; the shortest has %d characters" % (len(secrets), len(look), min(map(len, look))))
        hits, n = [], 0
        with tempfile.TemporaryDirectory() as d:
            subprocess.run(["git", "clone", "-q", "--mirror", "https://github.com/ElMooro/si.git", d + "/m"], check=True)
            for sha, data in objects(d + "/m"):
                n += 1
                text = opened(data)
                for word, what in look.items():
                    if word in text:
                        hits.append([sha, what])
        r.log("stored versions and messages read: %d; found in: %d" % (n, len(hits)))
        if hits:
            for line in sealed_report.seal(json.dumps(hits)).splitlines():
                r.log(line)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
