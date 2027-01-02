"""Packs each daily job of jobs.json with the files it runs on and puts it in the private daily-jobs-bank/v1/, where its AWS engine picks it up
(aws/shared/daily_parcel.py).  Runs on every push that touches such a file (daily-parcels.yml), after the job's own tests.
    python3 scripts/daily_parcel/build.py <folder> [job ...]        packs only
    python3 scripts/daily_parcel/build.py <folder> --put [job ...]  and puts them in the bank"""
import hashlib
import io
import json
import os
import subprocess
import sys
import tarfile
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
JOBS = json.loads((ROOT / "scripts/daily_parcel/jobs.json").read_text(encoding="utf-8"))
BUCKET, BANK = "justhodl-dashboard-live", "daily-jobs-bank/v1/"
NODE = ("https://nodejs.org/dist/v22.24.0/node-v22.24.0-linux-arm64.tar.gz", "c43161714546e5d65752727747aa2cec49248b03429bc26d406a8c1b097cee85")
KEEP = (".py", ".js", ".json")


def files(job):
    """the repository's files a job needs, as committed"""
    want = JOBS[job]["paths"] + ["aws/shared"]
    got = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z", "--"] + want, capture_output=True, check=True).stdout.decode().split("\0")
    return sorted(f for f in got if f.endswith(KEEP) and "/tests/" not in f and not (f.startswith("aws/shared/") and (f.count("/") > 2 or not f.endswith(".py"))))


def libs(where, arch):
    """the same numpy for the processor the job runs on: Booms and busts stays on the kind GitHub has, so its tested record doesn't move in the last digit"""
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--require-hashes", "--no-deps", "--only-binary=:all:", "--python-version", "3.12", "--platform", "manylinux_2_28_" + arch,
                    "--platform", "manylinux_2_27_" + arch, "--platform", "manylinux2014_" + arch, "--target", str(where), "-r", str(ROOT / "scripts/daily_parcel/libs.txt")], check=True)
    return [(where, p) for p in sorted(Path(where).rglob("*")) if p.is_file() and not {"tests", "__pycache__", "bin"} & set(p.relative_to(where).parts)]


def node():
    with urllib.request.urlopen(NODE[0], timeout=120) as f:
        b = f.read()
    if hashlib.sha256(b).hexdigest() != NODE[1]:
        raise SystemExit("node came as another file than the one pinned")
    with tarfile.open(fileobj=io.BytesIO(b)) as t:
        return t.extractfile(next(m for m in t.getmembers() if m.name.endswith("/bin/node"))).read()


def pack(job, lib, tool):
    """the same files give the same parcel, byte for byte"""
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as z:
        def add(name, b):
            i = zipfile.ZipInfo(name, (2027, 1, 1, 0, 0, 0))
            i.compress_type = zipfile.ZIP_DEFLATED
            z.writestr(i, b)
        for f in files(job):
            add(f, (ROOT / f).read_bytes())
        for base, p in lib if JOBS[job].get("libs") else []:
            add("lib/" + p.relative_to(base).as_posix(), p.read_bytes())
        if JOBS[job].get("node"):
            add("bin/node", tool)
    return out.getvalue()


def main(args):
    where, put = Path(args[0]), "--put" in args
    jobs = [a for a in args[1:] if a != "--put"] or list(JOBS)
    lib = {a: libs(where / ("lib-" + a), a) for a in {JOBS[j].get("arch", "aarch64") for j in jobs}}
    tool = node() if any(JOBS[j].get("node") for j in jobs) else None
    at = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    for j in jobs:
        b = pack(j, lib[JOBS[j].get("arch", "aarch64")], tool)
        sha = hashlib.sha256(b).hexdigest()
        (where / (j + ".zip")).write_bytes(b)
        print("%s: %.1f MB, %s" % (j, len(b) / 1e6, sha[:12]))
        if put:
            import boto3
            s3 = boto3.client("s3", region_name="us-east-1")
            key = "%s%s/%s.zip" % (BANK, j, sha[:20])
            s3.put_object(Bucket=BUCKET, Key=key, Body=b, ContentType="application/zip", CacheControl="no-store")
            s3.put_object(Bucket=BUCKET, Key=BANK + j + ".json", Body=json.dumps({"key": key, "sha256": sha, "commit": at, "run": JOBS[j]["run"]}).encode(), ContentType="application/json", CacheControl="no-store")
            for o in sorted(s3.list_objects_v2(Bucket=BUCKET, Prefix=BANK + j + "/").get("Contents", []), key=lambda o: o["LastModified"])[:-3]:
                s3.delete_object(Bucket=BUCKET, Key=o["Key"])                 # the last three parcels stay


if __name__ == "__main__":
    os.makedirs(sys.argv[1], exist_ok=True)
    main(sys.argv[1:])
