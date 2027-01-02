"""ops 7702 - cycle-clock / macro-nowcast fail in phase "compile" inside Lambda since 2026-12-11, but the same code
compiles, retains and would publish on the runner today (ops 7701). This op narrows the difference:

1. The deployed packages against the repo: every .py in the function's ZIP vs aws/lambdas/<fn>/source + aws/shared.
2. Replay on the runner with the bucket AS IT WAS when the Lambda failed (each source read at the object version that
   was live at 2026-12-13 13:30 UTC, and for nowcast also 2026-12-12 18:43 UTC); writes kept in memory, nothing written.
3. One live run of each engine (fresh request id; cycle ~35 s, nowcast ~5 s) and the request doc it leaves. A run that
   completes publishes the engine's normal daily document (its schedule would do the same). Run once.
"""
from datetime import datetime, timezone
from pathlib import Path
import hashlib
import io
import json
import sys
import time
import traceback
import urllib.request
import uuid
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
REGION = "us-east-1"
BUCKET = "justhodl-dashboard-live"
ENGINES = (("justhodl-cycle-clock", "cycle_research_store", "cycle-native-inputs.v1"),
           ("justhodl-macro-nowcast", "nowcast_research_store", "nowcast-native-inputs.v1"))


class AsOf:
    """Reads each key at the version live at `at`; writes kept in memory."""

    def __init__(self, real, at, r):
        self.real, self.at, self.mem, self.r, self.vid = real, at, {}, r, {}

    def version(self, key):
        if key in self.vid:
            return self.vid[key]
        best = None
        kw = {"Bucket": BUCKET, "Prefix": key}
        page = self.real.list_object_versions(**kw)
        for v in page.get("Versions") or []:
            if v["Key"] == key and v["LastModified"] <= self.at and (best is None or v["LastModified"] > best["LastModified"]):
                best = v
        self.vid[key] = best["VersionId"] if best else None
        if key.startswith("data/") and "/" not in key[5:]:
            self.r.log("  as of %s: %s -> %s" % (self.at.isoformat()[:16], key, best["LastModified"].isoformat()[:16] if best else "no version"))
        return self.vid[key]

    def get_object(self, Bucket, Key, **kw):
        if Key in self.mem:
            return {"Body": io.BytesIO(self.mem[Key]), "ETag": '"mem"'}
        if Key.startswith("data/") and "/" not in Key[5:]:  # top-level engine documents change daily
            vid = self.version(Key)
            if vid is None:
                err = Exception("NoSuchKey")
                err.response = {"Error": {"Code": "NoSuchKey"}}
                raise err
            return self.real.get_object(Bucket=Bucket, Key=Key, VersionId=vid)
        return self.real.get_object(Bucket=Bucket, Key=Key, **kw)

    def put_object(self, **kw):
        body = kw["Body"]
        self.mem[kw["Key"]] = body if isinstance(body, bytes) else str(body).encode()
        return {"ETag": '"mem"'}


def replay(r, store, shim, contract):
    phase, t = "snapshot", time.time()
    try:
        macro = store.snapshot(shim, BUCKET, store.SOURCES[0])
        legacy = {}
        for key in store.SOURCES[1:]:
            try:
                legacy[key] = store.snapshot(shim, BUCKET, key)
            except Exception as exc:  # noqa: BLE001
                if not store.missing(exc):
                    raise
                legacy[key] = None
        inputs = {"contract": contract, "macro": macro, "legacy": legacy, "generated_at": store.now()}
        phase = "compile"
        store.compile_output(inputs, store.reader(shim, BUCKET))
        r.ok("compile ok in %.1fs" % (time.time() - t))
    except Exception:  # noqa: BLE001
        r.fail("failed in phase %s after %.1fs" % (phase, time.time() - t))
        for line in traceback.format_exc().splitlines()[-22:]:
            r.log("    " + line[:400])


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    cfg = Config(retries={"max_attempts": 6, "mode": "adaptive"}, connect_timeout=10, read_timeout=200)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    with report("ops_7702_cycle_nowcast_lambda_only_failure") as r:
        r.heading("ops 7702 - cycle-clock / macro-nowcast: Lambda-only compile failure")
        r.section("1. deployed packages vs repo")
        for fn, _, _ in ENGINES:
            try:
                f = lam.get_function(FunctionName=fn)
                conf = f["Configuration"]
                r.log("%s handler=%s runtime=%s modified=%s memory=%s" % (fn, conf["Handler"], conf["Runtime"], conf["LastModified"], conf["MemorySize"]))
                raw = urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()
                z = zipfile.ZipFile(io.BytesIO(raw))
                diff, same = [], 0
                for name in z.namelist():
                    if not name.endswith(".py") or "/" in name:
                        continue
                    repo = ROOT / "aws" / "lambdas" / fn / "source" / name
                    if not repo.exists():
                        repo = ROOT / "aws" / "shared" / name
                    if not repo.exists():
                        diff.append(name + " (not in repo)")
                        continue
                    if hashlib.sha256(z.read(name)).hexdigest() == hashlib.sha256(repo.read_bytes()).hexdigest():
                        same += 1
                    else:
                        diff.append(name)
                r.log("%s: %d files identical to the repo; differ: %s" % (fn, same, diff[:40] or "none"))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s package: %s" % (fn, exc))

        for p in (str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-cycle-clock" / "source"),
                  str(ROOT / "aws" / "lambdas" / "justhodl-macro-nowcast" / "source")):
            sys.path.insert(0, p)
        import importlib
        r.section("2. replay with the bucket as it was")
        for fn, mod, contract in ENGINES:
            store = importlib.import_module(mod)
            stamps = [datetime(2026, 12, 13, 13, 30, tzinfo=timezone.utc)]
            if "nowcast" in fn:
                stamps.append(datetime(2026, 12, 12, 18, 43, tzinfo=timezone.utc))
            for at in stamps:
                r.log("%s as of %s" % (fn, at.isoformat()))
                replay(r, store, AsOf(s3, at, r), contract)

        r.section("3. one live run each")
        for fn, mod, _ in ENGINES:
            store = importlib.import_module(mod)
            rid = "ops7702-" + uuid.uuid4().hex[:16]
            t = time.time()
            try:
                resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=json.dumps({"request_id": rid}).encode())
                body = resp["Payload"].read().decode("utf-8", "replace")
                r.log("%s live run %.1fs FunctionError=%s: %s" % (fn, time.time() - t, resp.get("FunctionError"), body[:500]))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s invoke: %s" % (fn, exc))
            try:
                doc = s3.get_object(Bucket=BUCKET, Key=store.request_key(rid))["Body"].read().decode()[:500]
                r.log("request doc: " + doc)
            except Exception as exc:  # noqa: BLE001
                r.warn("request doc: %s" % exc)


if __name__ == "__main__":
    main()
