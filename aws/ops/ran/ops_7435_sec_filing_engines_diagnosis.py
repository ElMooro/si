#!/usr/bin/env python3
"""ops 7435 - read-only diagnosis (Khalid, 2026-12-11, audit item 13). justhodl-sec-10kq (data/10kq-filings.json, last
written 2026-11-16) and justhodl-sec-8k (data/8k-filings.json, last written 2026-10-16) stopped publishing; each prints
only the exception's type. This runs each engine's own handler once with its own SEC feed requests (the same four or
one feed reads it makes every 4 hours), with every S3 write kept in memory, and logs the first exception with its
traceback. Nothing is written to S3 and nothing is published. A found error is the result and ends green; only a
probe that could not run exits 1."""
from pathlib import Path
import importlib.util
import io
import sys
import traceback

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report

ENGINES = [("justhodl-sec-10kq", "data/10kq-filings.json"), ("justhodl-sec-8k", "data/8k-filings.json")]


class MemoryClient:
    def __init__(self, real):
        self.real, self.store, self.writes = real, {}, []

    def get_object(self, Bucket, Key, **kw):
        if Key in self.store:
            raw = self.store[Key]
            return {"Body": io.BytesIO(raw), "ContentLength": len(raw), "ETag": '"mem-%d"' % len(raw)}
        return self.real.get_object(Bucket=Bucket, Key=Key, **kw)

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body if isinstance(Body, bytes) else bytes(Body)
        self.writes.append(Key)
        return {}


def main():
    import boto3
    real = boto3.client("s3", region_name="us-east-1")
    real.head_bucket(Bucket="justhodl-dashboard-live")
    import sec_atom_store
    original_run = sec_atom_store.run
    with report("ops_7435_sec_filing_engines_diagnosis") as r:
        r.heading("7435 - SEC filing engines: why they stopped publishing (read-only)")
        for fn, key in ENGINES:
            r.section(fn)
            head = real.head_object(Bucket="justhodl-dashboard-live", Key=key)
            r.log("%s last written %s" % (key, head["LastModified"]))
            mem = MemoryClient(real)
            caught = {}

            def wrapped(*a, **kw):
                try:
                    return original_run(*a, **kw)
                except Exception as exc:  # noqa: BLE001
                    caught["tb"] = traceback.format_exc()
                    caught["exc"] = exc
                    raise

            sec_atom_store.run = wrapped
            path = ROOT / "aws" / "lambdas" / fn / "source" / "lambda_function.py"
            spec = importlib.util.spec_from_file_location(fn.replace("-", "_"), path)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            mod.boto3 = type("B", (), {"client": staticmethod(lambda *a, **k: mem), "resource": boto3.resource})
            out = mod.lambda_handler({}, None)
            r.log("handler returned %s" % str(out)[:400])
            if caught:
                exc = caught["exc"]
                r.log("FINDING: %s: %s" % (type(exc).__name__, str(exc)[:500]))
                r.log("traceback:\n" + caught["tb"][-2500:])
            else:
                r.ok("%s would publish (writes kept in memory: %d)" % (fn, len(mem.writes)))
            sec_atom_store.run = original_run


if __name__ == "__main__":
    try:
        main()
    except Exception:  # noqa: BLE001 - only a probe that could not run goes red
        traceback.print_exc()
        sys.exit(1)
