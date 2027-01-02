"""ops 7705 - read only. justhodl-signal-genealogy now gets past the artifact size budget (192 MiB) but stops with
complete_original_archive_required: the original checkpoint holds fewer entries than the original revisions it lists.
Run the engine's own runtime on the runner (S3 reads only; any write is refused and stops the run) and, at the
checkpoint step, list which original objects are expected but not in the cache, then stop before anything is written."""
from datetime import datetime, timezone
from pathlib import Path
import io
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
for p in (str(ROOT / "aws" / "shared"), str(ROOT / "aws/lambdas/justhodl-signal-genealogy/source")):
    sys.path.insert(0, p)


class Stop(Exception):
    pass


class ReadOnly:
    def __init__(self, real):
        self.real = real

    def __getattr__(self, name):
        if name.startswith(("put_", "delete_", "copy_", "create_", "complete_", "upload_", "abort_", "restore_")):
            def refuse(*a, **k):
                raise Stop("write refused: " + name)
            return refuse
        return getattr(self.real, name)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import genealogy_cache_checkpoint as checkpoint
    import genealogy_native_runtime as runtime

    real = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=8, read_timeout=60,
                                                                       retries={"mode": "standard", "total_max_attempts": 4}))
    client = ReadOnly(real)
    with report("ops_7705_genealogy_archive_gap") as r:
        r.heading("ops 7705 - signal genealogy: which originals the checkpoint misses (read only)")

        def snap(c, bucket, bound, cutoff):
            rows = [row for row, _ in bound.expected.values()]
            keys = [k[0] for k in bound.cache.db.execute("SELECT key FROM originals ORDER BY key")]
            have = set(keys)
            missing = [row for row in rows if row["key"] not in have]
            extra = sorted(have - {row["key"] for row in rows})
            r.log("expected originals %d, in cache %d, missing %d, extra %d" % (len(rows), len(keys), len(missing), len(extra)))
            prefixes = {}
            for row in missing:
                pre = row["key"].rsplit("/", 1)[0]
                prefixes[pre] = prefixes.get(pre, 0) + 1
            r.log("missing by folder: %s" % sorted(prefixes.items(), key=lambda kv: -kv[1])[:15])
            for row in missing[:25]:
                r.log("  missing %s %s bytes %s" % (row["key"], row.get("bytes"), row.get("last_modified")))
            for k in extra[:10]:
                r.log("  extra %s" % k)
            raise Stop("stopped at checkpoint (nothing written)")

        checkpoint.snapshot = snap
        t = time.time()
        cutoff = datetime.now(timezone.utc).isoformat()
        try:
            with tempfile.TemporaryDirectory(prefix="g7705-") as d:
                runtime.run(client, client, cutoff, Path(d) / "run", lambda phase: r.log("phase %s at %.0fs" % (phase, time.time() - t)))
            r.warn("run finished without reaching the checkpoint")
        except Stop as e:
            r.ok("%s after %.0fs" % (e, time.time() - t))
        except Exception as e:  # noqa: BLE001
            import traceback
            r.fail("%s: %s after %.0fs" % (type(e).__name__, e, time.time() - t))
            for line in traceback.format_exc().splitlines()[-15:]:
                r.log("    " + line[:300])


if __name__ == "__main__":
    main()
