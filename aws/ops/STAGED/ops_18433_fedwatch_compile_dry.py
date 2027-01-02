"""ops 18433 (read only) - failing-engines task, Jan 1: FedWatch's runs of Dec 30 and 31 stopped at the compile step.
This repeats today's run in the runner with a client that reads the bucket but keeps every write in memory (nothing is
written to AWS), and prints where the compile step stops: the exception type, its message cut short, and the file and
line in the engine. Yahoo and the Fed's calendar page are asked once each, as the engine asks."""
from pathlib import Path
import io
import re
import sys
import traceback

ROOT = Path(__file__).resolve().parents[3]
SRC = ROOT / "aws" / "lambdas" / "justhodl-fedwatch-rate-probability" / "source"
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(SRC)]
SCRUB = re.compile(r"(https?://\S+|[A-Za-z0-9_\-]{40,})")


class Body(io.BytesIO):
    pass


class KeepWrites:
    """get/head read the bucket unless this run wrote the key; put keeps bytes in memory only."""
    def __init__(self, real):
        self.real, self.mem = real, {}
        self.exceptions = real.exceptions

    def put_object(self, Bucket, Key, Body, **kw):
        if kw.get("IfNoneMatch") == "*" and Key in self.mem:
            raise self.real.exceptions.ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.mem[Key] = Body if isinstance(Body, bytes) else Body.read()
        return {}

    def get_object(self, Bucket, Key, **kw):
        if Key in self.mem:
            raw = self.mem[Key]
            return {"Body": Body(raw), "ContentLength": len(raw)}
        return self.real.get_object(Bucket=Bucket, Key=Key, **kw)

    def head_object(self, Bucket, Key, **kw):
        if Key in self.mem:
            return {"ContentLength": len(self.mem[Key])}
        return self.real.head_object(Bucket=Bucket, Key=Key, **kw)

    def __getattr__(self, name):
        raise AttributeError("write-free client has no " + name)


def main():
    import boto3
    from ops_report import report
    import fedwatch_research_store as S
    with report("ops_18433_fedwatch_compile_dry") as r:
        r.heading("ops 18433 - FedWatch compile, dry")
        c = KeepWrites(boto3.client("s3", region_name="us-east-1"))
        b = "justhodl-dashboard-live"
        try:
            macro = S.snapshot(c, b, S.SOURCES[0])
            legacy = {}
            for k in S.SOURCES[1:]:
                try:
                    legacy[k] = S.snapshot(c, b, k)
                except Exception as e:  # noqa: BLE001
                    if not S.missing(e):
                        raise
                    legacy[k] = None
            col = S.collect(c, b)
            r.log("collected: %d requests, calendar http %s, quotes http %s" % (col["provider_requests"], col["calendar"].get("http_status"),
                  sorted({str(q.get("http_status")) for q in col["quotes"].values()})))
            inputs = {"contract": "fedwatch-native-inputs.v1", "macro": macro, "legacy": legacy, "collection": col, "generated_at": S.now()}
            out = S.compile_output(inputs, S.reader(c, b))
            r.ok("compile passed today: generated %s, quality %s" % (out.get("generated_at"), str(out.get("quality"))[:200]))
        except Exception as e:  # noqa: BLE001
            tb = traceback.extract_tb(e.__traceback__)
            for fr in tb[-6:]:
                r.log("at %s:%d in %s" % (Path(fr.filename).name, fr.lineno, fr.name))
            r.log("%s: %s" % (type(e).__name__, SCRUB.sub("<x>", str(e))[:400]))
            r.warn("compile stops")
        r.log("writes kept in memory only: %d" % len(c.mem))


if __name__ == "__main__":
    main()
