"""ops 7977 - dry runs in this runner (reads S3, writes nothing): peak memory of the justhodl-eia-series route build
(/aeo/2015, /seds: the routes the Dec 12-14 runs died on) and of justhodl-provider-series providers (snb and the other big
ones), new code against the deployed code, each in its own process under an 8 GB address-space limit.  Also lists which
providers the next provider-series run would rebuild (signature changed since the state)."""
from pathlib import Path
import json
import os
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
EIA_OLD = "af1ec34d7"         # 1.1.1, deployed
PS_OLD = "8b5e9c947"          # 1.2.0, deployed


class RO:
    """S3 client that reads for real and discards every write."""
    def __init__(self, real):
        self.r = real
        self.put = 0
        self.nput = 0

    def put_object(self, **kw):
        self.put += len(kw.get("Body") or b"")
        self.nput += 1
        return {}

    def delete_object(self, **kw):
        return {}

    def __getattr__(self, n):
        return getattr(self.r, n)


def worker(spec):
    import resource
    resource.setrlimit(resource.RLIMIT_AS, (8 * 1024 ** 3, 8 * 1024 ** 3))
    sys.path.insert(0, spec["src"])
    sys.path.insert(1, str(ROOT / "aws" / "shared"))
    t = time.time()
    out = {}
    try:
        import lambda_function as E
        E.s3 = RO(E.s3)
        if spec["engine"] == "eia":
            leaves = E.jget(E.BANK + "_catalog/leaves.json.gz") or {}
            lstate = (E.jget(E.BANK + "catalog.json") or {}).get("leaf_state") or {}
            route = spec["route"]
            meta, stb = leaves[route], lstate.get(route) or {}
            f = meta.get("default_frequency")
            keys = E.page_keys(route, f)
            f, fields, n, k = E.plan(route, meta, stb)
            out.update(pages=len(keys), n=n, k=k)
            acc, multi, kcols, nf = E.build_pass(route, f, fields, keys, n, k, 0, {}, None)
            out["series"] = len(acc)
            out["values"] = sum(len(r["o"]) for r in acc.values())
            listing, codes = E.write_pass(route, acc, n, k, 0)
            out["listed"] = len(listing)
        else:
            res = E.A.ADAPTERS[spec["provider"]]["build"](E.Ctx())
            rows, n, cats = E.write_provider(spec["provider"], res)
            out.update(rows=len(rows), shards=n)
        out["written_mb"] = round(E.s3.put / 1e6, 1)
        out["ok"] = True
    except MemoryError:
        out["ok"] = False
        out["error"] = "MemoryError at the 8 GB address-space limit"
    except Exception as e:  # noqa: BLE001
        out["ok"] = False
        out["error"] = repr(e)[:300]
    out["peak_mb"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0)
    out["seconds"] = round(time.time() - t, 1)
    print("RESULT " + json.dumps(out))


def run(spec, timeout=1500):
    try:
        p = subprocess.run([sys.executable, __file__, "--worker", json.dumps(spec)], capture_output=True, text=True, timeout=timeout,
                           env=dict(os.environ, MALLOC_ARENA_MAX="4"))
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": "timed out after %d s" % timeout}
    for line in p.stdout.splitlines():
        if line.startswith("RESULT "):
            return json.loads(line[7:])
    return {"ok": False, "error": "no result rc=%s %s" % (p.returncode, (p.stderr or "")[-400:])}


def old_tree(commit, rel):
    d = tempfile.mkdtemp(prefix="old_")
    names = subprocess.run(["git", "-C", str(ROOT), "ls-tree", "--name-only", commit, rel + "/"], capture_output=True, text=True).stdout.split()
    for nm in names:
        if nm.endswith(".py"):
            body = subprocess.run(["git", "-C", str(ROOT), "show", "%s:%s" % (commit, nm)], capture_output=True).stdout
            Path(d, Path(nm).name).write_bytes(body)
    # the xlrd package rides along unchanged
    if (ROOT / rel / "xlrd").exists() and not Path(d, "xlrd").exists():
        os.symlink(ROOT / rel / "xlrd", Path(d, "xlrd"))
    return d


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    eia_new = str(ROOT / "aws/lambdas/justhodl-eia-series/source")
    ps_new = str(ROOT / "aws/lambdas/justhodl-provider-series/source")
    with report("ops_7977_series_memory_dry_runs") as r:
        r.heading("ops 7977 - dry memory runs (no writes)")
        eia_old = old_tree(EIA_OLD, "aws/lambdas/justhodl-eia-series/source")
        ps_old = old_tree(PS_OLD, "aws/lambdas/justhodl-provider-series/source")
        r.section("justhodl-provider-series: what the next run rebuilds")
        sys.path.insert(0, ps_new)
        sys.path.insert(1, str(ROOT / "aws" / "shared"))
        import lambda_function as PE
        PE.s3 = RO(PE.s3)
        st = json.loads(s3.get_object(Bucket=B, Key="data/warm/provider-series/_state.json")["Body"].read())
        due = []
        for slug in sorted(PE.A.ADAPTERS):
            cur = (st.get("providers") or {}).get(slug) or {}
            try:
                sig = PE.A.ADAPTERS[slug]["sig"](PE.Ctx())
            except Exception as e:  # noqa: BLE001
                sig = "error %s" % e
            if not (sig and sig == cur.get("sig") and cur.get("status") == "built"):
                due.append(slug)
        r.log("due (signature changed or not built): %s" % ", ".join(due))
        r.section("justhodl-provider-series dry builds")
        for slug in ["snb"] + [s for s in due if s != "snb"][:8] + ["cftc", "coinmetrics", "fed-board"]:
            for label, src in (("new", ps_new), ("old", ps_old)):
                if label == "old" and slug not in ("snb",):
                    continue
                res = run({"engine": "ps", "src": src, "provider": slug})
                (r.ok if res.get("ok") and res.get("peak_mb", 9999) < 2400 else r.warn)("%s %s: %s" % (slug, label, json.dumps(res)))
        r.section("justhodl-eia-series dry builds")
        for route in ("/aeo/2015", "/seds"):
            for label, src in (("new", eia_new), ("old", eia_old)):
                res = run({"engine": "eia", "src": src, "route": route})
                (r.ok if res.get("ok") and res.get("peak_mb", 9999) < 2400 else r.warn)("%s %s: %s" % (route, label, json.dumps(res)))


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--worker":
        worker(json.loads(sys.argv[2]))
    else:
        main()
