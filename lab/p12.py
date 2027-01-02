import os, sys, subprocess, json, time
if sys.argv[1:2] == ["--mode"]:
    mode = sys.argv[2]
    sys.path[:0] = ["scripts/boom_signs", "aws/shared"]
    os.environ["BOOM_CACHE"] = "/tmp/boom-cache-" + mode
    import numpy as np
    import run as R, store as S, join as J, hashlib
    real = S.s3()
    class RO:                                       # reads only: nothing is written from here
        def __getattr__(s, k):
            if k.startswith(("get_", "list_", "head_")): return getattr(real, k)
            return lambda *a, **q: {}
    S._S["c"] = RO()
    for m in (R.P, R.Z, R.I): m.main = lambda *a, **q: None
    if mode.startswith("tie"):
        import study as Y
        rank = Y.rank
        def same(x):
            with np.errstate(all="ignore"):
                m = 10. ** (9 - np.floor(np.log10(np.abs(x))))
                return rank(np.where(np.isfinite(m), np.round(x * m) / m, x))
        Y.rank = same
        for q in (J, R, R.K):
            if getattr(q, "rank", None) is rank: q.rank = same
    out = {}
    pl = J.plain
    J.plain = lambda *a, **q: out.setdefault("s%d" % len(out), pl(*a, **q))
    rs = J.record_so_far
    J.record_so_far = lambda *a, **q: out.setdefault("k%d" % len(out), rs(*a, **q))
    import atexit
    rk = J.ranks
    names = [k for q in J.ALL.values() for k in q]
    def see(a):
        out["x%03d %s" % (len(out), names[len(out)] if len(out) < len(names) else "")] = np.array(a)
        return rk(a)
    J.ranks = see
    d, r = R.main(lambda *a: None)
    np.savez("/tmp/p12-%s.npz" % mode, **out)
    json.dump(r, open("/tmp/p12-%s.json" % mode, "w"))
    sys.exit()
import numpy as np
from numpy._core import _multiarray_umath as u
have = [f for f in u.__cpu_dispatch__ if u.__cpu_features__.get(f)]
print(np.__version__, "dispatch on here:", have)
if "X86_V4" not in have: print("other processor"); sys.exit()
t = time.time()
P = {}
for m in ("full", "off"):
    e = dict(os.environ, OPENBLAS_NUM_THREADS="1")
    if m.endswith("off"): e["NPY_DISABLE_CPU_FEATURES"] = " ".join(have)
    P[m] = subprocess.Popen([sys.executable, __file__, "--mode", m], env=e, stderr=open("/tmp/err-" + m, "w"))
for m, p in P.items():
    if p.wait(): print(m, open("/tmp/err-" + m).read()[-900:])
print("%.0f s" % (time.time() - t))
def leaves(x, at=""):
    if isinstance(x, dict):
        for k, v in x.items(): yield from leaves(v, at + "/" + str(k))
    elif isinstance(x, list):
        for i, v in enumerate(x): yield from leaves(v, at + "/" + str(i))
    else: yield at, x
J_ = {m: dict(leaves(json.load(open("/tmp/p12-%s.json" % m)))) for m in P}
for a, b in (("full", "off"),):
    o = [(k, J_[a][k], J_[b][k]) for k in J_[a] if J_[a][k] != J_[b].get(k)]
    print(a, "against", b, len(o), "differ", o[:14])
import boto3
s3 = boto3.client("s3", region_name="us-east-1")
k = "data/boom-signs/record.json"
for v in [x for x in s3.list_object_versions(Bucket="justhodl-dashboard-live", Prefix=k)["Versions"] if x["Key"] == k][:4]:
    q = dict(leaves(json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key=k, VersionId=v["VersionId"])["Body"].read())))
    for m in J_: print(m, "against the file of", str(v["LastModified"])[:16], sum(q.get(x) != J_[m][x] for x in J_[m]), "differ", [(x, q.get(x), J_[m][x]) for x in J_[m] if q.get(x) != J_[m][x]][:9])
#1
#2
#3
