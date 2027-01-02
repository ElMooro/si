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
    if mode == "round" or mode == "roundoff":
        plain = J.plain
        J.plain = lambda *a, **q: np.round(plain(*a, **q), 9)
    out = {}
    pl = J.plain
    J.plain = lambda *a, **q: out.setdefault("s%d" % len(out), pl(*a, **q))
    rs = J.record_so_far
    J.record_so_far = lambda *a, **q: out.setdefault("k%d" % len(out), rs(*a, **q))
    d, r = R.main(lambda *a: None)
    np.savez("/tmp/p12-%s.npz" % mode, **out)
    json.dump(r, open("/tmp/p12-%s.json" % mode, "w"))
    sys.exit()
import numpy as np
from numpy._core import _multiarray_umath as u
have = [f for f in u.__cpu_dispatch__ if u.__cpu_features__.get(f)]
print(np.__version__, "dispatch on here:", have)
t = time.time()
P = {}
for m in ("full", "off", "round", "roundoff"):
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
for a, b in (("full", "off"), ("full", "round"), ("round", "roundoff"), ("off", "roundoff")):
    o = [(k, J_[a][k], J_[b][k]) for k in J_[a] if J_[a][k] != J_[b].get(k)]
    print(a, "against", b, len(o), "differ", o[:14])
A, B = np.load("/tmp/p12-full.npz"), np.load("/tmp/p12-off.npz")
for k in A.files:
    x, y = A[k], B[k]
    if x.dtype == bool: n = int((x != y).sum())
    else: n = int((~((x == y) | (np.isnan(x) & np.isnan(y)))).sum())
    if n: print(k, x.dtype, n, "values differ", "" if x.dtype == bool else "at most %.2e" % np.nanmax(np.abs(x - y)), "blank in one only:", "" if x.dtype == bool else int((np.isnan(x) != np.isnan(y)).sum()))
