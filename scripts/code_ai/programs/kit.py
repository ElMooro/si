# Stands in front of every check.py; the whole becomes one file that runs behind the judge's wall.
import json, os, re, subprocess, sys, tempfile
CHECKS, HOME = [], os.getcwd()


def shown(step=1, until=9):
    return lambda f: CHECKS.append((f, True, step, until)) or f


def hidden(step=1, until=9):
    return lambda f: CHECKS.append((f, False, step, until)) or f


class Out:
    pass


def folder(files=None):
    d = tempfile.mkdtemp(prefix="t-", dir=HOME)
    for n, s in (files or {}).items():
        p = os.path.join(d, n)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        open(p, "w", encoding="utf-8").write(s)
    return d


def run(prog, *args, files=None, at=None, stdin=""):
    """Runs the program in a folder of its own that holds `files` (or in `at`)."""
    d = at or folder(files)
    cmd = (["node"] if prog.endswith((".js", ".mjs")) else ["python3", "-B"]) + [os.path.join(HOME, prog)] + [str(a) for a in args]
    o = Out()
    o.at, o.cmd = d, " ".join([prog, *map(str, args)])
    if not os.path.exists(os.path.join(HOME, prog)):
        raise AssertionError("there is no file " + prog)
    try:
        p = subprocess.run(cmd, cwd=d, input=stdin.encode(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10)
    except subprocess.TimeoutExpired:
        raise AssertionError("%s took longer than 10 seconds" % o.cmd)
    o.code, o.out, o.err = p.returncode, p.stdout.decode("utf-8", "replace"), p.stderr.decode("utf-8", "replace")
    return o


def js(o):
    """What it printed, as JSON."""
    if o.code:
        raise AssertionError("%s stopped with code %d: %s" % (o.cmd, o.code, o.err.strip()[-300:]))
    try:
        return json.loads(o.out)
    except ValueError:
        raise AssertionError("%s should print JSON; it printed: %s" % (o.cmd, o.out[:200]))


def near(a, b, e=1e-6):
    if isinstance(b, bool) or b is None or isinstance(b, str):
        return a == b
    if isinstance(b, (int, float)):
        return isinstance(a, (int, float)) and not isinstance(a, bool) and abs(a - b) <= e
    if isinstance(b, dict):
        return isinstance(a, dict) and list(a) == list(b) and all(near(a[k], b[k], e) for k in b)
    return isinstance(a, (list, tuple)) and len(a) == len(b) and all(near(x, y, e) for x, y in zip(a, b))


def eq(got, want, what=""):
    if not near(got, want):
        raise AssertionError("%s: it should be %s, it is %s" % (what or "the result", json.dumps(want)[:260], json.dumps(got)[:260]))


def ok(c, what):
    if not c:
        raise AssertionError(what)


def main(step):
    rows = []
    for f, vis, a, b in CHECKS:
        if a <= step <= b:
            try:
                f()
                rows.append([f.__name__, vis, True, ""])
            except AssertionError as e:
                rows.append([f.__name__, vis, False, str(e)[:500]])
            except Exception as e:  # noqa: BLE001
                rows.append([f.__name__, vis, False, "%s: %s" % (type(e).__name__, str(e)[:300])])
    print("RESULT" + json.dumps(rows) + "END")
