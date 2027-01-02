"""Small, safe rule language for brain-check rules written as data.

A rule is a text expression over monthly series named in the vocabulary, e.g.
    pct(oil, 12) > 50
    (hy - avg(hy, 6) > 0) & (from_hi(spx, 12) > -5)
It evaluates month by month to a value series; a comparison gives 1.0 / 0.0.
Only the names below are allowed; anything else is refused before evaluation.
"""
from __future__ import annotations

import ast
import math


def _num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def add_months(m, k):
    y, mo = int(m[:4]), int(m[5:7]) - 1 + k
    y += mo // 12
    mo %= 12
    return "%04d-%02d" % (y, mo + 1)


class S:
    """A monthly series {YYYY-MM: float} with element-wise maths aligned on months."""
    __slots__ = ("d",)

    def __init__(self, d):
        self.d = {m: float(v) for m, v in (d or {}).items() if _num(v)}

    def _bin(self, o, f):
        if isinstance(o, S):
            out = {}
            for m, a in self.d.items():
                b = o.d.get(m)
                if b is None:
                    continue
                try:
                    r = f(a, b)
                except (ZeroDivisionError, ValueError, OverflowError):
                    continue
                if _num(r):
                    out[m] = r
            return S(out)
        if _num(o):
            out = {}
            for m, a in self.d.items():
                try:
                    r = f(a, o)
                except (ZeroDivisionError, ValueError, OverflowError):
                    continue
                if _num(r):
                    out[m] = r
            return S(out)
        raise TypeError("bad operand")

    def _rbin(self, o, f):
        return self._bin(o, lambda a, b: f(b, a))

    __add__ = lambda s, o: s._bin(o, lambda a, b: a + b)
    __radd__ = lambda s, o: s._rbin(o, lambda a, b: a + b)
    __sub__ = lambda s, o: s._bin(o, lambda a, b: a - b)
    __rsub__ = lambda s, o: s._rbin(o, lambda a, b: a - b)
    __mul__ = lambda s, o: s._bin(o, lambda a, b: a * b)
    __rmul__ = lambda s, o: s._rbin(o, lambda a, b: a * b)
    __truediv__ = lambda s, o: s._bin(o, lambda a, b: a / b)
    __rtruediv__ = lambda s, o: s._rbin(o, lambda a, b: a / b)
    __gt__ = lambda s, o: s._bin(o, lambda a, b: 1.0 if a > b else 0.0)
    __ge__ = lambda s, o: s._bin(o, lambda a, b: 1.0 if a >= b else 0.0)
    __lt__ = lambda s, o: s._bin(o, lambda a, b: 1.0 if a < b else 0.0)
    __le__ = lambda s, o: s._bin(o, lambda a, b: 1.0 if a <= b else 0.0)
    __and__ = lambda s, o: s._bin(o, lambda a, b: 1.0 if (a >= 0.5 and b >= 0.5) else 0.0)
    __or__ = lambda s, o: s._bin(o, lambda a, b: 1.0 if (a >= 0.5 or b >= 0.5) else 0.0)
    __neg__ = lambda s: S({m: -v for m, v in s.d.items()})

    def __invert__(self):
        return S({m: 0.0 if v >= 0.5 else 1.0 for m, v in self.d.items()})


def _back(x, k, skip=0):
    for m in x.d:
        xs = [x.d.get(add_months(m, -j)) for j in range(skip, k + skip)]
        xs = [v for v in xs if v is not None]
        if len(xs) >= max(1, (k * 3) // 4):
            yield m, xs


def pct(x, k):
    return S({m: (v / x.d[add_months(m, -k)] - 1) * 100 for m, v in x.d.items()
              if x.d.get(add_months(m, -k)) not in (None, 0)})


def chg(x, k):
    return S({m: v - x.d[add_months(m, -k)] for m, v in x.d.items() if add_months(m, -k) in x.d})


def lagm(x, k):
    return S({add_months(m, k): v for m, v in x.d.items()})


def avg(x, k):
    return S({m: sum(xs) / len(xs) for m, xs in _back(x, k)})


def hi(x, k):
    return S({m: max(xs) for m, xs in _back(x, k)})


def lo(x, k):
    return S({m: min(xs) for m, xs in _back(x, k)})


def from_hi(x, k):
    """% of the latest value below its k-month high (0 at the high, negative below)."""
    h = hi(x, k)
    return S({m: (v / h.d[m] - 1) * 100 for m, v in x.d.items() if h.d.get(m)})


def from_lo(x, k):
    lw = lo(x, k)
    return S({m: (v / lw.d[m] - 1) * 100 for m, v in x.d.items() if lw.d.get(m)})


def z(x, k):
    out = {}
    for m, xs in _back(x, k):
        if len(xs) < 6:
            continue
        mu = sum(xs) / len(xs)
        sd = math.sqrt(sum((a - mu) ** 2 for a in xs) / (len(xs) - 1))
        if sd > 0:
            out[m] = (x.d[m] - mu) / sd
    return S(out)


def rank(x, k):
    """Percentile (0-100) of the latest value within the last k months."""
    out = {}
    for m, xs in _back(x, k):
        if len(xs) >= 6:
            v = x.d[m]
            out[m] = 100.0 * sum(1 for a in xs if a <= v) / len(xs)
    return S(out)


def held(c, k):
    """1 when the condition was on in each of the last k months."""
    return S({m: 1.0 if all(c.d.get(add_months(m, -j), 0) >= 0.5 for j in range(k)) else 0.0 for m in c.d})


def recent(c, k):
    """1 when the condition was on in any of the last k months."""
    return S({m: 1.0 if any(c.d.get(add_months(m, -j), 0) >= 0.5 for j in range(k)) else 0.0 for m in c.d})


def cross_up(x, level):
    return S({m: 1.0 if (v > level and x.d.get(add_months(m, -1)) is not None and x.d[add_months(m, -1)] <= level) else 0.0
              for m, v in x.d.items()})


def cross_dn(x, level):
    return S({m: 1.0 if (v < level and x.d.get(add_months(m, -1)) is not None and x.d[add_months(m, -1)] >= level) else 0.0
              for m, v in x.d.items()})


def yoy(x):
    return pct(x, 12)


def ratio(a, b):
    return a / b


def absv(x):
    return S({m: abs(v) for m, v in x.d.items()})


FUNCS = {f.__name__: f for f in (pct, chg, lagm, avg, hi, lo, from_hi, from_lo, z, rank, held, recent, cross_up,
                                 cross_dn, yoy, ratio, absv)}
_OK_NODES = (ast.Expression, ast.BinOp, ast.UnaryOp, ast.Compare, ast.Call, ast.Name, ast.Load, ast.Constant,
             ast.Add, ast.Sub, ast.Mult, ast.Div, ast.Gt, ast.GtE, ast.Lt, ast.LtE, ast.BitAnd, ast.BitOr, ast.Invert,
             ast.USub)


def names_in(expr):
    tree = ast.parse(expr, mode="eval")
    out = set()
    for n in ast.walk(tree):
        if not isinstance(n, _OK_NODES):
            raise ValueError("not allowed: %s" % type(n).__name__)
        if isinstance(n, ast.Compare) and len(n.ops) != 1:
            raise ValueError("one comparison at a time (use & to join)")
        if isinstance(n, ast.Call):
            if not isinstance(n.func, ast.Name) or n.func.id not in FUNCS or n.keywords:
                raise ValueError("unknown function")
        if isinstance(n, ast.Name) and n.id not in FUNCS:
            out.add(n.id)
        if isinstance(n, ast.Constant) and not _num(n.value):
            raise ValueError("numbers only")
    return out


def evaluate(expr, data):
    """data: {key: {YYYY-MM: value}} -> S. Raises KeyError when a series is missing."""
    used = names_in(expr)
    env = {k: S(data[k]) for k in used}
    env.update(FUNCS)
    return eval(compile(ast.parse(expr, mode="eval"), "<rule>", "eval"), {"__builtins__": {}}, env)


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.path.insert(0, __file__.rsplit("/", 1)[0])
    from vocab import V
    for e in sys.argv[1:]:
        try:
            u = names_in(e)
            bad = sorted(u - set(V))
            print("OK" if not bad else "UNKNOWN SERIES %s" % bad, "|", e)
        except Exception as ex:  # noqa: BLE001
            print("BAD", ex, "|", e)
