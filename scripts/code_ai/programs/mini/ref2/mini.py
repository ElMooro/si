import re
import sys

sys.setrecursionlimit(20000)
TOK = re.compile(r'\s*(?:(\d+(?:\.\d+)?)|"([^"]*)"|([A-Za-z_]\w*)|(==|!=|<=|>=|[-+*/%<>=(),\[\]]))')
KEY = {"let", "print", "if", "else", "end", "while", "func", "return", "and", "or", "not", "true", "false", "for", "in"}


class Bad(Exception):
    def __init__(self, line, msg):
        self.line, self.msg = line, msg


class Ret(Exception):
    pass


def lex(s, n):
    out, i = [], 0
    while True:
        while i < len(s) and s[i].isspace():
            i += 1
        if i >= len(s) or s[i] == "#":
            return out
        m = TOK.match(s, i)
        if not m:
            raise Bad(n, "can't read " + s[i:])
        if m.group(1):
            v = float(m.group(1))
            out.append(("num", int(v) if v == int(v) else v))
        elif m.group(2) is not None:
            out.append(("str", m.group(2)))
        elif m.group(3):
            out.append(("key" if m.group(3) in KEY else "name", m.group(3)))
        else:
            out.append(("op", m.group(4)))
        i = m.end()


class Line:
    def __init__(self, toks, n):
        self.t, self.i, self.n = toks, 0, n

    def peek(self):
        return self.t[self.i] if self.i < len(self.t) else ("eof", "")

    def take(self, *v):
        if self.peek()[0] in ("op", "key") and self.peek()[1] in v:
            self.i += 1
            return self.t[self.i - 1][1]
        return None

    def need(self, v):
        if not self.take(v):
            raise Bad(self.n, "expected " + v)

    def name(self):
        k, v = self.peek()
        if k != "name":
            raise Bad(self.n, "expected a name")
        self.i += 1
        return v

    def done(self):
        if self.peek()[0] != "eof":
            raise Bad(self.n, "unexpected " + str(self.peek()[1]))

    def expr(self, lv=0):
        n = self.n
        if lv == 2:
            return ("not", self.expr(2), n) if self.take("not") else self.expr(3)
        if lv == 6:
            return ("neg", self.expr(6), n) if self.take("-") else self.post()
        ops = [("or",), ("and",), (), ("==", "!=", "<", "<=", ">", ">="), ("+", "-"), ("*", "/", "%")][lv]
        a = self.expr(lv + 1)
        while True:
            o = self.take(*ops)
            if not o:
                return a
            a = (o, a, self.expr(lv + 1), n)

    def args(self, end):
        out = []
        if self.take(end):
            return out
        while True:
            out.append(self.expr())
            if self.take(end):
                return out
            self.need(",")

    def post(self):
        k, v = self.peek()
        n = self.n
        self.i += 1
        if k in ("num", "str"):
            e = ("val", v)
        elif k == "key" and v in ("true", "false"):
            e = ("val", v == "true")
        elif k == "name":
            e = ("call", v, self.args(")"), n) if self.take("(") else ("var", v, n)
        elif (k, v) == ("op", "("):
            e = self.expr()
            self.need(")")
        elif (k, v) == ("op", "["):
            e = ("list", self.args("]"))
        else:
            raise Bad(n, "expected a value")
        while self.take("["):
            i = self.expr()
            self.need("]")
            e = ("at", e, i, n)
        return e


def parse(lines, i, opened):
    out = []
    while i < len(lines):
        L = lines[i]
        n = L.n
        i += 1
        w = L.peek()
        if w[0] == "key" and w[1] in ("end", "else"):
            L.i += 1
            L.done()
            if not opened or w[1] == "else" and opened[1] != "if":
                raise Bad(n, "unexpected " + w[1])
            return out, i, w[1]
        if L.take("let"):
            v = L.name()
            L.need("=")
            out.append(("let", v, L.expr(), n))
        elif L.take("print"):
            a = [L.expr()]
            while L.take(","):
                a.append(L.expr())
            out.append(("print", a, n))
        elif L.take("return"):
            out.append(("return", L.expr() if L.peek()[0] != "eof" else ("val", 0), n))
        elif L.take("if"):
            c = L.expr()
            L.done()
            a, i, e = parse(lines, i, (n, "if"))
            b = []
            if e == "else":
                b, i, e = parse(lines, i, (n, "else"))
            out.append(("if", c, a, b, n))
        elif L.take("while"):
            c = L.expr()
            L.done()
            a, i, _ = parse(lines, i, (n, "while"))
            out.append(("while", c, a, n))
        elif L.take("for"):
            v = L.name()
            L.need("in")
            c = L.expr()
            L.done()
            a, i, _ = parse(lines, i, (n, "for"))
            out.append(("for", v, c, a, n))
        elif L.take("func"):
            v = L.name()
            L.need("(")
            p = []
            if not L.take(")"):
                while True:
                    p.append(L.name())
                    if L.take(")"):
                        break
                    L.need(",")
            L.done()
            a, i, _ = parse(lines, i, (n, "func"))
            out.append(("func", v, p, a, n))
        else:
            e = L.expr()
            if L.take("="):
                if e[0] not in ("var", "at"):
                    raise Bad(n, "can't be changed")
                out.append(("set", e, L.expr(), n))
            else:
                out.append(("do", e, n))
        L.done()
    if opened:
        raise Bad(opened[0], "%s without end" % opened[1])
    return out, i, None


def show(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, list):
        return "[" + ", ".join(map(show, v)) + "]"
    if isinstance(v, float) and v == int(v):
        return str(int(v))
    return str(v)


def num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


class Run:
    def __init__(self):
        self.g, self.f = {}, {}

    def ev(self, e, env):
        k = e[0]
        if k == "val":
            return e[1]
        if k == "var":
            for s in (env, self.g):
                if e[1] in s:
                    return s[e[1]]
            raise Bad(e[2], "unknown name " + e[1])
        if k == "list":
            return [self.ev(x, env) for x in e[1]]
        if k == "at":
            a, i = self.ev(e[1], env), self.ev(e[2], env)
            self.index(a, i, e[3])
            return a[int(i)]
        if k == "and":
            return self.ev(e[2], env) if self.ev(e[1], env) else False
        if k == "or":
            return self.ev(e[1], env) or self.ev(e[2], env)
        if k == "not":
            return not self.ev(e[1], env)
        if k == "neg":
            v = self.ev(e[1], env)
            if not num(v):
                raise Bad(e[2], "minus needs a number")
            return -v
        if k == "call":
            return self.call(e, env)
        a, b, n = self.ev(e[1], env), self.ev(e[2], env), e[3]
        if k in ("==", "!="):
            return (a == b and isinstance(a, bool) == isinstance(b, bool)) == (k == "==")
        if k == "+" and (isinstance(a, str) or isinstance(b, str)):
            if all(isinstance(x, str) or num(x) for x in (a, b)):
                return show(a) + show(b)
            raise Bad(n, "can't add these")
        if k in ("<", "<=", ">", ">=") and isinstance(a, str) and isinstance(b, str) or num(a) and num(b):
            if k in "/%" and b == 0:
                raise Bad(n, "divided by zero")
            return {"+": lambda: a + b, "-": lambda: a - b, "*": lambda: a * b, "/": lambda: a / b, "%": lambda: a % b, "<": lambda: a < b, "<=": lambda: a <= b, ">": lambda: a > b, ">=": lambda: a >= b}[k]()
        raise Bad(n, "%s does not work with these values" % k)

    def index(self, a, i, n):
        if not isinstance(a, (list, str)) or not num(i) or i != int(i) or not -len(a) <= i < len(a):
            raise Bad(n, "there is no such place in the list")

    def call(self, e, env):
        _, name, args, n = e
        a = [self.ev(x, env) for x in args]
        if name not in self.f:
            if name == "len" and len(a) == 1 and isinstance(a[0], (list, str)):
                return len(a[0])
            if name == "push" and len(a) == 2 and isinstance(a[0], list):
                a[0].append(a[1])
                return 0
            raise Bad(n, "unknown function " + name)
        p, body = self.f[name]
        if len(p) != len(a):
            raise Bad(n, "%s takes %d values" % (name, len(p)))
        try:
            self.block(body, dict(zip(p, a)))
        except Ret as r:
            return r.args[0]
        except RecursionError:
            raise Bad(n, "too deep")
        return 0

    def block(self, B, env):
        for s in B:
            k, n = s[0], s[-1]
            if k == "let":
                env[s[1]] = self.ev(s[2], env)
            elif k == "set":
                t = s[1]
                if t[0] == "at":
                    a, i = self.ev(t[1], env), self.ev(t[2], env)
                    self.index(a, i, n)
                    a[int(i)] = self.ev(s[2], env)
                else:
                    v = self.ev(s[2], env)
                    where = env if t[1] in env else self.g if t[1] in self.g else None
                    if where is None:
                        raise Bad(n, "unknown name " + t[1])
                    where[t[1]] = v
            elif k == "print":
                print(" ".join(show(self.ev(x, env)) for x in s[1]))
            elif k == "return":
                raise Ret(self.ev(s[1], env))
            elif k == "do":
                self.ev(s[1], env)
            elif k == "if":
                self.block(s[2] if self.ev(s[1], env) else s[3], env)
            elif k == "while":
                while self.ev(s[1], env):
                    self.block(s[2], env)
            elif k == "for":
                a = self.ev(s[2], env)
                if not isinstance(a, list):
                    raise Bad(n, "for needs a list")
                for v in a:
                    env[s[1]] = v
                    self.block(s[3], env)


def funcs(B, R):
    for s in B:
        if s[0] == "func":
            R.f[s[1]] = (s[2], s[3])


def main():
    try:
        lines = []
        for n, s in enumerate(open(sys.argv[1], encoding="utf-8").read().split("\n"), 1):
            t = lex(s, n)
            if t:
                lines.append(Line(t, n))
        B, _, _ = parse(lines, 0, None)
        R = Run()
        funcs(B, R)
        R.block(B, R.g)
    except Bad as e:
        sys.stdout.flush()
        print("line %d: %s" % (e.line, e.msg), file=sys.stderr)
        sys.exit(1)


main()
