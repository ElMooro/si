"""What the coding AI is asked. Three separate shelves that never mix:
  practice  what it works on every night,
  trial     what decides whether a new lesson is kept (never practised),
  exam      what its score is measured on (never practised, never used to decide anything).
Public tasks: Amazon's mxeval (Apache 2.0; MBPP and HumanEval in many languages), pinned to one version. HumanEval tasks are exam only.
Our own tasks (own.py): databases, tables, web pages, shell, and code like JustHodl's own."""
import ast
import hashlib
import json
import os
import random
import re

HERE = os.path.dirname(os.path.abspath(__file__))
FILES = {"exam": {"python": "HumanEval.jsonl", "csharp": "HumanEval_csharp_v1.jsonl", "go": "HumanEval_go_v1.jsonl", "java": "HumanEval_java_v1.1.jsonl", "javascript": "HumanEval_javascript_v1.1.jsonl",
                  "kotlin": "HumanEval_kotlin_v1.1.jsonl", "perl": "HumanEval_perl_v1.1.jsonl", "php": "HumanEval_php_v1.1.jsonl", "ruby": "HumanEval_ruby_v1.1.jsonl", "swift": "HumanEval_swift_v1.1.jsonl",
                  "typescript": "HumanEval_typescript_v1.jsonl"},
         "practice": {"python": "mbpp_release_v1.jsonl", "java": "mbjp_release_v1.2.jsonl", "javascript": "mbjsp_release_v1.2.jsonl", "typescript": "mbtsp_release_v1.2.jsonl", "kotlin": "mbkp_release_v1.2.jsonl",
                      "ruby": "mbrbp_release_v1.2.jsonl", "php": "mbphp_release_v1.2.jsonl", "cpp": "mbcpp_release_v1.2.jsonl", "csharp": "mbcsp_release_v1.2.jsonl", "go": "mbgp_release_v1.1.jsonl",
                      "perl": "mbplp_release_v1.jsonl", "swift": "mbswp_release_v1.jsonl"}}
FOLDER = {"exam": "multilingual_humaneval", "practice": "mbxp"}
NAMES = {"python": "Python", "javascript": "JavaScript", "typescript": "TypeScript", "java": "Java", "cpp": "C++", "csharp": "C#", "go": "Go", "rust": "Rust", "php": "PHP", "ruby": "Ruby", "kotlin": "Kotlin", "swift": "Swift", "perl": "Perl",
         "sql": "Databases (SQL)", "data": "Tables of data (pandas)", "web": "Web pages (HTML, CSS, JavaScript)", "shell": "Shell scripts (Bash)", "debug": "Finding and fixing bugs", "tests": "Writing tests", "read": "Reading code",
         "hard": "Hard algorithms", "justhodl": "Code like JustHodl’s own"}
LANGS = ["python", "javascript", "typescript", "java", "cpp", "csharp", "go", "rust", "php", "ruby", "kotlin", "swift", "perl"]
WORK = ["sql", "data", "web", "shell", "debug", "tests", "read", "hard", "justhodl"]
KINDS = LANGS + WORK                                                          # one "kind" is one row of the score table
EXAM_N = {k: 14 for k in LANGS}
EXAM_N.update({"python": 20, "javascript": 20, "sql": 14, "data": 12, "web": 10, "shell": 10, "debug": 20, "tests": 14, "read": 20, "hard": 16, "justhodl": 14})
TRIAL_N = 12


def h(*a):
    return int(hashlib.sha256("|".join(map(str, a)).encode()).hexdigest()[:12], 16)


def num(tid):
    return int(re.findall(r"\d+", tid.split("/")[-1])[0])


def shelf_of(n):
    """MBPP problem numbers: one in ten is kept for trials, one in ten for exams (C++ has no HumanEval here), in every language alike,
    so a problem practised in one language never comes back in another as a trial or an exam."""
    return {0: "trial", 5: "exam"}.get(n % 10, "practice")


def load(folder):
    """All mxeval rows: {(set, lang): {number: row}}"""
    out = {}
    for s, m in FILES.items():
        for lang, f in m.items():
            p = os.path.join(folder, FOLDER[s], f)
            out[(s, lang)] = {num(r["task_id"]): r for r in map(json.loads, filter(str.strip, open(p, encoding="utf-8")))}
    return out


def clean_stub(s):
    s = re.sub(r"^[ \t]*(?:\*|#|//)?[ \t]*You are an expert \w+\+* programmer, and here is your task\.[ \t]*\n", "", s, flags=re.M | re.I)
    return s


def telling(lang, t):
    """The published tests of four languages stop without saying what came out; a person would want to know, and so does the AI."""
    if lang == "javascript":
        return re.sub(r"(compare\((x\d+), (v\d+)\)\)\{\s*throw ')Error at (\d+)th assert statement\. Value = ' \+ JSON\.stringify\(x\)", r"\1case \4: it gave ' + JSON.stringify(\2) + ', it should give ' + JSON.stringify(\3)", t)
    if lang == "php":
        return re.sub(r"(compare\((\$x\d+), (\$v\d+)\)\) \{\s*throw new Exception\()\"Error at (\d+)th assert statement\.\"", r'\1"case \4: it gave " . json_encode(\2) . ", it should give " . json_encode(\3)', t)
    if lang == "ruby":
        return re.sub(r"(if (x\d+) != (v\d+)\s*raise StandardError, )\"Error at test case (\d+)\"", r'\1"case \4: it gave #{\2.inspect}, it should give #{\3.inspect}"', t)
    if lang == "typescript":
        return re.sub(r'(assert\.\w+\((actual_(\d+)), (expected_\d+), )"Exception --- test case \d+ failed to pass"', r'\1"case \3: it gave " + JSON.stringify(\2) + ", it should give " + JSON.stringify(\4)', t)
    if lang == "go":
        return re.sub(r'(deepCompare\((actual_(\d+)), (expected_\d+), )"Exception --- test case \d+ failed to pass"', r'\1fmt.Sprintf("case \3: it gave %v, it should give %v", \2, \4)', t)
    if lang == "csharp":
        return re.sub(r'(if \(!result(\d+)\.AreEqual\) \{throw new Exception\()"Exception --- test case \d+ failed to pass"', r'\1"case \2: it gave " + System.Text.Json.JsonSerializer.Serialize(actual\2) + ", it should give " + System.Text.Json.JsonSerializer.Serialize(expected\2)', t)
    if lang == "perl":
        d = "Data::Dumper->new([%s])->Indent(0)->Terse(1)->Dump"
        return "use Data::Dumper;\n" + re.sub(r'(unless\(Compare\((\$x\d+), (\$v\d+)\)\) \{\s*die )"Exception -- test case (\d+) did not pass\."', lambda m: '%s"case %s: it gave " . %s . ", it should give " . %s' % (m.group(1), m.group(4), d % m.group(2), d % m.group(3)), t)
    if lang in ("java", "kotlin"):
        return re.sub(r'"Exception -- test case (\d+) did not pass\. x(\d+) = " \+ (x\d+)', r'"case \1: it gave " + \3 + ", it should give " + v\2', t)
    if lang == "cpp":
        def tell(m):
            return '%s"case %s: it should give %s"' % (m.group(1), m.group(3), m.group(2).replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")[:200])
        return re.sub(r'(if \(!\(compare\(x\d+, (.*?)\)\)\) \{\s*throw runtime_error\()"Exception -- test case (\d+) did not pass\."', tell, t, flags=re.S)
    if lang == "swift":
        return re.sub(r'assert\((x\d+) == (v\d+), "Exception -- test case (\d+) did not pass\. x\d+ = "', r'assert(\1 == \2, "case \3: it gave \\(\1), it should give \\(\2)"', t)
    return t


def fn_task(set_, lang, r, shelf):
    stub = clean_stub(r["prompt"]).strip("\n") + "\n"
    if lang == "typescript":
        stub = stub.replace("import * as math from 'mathjs'\n", "").lstrip("\n")
    return {"id": "%s/%s/%d" % ("he" if set_ == "exam" else "mb", lang, num(r["task_id"])), "kind": lang, "lang": lang, "shelf": shelf, "entry": r["entry_point"], "stub": stub, "test": telling(lang, r["test"]),
            "words": plain(r.get("description") or stub), "sol": r.get("canonical_solution") if lang == "python" else None}


def plain(s):
    return re.sub(r"\s+", " ", re.split(r">>>|\n\s*\n\s*(?:Example|For example)", s or "")[0]).strip()[:400]


# ---- Rust from the Java types and the Python cases
RT = {"int": "i64", "Integer": "i64", "long": "i64", "Long": "i64", "double": "f64", "Double": "f64", "float": "f64", "String": "String", "boolean": "bool", "Boolean": "bool"}


def rust_type(t):
    t = t.strip()
    m = re.fullmatch(r"(?:List|ArrayList)<(.+)>", t)
    if m:
        x = rust_type(m.group(1))
        return x and "Vec<%s>" % x
    m = re.fullmatch(r"HashMap<(\w+),\s*(.+)>", t)
    if m:
        a, b = rust_type(m.group(1)), rust_type(m.group(2))
        return a and b and a != "f64" and "HashMap<%s, %s>" % (a, b)
    return RT.get(t)


def rust_value(v, t):
    if t == "i64" and isinstance(v, int) and not isinstance(v, bool) and abs(v) < 2 ** 62:
        return "%di64" % v
    if t == "f64" and isinstance(v, (int, float)) and not isinstance(v, bool):
        return repr(float(v)) + "f64" if abs(v) < 1e15 else None
    if t == "bool" and isinstance(v, bool):
        return str(v).lower()
    if t == "String" and isinstance(v, str):
        return json.dumps(v, ensure_ascii=False).replace("\\u", "\\\\u") + ".to_string()" if v.isprintable() else None
    m = re.fullmatch(r"Vec<(.+)>", t)
    if m and isinstance(v, (list, tuple)):
        x = [rust_value(i, m.group(1)) for i in v]
        return None if None in x else "Vec::<%s>::from([%s])" % (m.group(1), ", ".join(x))
    m = re.fullmatch(r"HashMap<(\w+), (.+)>", t)
    if m and isinstance(v, dict):
        x = [(rust_value(a, m.group(1)), rust_value(b, m.group(2))) for a, b in v.items()]
        return None if any(None in q for q in x) else "HashMap::<%s, %s>::from([%s])" % (m.group(1), m.group(2), ", ".join("(%s, %s)" % q for q in x))
    return None


def py_cases(test):
    """[(arguments, expected)] from the Python asserts, only plain values"""
    out = []
    try:
        tree = ast.parse(test)
    except SyntaxError:
        return []
    for n in ast.walk(tree):
        if isinstance(n, ast.Assert) and isinstance(n.test, ast.Compare) and len(n.test.ops) == 1 and isinstance(n.test.ops[0], ast.Eq) and isinstance(n.test.left, ast.Call) and getattr(n.test.left.func, "id", "") == "candidate":
            try:
                out.append(([ast.literal_eval(a) for a in n.test.left.args], ast.literal_eval(n.test.comparators[0])))
            except (ValueError, SyntaxError):
                pass
    return out


def snake(s):
    return re.sub(r"(?<=[a-z0-9])([A-Z])", r"_\1", s).lower()


def rust_task(set_, py, jv, shelf):
    m = re.search(r"public static (.+?) (\w+)\((.*?)\)(?:\s*throws \w+)?\s*\{", jv["prompt"], re.S)
    if not m:
        return None
    ret, name = rust_type(m.group(1)), snake(m.group(2))
    args = re.findall(r"((?:\w+(?:<[^()]*?>)?))\s+(\w+)\s*(?:,|$)", m.group(3).strip())
    types = [(snake(n), rust_type(t)) for t, n in args]
    if not ret or not types or not all(t for _, t in types):
        return None
    rows = []
    for a, want in py_cases(py["test"])[:12]:
        if len(a) != len(types):
            return None
        v = [rust_value(x, t) for x, (_, t) in zip(a, types)] + [rust_value(want, ret)]
        if None in v:
            return None
        same = "(got - want).abs() < 1e-6" if ret == "f64" else "got == want"
        rows.append("    { let want: %s = %s; let got = %s(%s); if !(%s) { panic!(\"case %d: it should give {:?} but gave {:?}\", want, got); } }" % (ret, v[-1], name, ", ".join(v[:-1]), same, len(rows) + 1))
    if len(rows) < 2:
        return None
    kw = {"type", "match", "fn", "in", "let", "mut", "ref", "move", "str", "loop", "box", "final", "where", "use", "mod"}
    if name in kw or any(n in kw for n, _ in types):
        return None
    ex = "\n".join("/// %s(%s) gives %s" % (name, ", ".join(json.dumps(x) for x in a), json.dumps(w)) for a, w in py_cases(py["test"])[:2]) if set_ == "practice" else ""
    words = (py.get("description") or "").strip()
    stub = "use std::collections::*;\n\n" + "\n".join("/// " + x.strip() for x in words.splitlines() if x.strip()) + ("\n" + ex if ex else "") + "\nfn %s(%s) -> %s {\n" % (name, ", ".join("%s: %s" % x for x in types), ret)
    return {"id": "%s/rust/%d" % ("he" if set_ == "exam" else "mb", num(py["task_id"])), "kind": "rust", "lang": "rust", "shelf": shelf, "entry": name, "stub": stub, "test": "fn main() {\n%s\n}\n" % "\n".join(rows), "words": plain(words)}


# ---- work made from a correct Python function: a broken copy to repair, tests to write, a result to foresee
class Mutate(ast.NodeTransformer):
    OPS = {ast.Lt: ast.LtE, ast.LtE: ast.Lt, ast.Gt: ast.GtE, ast.GtE: ast.Gt, ast.Eq: ast.NotEq, ast.NotEq: ast.Eq, ast.In: ast.NotIn, ast.NotIn: ast.In}
    BIN = {ast.Add: ast.Sub, ast.Sub: ast.Add, ast.Mult: ast.Add, ast.FloorDiv: ast.Mult, ast.Mod: ast.FloorDiv, ast.Div: ast.Mult}

    def __init__(self, at):
        self.at, self.i, self.line = at, -1, None

    def hit(self, n):
        self.i += 1
        if self.i == self.at:
            self.line = n.lineno
            return True
        return False

    def visit_Compare(self, n):
        self.generic_visit(n)
        if type(n.ops[0]) in self.OPS and self.hit(n):
            n.ops[0] = self.OPS[type(n.ops[0])]()
        return n

    def visit_BinOp(self, n):
        self.generic_visit(n)
        if type(n.op) in self.BIN and not isinstance(n.left, ast.Constant) | isinstance(getattr(n.left, "value", 0), str) and self.hit(n):
            n.op = self.BIN[type(n.op)]()
        return n

    def visit_Constant(self, n):
        if isinstance(n.value, int) and not isinstance(n.value, bool) and abs(n.value) < 1000 and self.hit(n):
            return ast.copy_location(ast.Constant(n.value + 1), n)
        if isinstance(n.value, bool) and self.hit(n):
            return ast.copy_location(ast.Constant(not n.value), n)
        return n

    def visit_BoolOp(self, n):
        self.generic_visit(n)
        if self.hit(n):
            n.op = ast.Or() if isinstance(n.op, ast.And) else ast.And()
        return n


def right_code(r):
    src = r["prompt"] + r["canonical_solution"]
    t = ast.parse(src)
    for f in ast.walk(t):
        if isinstance(f, (ast.FunctionDef, ast.ClassDef)) and f.body and isinstance(f.body[0], ast.Expr) and isinstance(getattr(f.body[0], "value", None), ast.Constant) and isinstance(f.body[0].value.value, str) and len(f.body) > 1:
            f.body = f.body[1:]
    return ast.unparse(t) + "\n"


def broken(src, seed, most=8):
    """[(the changed line, whole broken code)]"""
    out, seen = [], {src.strip()}
    order = list(range(60))
    random.Random(seed).shuffle(order)
    for k in order:
        m = Mutate(k)
        try:
            new = ast.unparse(m.visit(ast.parse(src))) + "\n"
        except Exception:  # noqa: BLE001
            continue
        if m.line is None or new.strip() in seen:
            continue
        seen.add(new.strip())
        diff = [b for a, b in zip(src.splitlines(), new.splitlines()) if a != b]
        out.append((diff[0].strip() if diff else "?", new))
        if len(out) >= most:
            break
    return out


def variations(k, shelf, n, seen, busy):
    """New problems of a kind whose shelf is used up: another bug in, or another question about, a program it handled; another made-up world."""
    if k in ("debug", "tests", "read"):
        out = []
        for v in range(1, 40):
            for t in shelf:
                i = "%s~%d" % (t["id"], v)
                if i not in seen and i not in busy:
                    out.append(dict(t, id=i, v=v))
                if len(out) >= n:
                    return out
        return out
    if k in ("sql", "data", "shell", "web", "justhodl"):
        import gen as G
        out = []
        for v in range(1, 40):
            out += [t for t in G.more(k, v) if t["id"] not in seen and t["id"] not in busy]
            if len(out) >= n:
                break
        return out[:n]
    return []


def derive(kind, r, shelf, run, v=0):
    """One task of kind debug, tests or read from a Python row; None when the row does not suit. run(code) -> (ok, said) checks it first."""
    tid, name = "%s/%s/%d" % ("he" if r["task_id"].startswith("HumanEval") else "mb", kind, num(r["task_id"])), r["entry_point"]
    tid += "~%d" % v if v else ""
    try:
        right = right_code(r)
    except (SyntaxError, ValueError, TypeError):
        return None
    if len(right) > 1600 or len(right.splitlines()) < 3:
        return None
    words = plain(r.get("description"))
    if kind == "read":
        cs = [c for c in py_cases(r["test"]) if len(repr(c[0])) < 160 and len(repr(c[1])) < 120]
        if not cs or not run(right + "\n" + r["test"] + "\ncheck(%s)\n" % name)[0]:
            return None
        a, w = cs[h(tid) % len(cs)]
        return {"id": tid, "kind": "read", "lang": "python", "shelf": shelf, "judge": "text", "want": repr(w), "words": "what a program gives: " + words, "ask": "What does this expression give?\n\n```python\n%s\n%s(%s)\n```\nWork it out step by step in a few short lines, then write the value alone on the last line, as Python would print it with repr." % (right, name, ", ".join(map(repr, a)))}
    if not run(right + "\n" + r["test"] + "\ncheck(%s)\n" % name)[0]:
        return None
    bad = []
    for line, code in broken(right, tid):
        ok, said = run(code + "\n" + r["test"] + "\ncheck(%s)\n" % name)
        if not ok and "longer than" not in said:
            bad.append((line, code, said))
        if len(bad) >= (1 if kind == "debug" else 4):
            break
    if kind == "debug" and bad:
        return {"id": tid, "kind": "debug", "lang": "python", "shelf": shelf, "entry": name, "stub": "", "test": r["test"], "words": "repair: " + words,
                "ask": "This Python function should do the following: %s\n\nIt has a bug. A check failed with:\n%s\n\n```python\n%s```\nFind the bug and give the whole corrected function in one code block." % (words, bad[0][2], bad[0][1])}
    if kind == "tests" and len(bad) >= 2:
        return {"id": tid, "kind": "tests", "lang": "python", "shelf": shelf, "judge": "tests", "right": right, "wrong": [[a, b] for a, b, _ in bad], "may_miss": 1 if len(bad) > 2 else 0, "words": "tests for: " + words,
                "ask": "Write tests for this Python function, which is correct. It should: %s\n\n```python\n%s```\nWrite 5 to 8 plain assert statements that call %s directly (it is already defined; no imports, no test framework). They must hold for this code and would catch small mistakes in it, so include edge cases. Work out each expected value with care. Give one code block with the asserts only." % (words, right, name)}
    return None


def ask_of(t):
    """The question as the model reads it."""
    if t.get("ask"):
        return t["ask"]
    L = {"cpp": "C++", "csharp": "C#", "javascript": "JavaScript", "typescript": "TypeScript", "php": "PHP"}.get(t["lang"], t["lang"].capitalize())
    return "Write this %s function.\n\n```%s\n%s```\nKeep its name and its parameters. Give the whole function in one %s code block, without examples or a main program." % (L, t["lang"], t["stub"], L)


def shelves(folder, langs, hard=None, own=True):
    """{shelf: {kind: [tasks]}}; debug, tests and read are kept as rows to be made when needed (task["row"])."""
    D = load(folder)
    out = {s: {k: [] for k in KINDS} for s in ("practice", "trial", "exam")}
    for lang in langs:
        if lang == "rust":
            for s in ("exam", "practice"):
                for n, p in D[(s, "python")].items():
                    j = D[(s, "java")].get(n)
                    t = j and rust_task(s, p, j, "exam" if s == "exam" else shelf_of(n))
                    if t and (s == "exam" or t["shelf"] != "exam"):
                        out[t["shelf"]]["rust"].append(t)
            continue
        for n, r in D.get(("exam", lang), {}).items():
            out["exam"][lang].append(fn_task("exam", lang, r, "exam"))
        for n, r in D[("practice", lang)].items():
            s = shelf_of(n)
            if s != "exam" or lang == "cpp":
                out[s][lang].append(fn_task("practice", lang, r, s))
    for kind in ("debug", "tests", "read"):
        for s in ("exam", "practice"):
            for n, r in D[(s, "python")].items():
                sh = "exam" if s == "exam" else shelf_of(n)
                if s == "exam" or sh != "exam":
                    out[sh][kind].append({"id": "%s/%s/%d" % ("he" if s == "exam" else "mb", kind, n), "kind": kind, "lang": "python", "shelf": sh, "row": r})
    for t in hard or []:
        out[t["shelf"]][t["kind"]].append(t)
    if own:
        import gen as G
        import own as O
        for t in [*O.tasks(), *G.tasks()]:
            out[t["shelf"]][t["kind"]].append(t)
    for s in out:
        for k in out[s]:
            out[s][k].sort(key=lambda t: h("order-1", t["id"]))
    return out
