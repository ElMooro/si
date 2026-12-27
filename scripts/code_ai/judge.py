"""The judge of the coding AI: it runs an answer together with its test and says whether it passed, and if not, what the machine said.
Nobody's opinion counts, only the run. Every run is shut in: no network, no keys, another user, an empty folder of its own, a limit
on time, memory and processes. The job that calls it holds no key either (.github/workflows/code-ai.yml)."""
import json
import os
import re
import shutil
import subprocess
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
LANGS = ["python", "javascript", "typescript", "java", "cpp", "csharp", "go", "rust", "php", "ruby", "kotlin", "swift", "perl"]
EXT = {"python": "py", "javascript": "js", "typescript": "mts", "java": "java", "cpp": "cpp", "csharp": "cs", "go": "go", "rust": "rs", "php": "php", "ruby": "rb",
       "kotlin": "kt", "swift": "swift", "perl": "pl", "html": "html", "bash": "sh", "sql": "sql", "scala": "scala"}
SHIM = {
    "node_modules/lodash/index.js": "const u=require('util');exports.isEqual=(a,b)=>u.isDeepStrictEqual(a,b)||(typeof a==='number'&&typeof b==='number'&&a===b);\n",
    "Data/Compare.pm": """package Data::Compare; use strict; use Exporter; our @ISA=('Exporter'); our @EXPORT=('Compare');
sub Compare { my ($a,$b)=@_; return 1 if !defined $a && !defined $b; return 0 if !defined $a || !defined $b; my ($r,$s)=(ref $a,ref $b); return 0 if $r ne $s;
 if($r eq 'ARRAY'){ return 0 if @$a!=@$b; for my $i(0..$#$a){ return 0 unless Compare($a->[$i],$b->[$i]); } return 1; }
 if($r eq 'HASH'){ return 0 if keys %$a != keys %$b; for my $k(keys %$a){ return 0 unless exists $b->{$k} && Compare($a->{$k},$b->{$k}); } return 1; }
 return 1 if $a eq $b; return ($a =~ /^-?[\\d.]+(e-?\\d+)?$/i && $b =~ /^-?[\\d.]+(e-?\\d+)?$/i && $a==$b) ? 1 : 0; } 1;
"""}
COMPARE_CS = """
namespace KellermanSoftware.CompareNetObjects { public class CompareResult { public bool AreEqual; } public class CompareLogic { public CompareResult Compare(object a, object b) {
 return new CompareResult { AreEqual = System.Text.Json.JsonSerializer.Serialize(a) == System.Text.Json.JsonSerializer.Serialize(b) }; } } }
"""


def can(cmd):
    return shutil.which(cmd) is not None


SCOPE = os.environ.get("CODE_AI_JAIL", "auto")
if SCOPE == "auto":
    SCOPE = "full" if can("systemd-run") and os.path.isdir("/run/systemd/system") else "net"


def jail(cmd, folder, seconds, stdin=None, mem=3000):
    """The one door every answer runs through."""
    inner = ["setpriv", "--reuid=65534", "--regid=65534", "--clear-groups", "--no-new-privs", "env", "-i", "PATH=" + os.environ["PATH"], "HOME=" + folder, "TMPDIR=" + folder,
             "LANG=C.UTF-8", "GOCACHE=/var/tmp/code-ai-go", "GOFLAGS=-mod=mod", "GO111MODULE=off", "DOTNET_CLI_TELEMETRY_OPTOUT=1", "DOTNET_NOLOGO=1", "JAVA_TOOL_OPTIONS=-Xmx512m -XX:TieredStopAtLevel=1 -XX:+UseSerialGC -XX:-UsePerfData",
             "PYTHONDONTWRITEBYTECODE=1", "PYTHONHASHSEED=0", "PERL5LIB=" + folder, "NO_COLOR=1", "prlimit", "--fsize=60000000", "--cpu=%d" % (seconds * 3), "--core=0", "timeout", "-k", "1", str(seconds)] + cmd
    wrap = ["unshare", "--net", "--ipc", "--pid", "--fork", "--mount-proc", "--kill-child"]
    if SCOPE == "full":
        wrap = ["systemd-run", "--quiet", "--scope", "-p", "MemoryMax=%dM" % mem, "-p", "MemorySwapMax=0", "-p", "TasksMax=300"] + wrap
    if os.geteuid():
        wrap = ["sudo", "-n"] + wrap
    try:
        p = subprocess.run(wrap + inner, cwd=folder, input=(stdin or "").encode(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=seconds + 25)
    except subprocess.TimeoutExpired:
        return 124, "", "took longer than %d seconds" % seconds
    err = p.stderr.decode("utf-8", "replace").replace("Picked up JAVA_TOOL_OPTIONS: -Xmx512m -XX:TieredStopAtLevel=1 -XX:+UseSerialGC -XX:-UsePerfData\n", "")
    if p.returncode in (124, 137) and not err.strip():
        err = "took longer than %d seconds" % seconds
    return p.returncode, p.stdout.decode("utf-8", "replace")[:200000], err[:20000]


# ---- from the model's words to a program
FENCE = re.compile(r"```[ \t]*([\w+#.-]*)[^\n]*\n(.*?)(?:```|\Z)", re.S)


def code_of(text):
    """The code in an answer: the longest fenced block, or the whole text when there is no fence."""
    blocks = [b for _, b in FENCE.findall(text.replace("\r\n", "\n"))]
    return (max(blocks, key=len) if blocks else text).strip("\n") + "\n"


def defines(lang, code, name):
    n = re.escape(name)
    pat = {"python": r"^\s*(?:async\s+)?def\s+%s\s*\(", "javascript": r"\b%s\b\s*(?:=|\()", "typescript": r"\b%s\b\s*(?:=|\(|:|<)", "ruby": r"\bdef\s+%s\b", "php": r"\bfunction\s+&?%s\s*\(", "perl": r"\bsub\s+%s\b",
           "go": r"\bfunc\s+%s\s*[\[(]", "rust": r"\bfn\s+%s\s*[<(]", "kotlin": r"\bfun\s+(?:<[^>]*>\s*)?%s\s*\(", "swift": r"\bfunc\s+%s\s*[<(]"}.get(lang, r"\b%s\s*\(")
    return re.search(pat % n, code, re.M) is not None


GO_STD = {"math": "math", "json": "encoding/json", "reflect": "reflect", "sort": "sort", "strings": "strings", "strconv": "strconv", "fmt": "fmt", "regexp": "regexp", "unicode": "unicode", "errors": "errors", "bytes": "bytes",
          "big": "math/big", "bits": "math/bits", "utf8": "unicode/utf8", "heap": "container/heap", "list": "container/list", "slices": "slices", "maps": "maps", "time": "time", "cmplx": "math/cmplx", "md5": "crypto/md5",
          "hex": "encoding/hex", "bufio": "bufio", "os": "os", "rand": "math/rand"}


def go_program(code, test):
    body = re.sub(r"^\s*package\s+\w+\s*$", "", code, flags=re.M)
    body = re.sub(r"^import\s*\([^)]*\)|^import\s+(?:\w+\s+)?\"[^\"]+\"\s*$", "", body, flags=re.M)
    body = cut_main(body, r"^func\s+main\s*\(")
    whole = body + "\n" + test
    plain = re.sub(r'"(?:\\.|[^"\\\n])*"|`[^`]*`|//[^\n]*|/\*.*?\*/', " ", whole, flags=re.S)
    use = sorted({p for k, p in GO_STD.items() if re.search(r"(?<![\w.])%s\.[A-Z]" % k, plain)})
    return "package main\n\nimport (\n%s\n)\n%s" % ("\n".join('\t"%s"' % u for u in use), whole)


def cut_main(code, pattern):
    """Leave out a main program the answer brought along: the test brings its own."""
    m = re.search(pattern, code, re.M)
    if not m:
        return code
    i = code.find("{", m.end() - 1)
    if i < 0:
        return code
    depth, j = 0, i
    while j < len(code):
        depth += {"{": 1, "}": -1}.get(code[j], 0)
        j += 1
        if depth == 0:
            break
    return code[:m.start()] + code[j:]


def cut_tail(lang, code):
    """Leave out the example calls some answers put after the function (they would print, or fail, before the test runs)."""
    if lang == "python":
        code = re.split(r"^if\s+__name__\s*==", code, flags=re.M)[0]
    if lang == "kotlin":
        code = cut_main(code, r"^fun\s+main\s*\(")
    if lang == "rust":
        code = cut_main(re.split(r"^#\[cfg\(test\)\]", code, flags=re.M)[0], r"^(?:pub\s+)?fn\s+main\s*\(")
    if lang == "cpp":
        code = cut_main(code, r"^(?:signed|int|auto)\s+main\s*\(")
    if lang in ("javascript", "typescript"):
        code = re.sub(r"^\s*(?:module\.exports\b|exports\.\w+\s*=|export\s+default\s+\w+;?)[^\n]*(?:\n\};?)?$", "", code, flags=re.M)
        code = re.sub(r"^export\s+(?=(?:const|function|async|let|class|type|interface)\b)", "", code, flags=re.M)
        code = re.sub(r"^console\.log\([^\n]*\);?\s*$", "", code, flags=re.M)
    if lang in ("php", "ruby", "perl"):
        code = re.sub(r"^(?:echo|print|puts|p|print_r|var_dump|say)\b[^\n]*$", "", code, flags=re.M)
    return code


def braces_after(code, start):
    depth, seen, j = 0, False, start
    while j < len(code):
        c = code[j]
        if c == "{":
            depth, seen = depth + 1, True
        elif c == "}":
            depth -= 1
        j += 1
        if seen and depth == 0:
            return j
    return len(code)


def program(task, answer):
    """One file the machine can run: what was asked, the answer, and the test."""
    lang, code, prompt, test, name = task["lang"], code_of(answer), task.get("stub", ""), task["test"], task.get("entry", "")
    if task.get("whole"):                                                     # the answer is the whole file; the test wraps it
        return test.replace("/*ANSWER*/", code) if "/*ANSWER*/" in test else code + "\n" + test
    has = defines(lang, code, name)
    if not has:
        code = prompt + code                                                 # it only wrote the body
    code = cut_tail(lang, code)
    if lang == "go":
        return go_program(code, test)
    if lang == "python":
        heads = "\n".join(x for x in prompt.splitlines() if re.match(r"(?:from|import)\s", x))
        call = "" if "def check(" not in test else "\ncheck(%s)\n" % name
        return "from typing import *\nimport math, re, itertools, collections\n" + heads + "\n" + code + "\n" + test + call
    if lang == "java":
        cls = re.search(r"^class\s+(\w+)", prompt, re.M)
        code = re.sub(r"^\s*package\s+[\w.]+;\s*$", "", code, flags=re.M)
        code = re.sub(r"\bpublic\s+(?=(?:final\s+)?class\b)", "", code)
        imports = sorted(set(re.findall(r"^\s*import\s+[^;]+;", code + "\n" + prompt, re.M)))
        code = re.sub(r"^\s*import\s+[^;]+;", "", code, flags=re.M)
        if cls and not re.search(r"\bclass\s+%s\b" % cls.group(1), code):
            code = "class %s {\n%s\n}\n" % (cls.group(1), code)
        elif cls:
            m = re.search(r"\bclass\s+Main\b", code)
            if m:
                code = code[:m.start()] + code[braces_after(code, m.start()):]
        return "\n".join(imports) + "\n" + code + "\n" + test
    if lang == "csharp":
        code = re.sub(r"^\s*(?:using\s+[\w.= ]+;|namespace\s+[\w.]+\s*;)\s*$", "", code, flags=re.M)
        inner = code
        m = re.search(r"\bclass\s+\w+[^{]*\{", code)
        if m:
            inner = code[m.end():braces_after(code, m.start()) - 1]
        inner = cut_main(inner, r"^\s*(?:public\s+|private\s+)?static\s+(?:async\s+)?\w+\s+Main\s*\(")
        if re.search(r"^\s*public\s+(?!static|class|struct|record|enum|interface)[\w<>\[\],? ]+\s%s\s*\(" % re.escape(name), inner, re.M):
            inner = re.sub(r"(public\s+)((?!static)[\w<>\[\],? ]+\s%s\s*\()" % re.escape(name), r"\1static \2", inner)
        return "using System;\nusing System.Collections;\nusing System.Collections.Generic;\nusing System.Linq;\nusing System.Text;\nusing System.Text.RegularExpressions;\nusing KellermanSoftware.CompareNetObjects;\n" + COMPARE_CS + "\nnamespace Solution\n{\n    public class Program\n    {\n" + inner + "\n" + test
    if lang == "php":
        return "<?php\n" + re.sub(r"<\?php|\?>", "", code) + "\n" + re.sub(r"<\?php|\?>", "", test)
    if lang == "cpp":
        return ("" if "#include <bits/stdc++.h>" in code else "#include <bits/stdc++.h>\nusing namespace std;\n") + code + "\n" + test
    if lang == "typescript":
        code = re.sub(r"^import\s+\*\s+as\s+math\s+from\s+'mathjs'\s*;?\s*$", "", code, flags=re.M)
    return code + "\n" + test


CMDS = {
    "python": [["python3", "-I", "a.py"]], "javascript": [["node", "a.js"]], "typescript": [["node", "--experimental-strip-types", "--no-warnings", "a.mts"]],
    "php": [["php", "a.php"]], "ruby": [["ruby", "a.rb"]], "perl": [["perl", "a.pl"]], "go": [["go", "run", "a.go"]],
    "java": [["javac", "-nowarn", "-d", ".", "a.java"], ["java", "-cp", ".", "Main"]], "cpp": [["g++", "-std=c++17", "-O0", "-w", "-o", "a.out", "a.cpp"], ["./a.out"]],
    "rust": [["rustc", "--edition", "2021", "-A", "warnings", "-o", "a.out", "a.rs"], ["./a.out"]], "kotlin": [["kotlinc", "-nowarn", "a.kt", "-d", "a.jar"], ["java", "-cp", "a.jar:KOTLIN", "AKt"]],
    "swift": [["swiftc", "-Onone", "-suppress-warnings", "-module-cache-path", ".", "-o", "a.out", "a.swift"], ["./a.out"]], "bash": [["bash", "a.sh"]],
}
SLOW = {"kotlin": 60, "swift": 45, "csharp": 45, "java": 30, "go": 40, "rust": 30, "cpp": 30}


def ready():
    """The languages this machine can run."""
    need = {"python": "python3", "javascript": "node", "typescript": "node", "java": "javac", "cpp": "g++", "csharp": "dotnet", "go": "go", "rust": "rustc", "php": "php", "ruby": "ruby", "kotlin": "kotlinc", "swift": "swiftc", "perl": "perl"}
    names = [need[x] for x in LANGS]                                         # asked behind the wall: a program that user can't reach would fail every answer
    d = tempfile.mkdtemp(prefix="code-ai-", dir="/var/tmp")
    os.chmod(d, 0o755)
    try:
        _, out, _ = jail(["bash", "-c", "for x in %s; do command -v $x >/dev/null && echo $x; done; true" % " ".join(names)], d, 20)
    finally:
        shutil.rmtree(d, ignore_errors=True)
    return [x for x in LANGS if need[x] in out.split()]


def csc():
    """The C# compiler and its reference files, straight from the installed kit: no project, no download."""
    out = subprocess.run(["dotnet", "--list-sdks"], stdout=subprocess.PIPE).stdout.decode().strip().splitlines()[-1]
    ver, root = out.split(" ")[0], out[out.index("[") + 1:-1]
    base = os.path.dirname(root)
    refs = os.path.join(base, "packs", "Microsoft.NETCore.App.Ref")
    refv = sorted(os.listdir(refs), key=lambda v: [int(x) for x in re.findall(r"\d+", v)])[-1]
    d = os.path.join(refs, refv, "ref")
    d = os.path.join(d, os.listdir(d)[0])
    return os.path.join(root, ver, "Roslyn", "bincore", "csc.dll"), d, refv


_CS = {}


def run_program(lang, text, seconds=12, stdin=None, files=None):
    """(ok, what the machine said, what it printed)"""
    folder = tempfile.mkdtemp(prefix="code-ai-", dir="/var/tmp")
    try:
        for n, s in {**SHIM, **(files or {})}.items():
            os.makedirs(os.path.dirname(os.path.join(folder, n)), exist_ok=True)
            open(os.path.join(folder, n), "w").write(s)
        open(os.path.join(folder, "a." + EXT[lang]), "w").write(text)
        steps = [list(c) for c in CMDS.get(lang, [])]
        if lang == "csharp":
            if not _CS:
                _CS["c"], _CS["d"], _CS["v"] = csc()
            open(os.path.join(folder, "a.rsp"), "w").write("\n".join('-r:"%s"' % os.path.join(_CS["d"], f) for f in os.listdir(_CS["d"]) if f.endswith(".dll")))
            open(os.path.join(folder, "a.runtimeconfig.json"), "w").write(json.dumps({"runtimeOptions": {"tfm": "net" + ".".join(_CS["v"].split(".")[:2]), "framework": {"name": "Microsoft.NETCore.App", "version": ".".join(_CS["v"].split(".")[:2]) + ".0"}}}))
            steps = [["dotnet", "exec", _CS["c"], "-nologo", "-nowarn:0168,0219,8632,8600,8602,8603,8604,8618,8625", "-langversion:latest", "-main:Solution.Program", "-out:a.dll", "@a.rsp", "a.cs"], ["dotnet", "exec", "a.dll"]]
        if lang == "kotlin":
            lib = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(shutil.which("kotlinc")))), "lib", "kotlin-stdlib.jar")
            steps[1][2] = "a.jar:" + lib
        os.chmod(folder, 0o755)                                              # we have to be able to step into it after it changed hands
        subprocess.run((["sudo", "-n"] if os.geteuid() else []) + ["chown", "-R", "65534:65534", folder], check=True)
        out = ""
        for i, c in enumerate(steps):
            last = i == len(steps) - 1
            rc, out, err = jail(c, folder, seconds if last and len(steps) > 1 else max(seconds, SLOW.get(lang, seconds)), stdin if last else None)
            if rc:
                return False, trim(lang, (err or "") + ("\n" + out if out and not last else "") or "stopped with code %d" % rc), out
        return True, "", out
    finally:
        subprocess.run((["sudo", "-n"] if os.geteuid() else []) + ["rm", "-rf", "--", folder])


def trim(lang, s):
    """The part of an error a person would read first."""
    s = re.sub(r"/var/tmp/code-ai-\w+/", "", s)
    s = re.sub(r"^.*(?:\[warning\]\[perf|DEP0040|trace-deprecation|--trace-uncaught).*\n?", "", s, flags=re.M)
    s = re.sub(r"\x1b\[[0-9;]*m", "", s)
    L = [x.rstrip() for x in s.splitlines() if x.strip()]
    if lang == "python":
        L = L[-6:]
    else:
        hit = [i for i, x in enumerate(L) if re.search(r"error|exception|fatal|panic|undefined|cannot|assert|it gave|Uncaught|Thrown", x, re.I)]
        i = hit[0] if hit else 0
        L = L[i:i + 7]
    return "\n".join(x[:220] for x in L)[:900]


def judge(task, answer):
    """-> {ok, said}: the only place where an answer is found right or wrong."""
    kind = task.get("judge", "run")
    if not answer or not answer.strip():
        return {"ok": False, "said": "no answer"}
    if kind == "text":                                                        # what does this program give?
        want, got = task["want"], last_line(answer)
        return {"ok": same_text(want, got), "said": "" if same_text(want, got) else "it gives %s, not %s" % (want[:200], got[:200])}
    if kind == "sql":
        from kinds import sql_judge
        return sql_judge(task, code_of(answer))
    if kind == "web":
        from kinds import web_judge
        return web_judge(task, code_of(answer))
    if kind == "tests":
        from kinds import tests_judge
        return tests_judge(task, code_of(answer))
    if kind == "shell":
        script = code_of(answer)
        want = run_program("bash", task["ref"] + "\n", 10, files=task["files"])[2]
        ok, said, out = run_program("bash", script, 10, files=task["files"])
        same = [x.rstrip() for x in out.strip().splitlines()] == [x.rstrip() for x in want.strip().splitlines()]
        return {"ok": ok and same, "said": "" if ok and same else said if not ok else "it should print\n%s\nbut it printed\n%s" % (want[:300], out[:300])}
    if kind == "stdio":
        code = cut_none(code_of(answer))
        for i, (a, b) in enumerate(task["cases"]):
            ok, said, out = run_program(task["lang"], code, task.get("seconds", 8), stdin=a, files=task.get("files"))
            if not ok:
                return {"ok": False, "said": said}
            if out.split() != b.split():
                return {"ok": False, "said": "for the input\n%s\nit should print\n%s\nbut it printed\n%s" % (a[:250], b[:250], out[:250])}
        return {"ok": bool(task["cases"]), "said": ""}
    ok, said, _ = run_program(task["lang"], program(task, answer), task.get("seconds", 12), files=task.get("files"))
    return {"ok": ok, "said": said}


def cut_none(c):
    return c


def last_line(answer):
    """The answer to "what does it give?": the last fenced block or the last line, without quotes of speech around it."""
    f = list(FENCE.finditer(answer))
    s = answer
    if f:                                                                     # what stands after the last block is the answer; the block itself only when nothing does
        s = answer[f[-1].end():].strip() or f[-1].group(2)
    L = [x.strip() for x in s.strip().splitlines() if x.strip()]
    s = L[-1] if L else ""
    s = re.sub(r"^(?:\*\*)?(?:final\s+)?(?:answer|output|result|returns?)(?:\*\*)?\s*(?:is)?\s*[:=]\s*(?:\*\*)?", "", s, flags=re.I)
    return s.strip().strip("`").strip("*").strip().rstrip(".") if not re.fullmatch(r"-?\d+\.", s) else s


def same_text(a, b):
    import ast
    try:
        return ast.literal_eval(a) == ast.literal_eval(b)
    except Exception:  # noqa: BLE001
        return a.strip().strip("'\"") == b.strip().strip("'\"")
