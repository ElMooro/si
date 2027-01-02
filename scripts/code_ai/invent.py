"""New problems, so that it never runs out (Khalid, Dec 28: "self evolve and self improve on its own non stop"). The teacher makes up a small problem
with a solution and inputs; the solution is run behind the wall and what it prints becomes the check. A made-up problem only counts when somebody
who sees nothing but its text solves it (lessons.py asks for that), so a muddled one never becomes a lesson. They are for practice only: anything
close to an exam or trial problem is thrown away."""
import re

import tasks as T

SHELF = "code-ai/invented.json.gz"                                            # {"tasks": [...], "no": n}
ABOUT = ["money and budgets", "stock prices over time", "text clean-up", "dates and calendars", "log lines", "inventories", "schedules that overlap", "grids and maps", "queues and waiting", "graphs of friends or roads", "matching brackets and nesting",
         "counting and ranking", "number puzzles", "sliding windows", "simulating a machine step by step", "parsing a tiny language", "merging sorted records", "sets and duplicates", "strings and patterns", "trees and folders", "rounding and units", "choosing the best plan (dynamic programming)",
         "greedy choices", "searching in sorted data", "bits and flags", "caches and limits", "tables with columns", "percentages and moving averages"]
SYSTEM = "You write programming exercises. Every exercise is clear enough that two people who never talk print exactly the same output."


def sure(N):
    """Made-up problems that somebody solved from their text alone: his AI practises on these too."""
    return [t for t in (N.get(SHELF, None) or {"tasks": []})["tasks"] if t.get("sure") and t["shelf"] == "practice"]


def wants(kinds, n, day):
    """[(id, kind, about, how hard)]: weak kinds come first in `kinds`"""
    out = []
    for i in range(n):
        k = kinds[i % len(kinds)]
        out.append(("new/%s/%s-%d" % (k, day.replace("-", ""), i), k, ABOUT[T.h(day, i, "about") % len(ABOUT)], ("easy", "medium", "medium", "hard")[T.h(day, i, "level") % 4]))
    return out


def turns(kind, about, level):
    L = "Python" if kind == "hard" else T.NAMES[kind]
    return [("system", SYSTEM), ("user", """Make up one %s programming exercise about %s, to be solved in %s with a whole program that reads standard input and prints to standard output. Not a famous exercise: a fresh small story with its own rules.

Answer in exactly this form and with nothing else:
=== EXERCISE ===
The story, the rules for every odd case (ties, empty input, rounding), the input format, the output format, and two examples with input and output.
=== SOLUTION ===
```
the whole %s program, standard library only
```
=== INPUTS ===
six different inputs, the odd cases among them, each in its own code block, short (at most 12 lines)""" % (level, about, L, L))]


def parts(text, tid, kind):
    """The answer -> a task without its outputs, or None"""
    m = re.search(r"=== EXERCISE ===\s*(.*?)\s*=== SOLUTION ===\s*(.*?)\s*=== INPUTS ===\s*(.*)", text or "", re.S)
    if not m:
        return None
    blocks = lambda s: [b for b in re.findall(r"```[^\n]*\n(.*?)```", s, re.S)]   # noqa: E731
    sol, ins = blocks(m.group(2)), [b if b.endswith("\n") else b + "\n" for b in blocks(m.group(3))]
    ins = list(dict.fromkeys(ins))
    if len(sol) != 1 or not 3 <= len(ins) <= 10 or not 200 < len(m.group(1)) < 3500 or any(len(i) > 1500 for i in ins):
        return None
    lang = "python" if kind == "hard" else kind
    L = T.NAMES[lang]
    return {"id": tid, "kind": kind, "lang": lang, "shelf": "practice", "judge": "stdio", "seconds": 8, "words": T.plain(m.group(1)), "made": sol[0], "ins": ins,
            "ask": "Solve this problem with a whole %s program that reads from standard input and prints to standard output.\n\n%s\n\nGive the whole program in one code block." % (L, m.group(1).strip())}


def grams(s, n=6):
    w = re.findall(r"[a-z0-9]+", s.lower())
    return {" ".join(w[i:i + n]) for i in range(len(w) - n + 1)}


def close(t, others):
    """Too much like one of the problems that decide or measure? others: sets of word groups"""
    g = grams(t["ask"])
    return any(len(g & o) >= max(4, .25 * min(len(g), len(o))) for o in others if o)


def settle(t, run):
    """Runs the made-up solution twice on every input; what it prints becomes the check. -> the task, or None"""
    cases = []
    for i in t["ins"]:
        a, b = run(t["lang"], t["made"], i), run(t["lang"], t["made"], i)
        if not a[0] or not b[0] or a[2] != b[2] or not a[2].strip() or len(a[2]) > 3000:
            return None
        cases.append([i, a[2]])
    if len({c[1] for c in cases}) < 2:
        return None
    return {k: v for k, v in {**t, "cases": cases}.items() if k not in ("made", "ins")}
