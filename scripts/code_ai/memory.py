"""What the coding AI has learned, kept beside the model so that it can be read, tested and thrown out:
  solved   its own answers that passed, one per problem, those it first got wrong before those it got right at once
  lessons  one rule a time it repaired a mistake, in its own words
A second, stronger free model is its helper: it solves problems the first one gave up on (those answers go to `solved`, marked "helper"),
and in kinds where it clearly wins the trials it answers itself.
How it uses them is its "way" for a kind of work: {"examples": how many similar solved problems it looks at, "lessons": how many rules}.
A new way is used only after it won on trial problems (decide below). Nothing here can come from an exam."""
import math
import re

STOP = set("a an and are as at be by for from given in into is it its of on or that the this to with write function find python java program using whether check return number list string array which each all".split())
WAYS = [{"examples": 2, "lessons": 0}, {"examples": 0, "lessons": 6}, {"examples": 2, "lessons": 6}]
PLAIN = {"examples": 0, "lessons": 0}
HELPER = {"examples": 0, "lessons": 0, "helper": 1}                            # the stronger free model answers in its place


def arm(i):
    return HELPER if i == "H" else WAYS[int(i)]


def words(s):
    return [w[:-1] if len(w) > 4 and w.endswith("s") else w for w in re.findall(r"[a-z]{2,}", re.sub(r"([a-z])([A-Z])", r"\1 \2", s or "").lower()) if w not in STOP]


def similar(task, solved, n):
    """The n solved problems of the same kind that read most like this one (BM25), nearest last so that it is freshest."""
    P = [s for s in solved if s["kind"] == task["kind"] and s["id"] != task["id"] and number(s["id"]) != number(task["id"])]
    if not P or not n:
        return []
    docs = [words(s["words"]) for s in P]
    avg = sum(map(len, docs)) / len(docs) or 1
    df = {}
    for d in docs:
        for w in set(d):
            df[w] = df.get(w, 0) + 1
    q = set(words(task["words"]))
    sc = []
    for s, d in zip(P, docs):
        v = sum(math.log(1 + (len(P) - df[w] + .5) / (df[w] + .5)) * d.count(w) * 2.2 / (d.count(w) + 1.2 * (.25 + .75 * len(d) / avg)) for w in q if w in df and w in d)
        sc.append((v + (.3 if s.get("tries", 1) > 1 else 0), s["id"], s))
    sc.sort(key=lambda x: (-x[0], x[1]))
    return [s for _, _, s in sc[:n]][::-1]


def number(i):
    """mb/go/12 and mb/perl/12 are the same problem"""
    return i.split("/")[0] + "/" + i.split("/")[-1] if i.startswith(("mb/", "he/")) else i


def rules(kind, lessons, n):
    L = [x for x in lessons if x["kind"] == kind and not x.get("out")]
    L.sort(key=lambda x: (-x.get("seen", 1), x["day"], x["text"]))
    return L[:n]


def turns(system, ask, task, way, lib):
    """The whole conversation the model gets for a problem."""
    R = rules(task["kind"], lib.get("lessons", []), way.get("lessons", 0))
    if R:
        system += "\n\nWhat you learned from your own mistakes in this kind of work:\n" + "\n".join("- " + x["text"] for x in R)
    out = [("system", system)]
    for s in similar(task, lib.get("solved", []), way.get("examples", 0)):
        out += [("user", s["ask"]), ("assistant", s["answer"])]
    return out + [("user", ask)]


def tidy(text):
    """One short general rule, or nothing."""
    s = re.sub(r"\s+", " ", (text or "").strip().splitlines()[0] if (text or "").strip() else "").strip(" -*\"'`")
    s = re.sub(r"^(?:lesson|rule)\s*:\s*", "", s, flags=re.I)
    return s if 20 <= len(s) <= 220 and "http" not in s else None


def add_lesson(lessons, kind, text, day):
    a = set(words(text))
    for x in lessons:
        if x["kind"] == kind:
            b = set(words(x["text"]))
            if a and len(a & b) / len(a | b) > .5:
                x["seen"] = x.get("seen", 1) + 1
                return False
    lessons.append({"kind": kind, "text": text, "day": day, "seen": 1})
    return True


def sign_p(win, loss):
    """How often a coin would do at least this well (one side)."""
    n = win + loss
    return sum(math.comb(n, k) for k in range(win, n + 1)) / 2 ** n if n else 1.0


def decide(win, loss, asked):
    """use: it clearly helped on trial problems; drop: it had its chance; wait: not enough yet"""
    if win - loss >= 3 and sign_p(win, loss) <= .15:
        return "use"
    if asked >= 40 and win <= loss or asked >= 90 or loss - win >= 4:
        return "drop"
    return "wait"
