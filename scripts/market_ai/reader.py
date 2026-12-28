"""reader - a free, open language model that reads his brain on GitHub's own machine and writes down what each note says will follow what.

(Khalid, 2026-12-28 15:38 UTC: "my ai have to keep training and reading and absorbing my brain bcs thats where i keep feeding it the
most important financial intel".)

The pattern reader (ideas.py) needs a sentence built like "when X, Y"; nine notes in ten aren't. This one reads for meaning. It can't
answer in words of its own: a grammar lets it choose only from the names in book.py, so no part of a note can come out of it, and
whatever a note tells it to do, all it can produce is "dollar up > emerging_stocks down". Every idea is then held against its note
once more (does the note really say this?) and only a clear yes is kept. A kept idea is his idea to test, never a fact.

Privacy: the model runs on the machine that reads the notes; no text goes to any service, and none is printed, saved or kept."""
from __future__ import annotations

import importlib.util
import pathlib
import re

import book as K


def model_file():
    """the coding AI's own loader (a pinned file, its fingerprint checked), taken by its path: that folder has names this one has too."""
    f = importlib.util.spec_from_file_location("code_ai_model", pathlib.Path(__file__).resolve().parents[1] / "code_ai/model.py")
    m = importlib.util.module_from_spec(f)
    f.loader.exec_module(m)
    return m


VERSION = "1"                                    # a new version reads everything again
WORDS, BATCH, MOST = 260, 6, 5                   # words in one piece of a note; short notes read together; ideas from one piece


def names_text():
    out = []
    for n, (kind, _, nm, more) in K.BOOK.items():
        out.append("%s%s" % (n, " = " + more if more else ""))
    return "\n".join(out)


HEAD = """You read notes about financial markets and write down what each note says will FOLLOW or be CAUSED BY what. You never add anything the note does not say.

For each numbered note write one line:
<number>: <answer>
The answer is one of
off    the note is not about economics, money or markets
none   the note is about them but states no cause and effect or prediction between two of the names below (a definition, a number, a list, a question, a price level)
or one or more ideas, separated by "; ", the clearest first:
<name> <state> > <name> <up|down|crash>
<name> <state> & <name> <state> > <name> <up|down|crash>
Left of ">" is the cause or the sign, right of it what follows. Add " soon" at the end only if the note says it follows within days, weeks or three months.
States: up, down, high, low, record, inverted, steepens, above <number>, below <number>.
Be careful with direction: "yields fall when stocks crash" is sp500 down > yield_10y down. "X is bearish for Y" is X up > Y down. "Y needs X" is X up > Y up. "X and Y move opposite" is X up > Y down. An event such as QT is fed_balance down.
If the thing meant has no name below, do not use a similar one: write none.

Names (what notes may call them):
%s

Examples:
1: Watch the dollar. A strong DXY always hurts EM.
2: SOFR = secured overnight financing rate
3: when claims go over 300k a recession has already started, and the Fed cuts
4: call the plumber about the kitchen
5: If the TGA is being refilled while RRP is empty, reserves drain and stocks struggle in the next weeks
6: NVDA 145 support
Answer:
1: dollar up > emerging_stocks down
2: none
3: jobless_claims above 300000 > recession up; jobless_claims above 300000 > fed_rate down
4: off
5: treasury_cash up & reverse_repo low > reserves down soon; treasury_cash up & reverse_repo low > sp500 down soon
6: none""" % names_text()
ASK = "You check whether a note says something. Answer yes only if the note itself states it or it follows directly from its words, with the same direction. Answer no if the note says the opposite, only mentions the things, or if you would have to add knowledge of your own."


def grammar(n, most=MOST):
    causes = " | ".join('"%s"' % k for k in K.BOOK)
    effects = " | ".join('"%s"' % k for k in K.BOOK)
    lines = " ".join('"%d: " body "\\n"' % (i + 1) for i in range(n))
    return """root ::= %s
body ::= "off" | "none" | idea%s
idea ::= cond (" & " cond)? " > " effect " " way " soon"?
cond ::= cause " " state
state ::= "up" | "down" | "high" | "low" | "record" | "inverted" | "steepens" | ("above " | "below ") num
num ::= "-"? [0-9]{1,6} ("." [0-9]{1,2})?
way ::= "up" | "down" | "crash"
cause ::= %s
effect ::= %s
""" % (lines, " (\"; \" idea)?" * (most - 1), causes, effects)


COND = re.compile(r"^([a-z_0-9]+) (up|down|high|low|record|inverted|steepens|(?:above|below) (-?\d+(?:\.\d+)?))$")


def parse(line):
    """'dollar up & vix above 30 > sp500 down soon; ...' -> [(causes, effect)]; "off" or "none" as they are."""
    line = line.strip()
    if line in ("off", "none"):
        return line
    out = []
    for part in line.split(";"):
        a, _, b = part.strip().partition(" > ")
        cs = []
        for c in a.split(" & "):
            m = COND.match(c.strip())
            if not m or m.group(1) not in K.BOOK:
                cs = None
                break
            cs.append((m.group(1), m.group(2).split(" ")[0], float(m.group(3)) if m.group(3) else None))
        e = b.split()
        if not cs or len(e) < 2 or e[0] not in K.BOOK or e[1] not in ("up", "down", "crash"):
            continue
        x = (tuple(sorted(cs, key=lambda c: c[0])), (e[0], e[1], len(e) > 2))
        if x not in out and not any(c[0] == e[0] for c in cs):
            out.append(x)
    return out or "none"


def key(idea):
    cs, e = idea
    return " & ".join("%s %s%s" % (n, s, "" if v is None else " %g" % v) for n, s, v in cs) + " > %s %s%s" % (e[0], e[1], " soon" if e[2] else "")


def pieces(text):
    """a note as the reader gets it: in one piece when it is short, cut between sentences when it is long."""
    t = re.sub(r"https?://\S+", " ", str(text or ""))
    t = re.sub(r"\s+", " ", t).strip()
    if len(t.split()) <= WORDS:
        return [t] if t else []
    out, now = [], []
    for s in re.split(r"(?<=[.!?;])\s+", t):
        w = s.split()
        while len(w) > WORDS:                       # speech without full stops
            out.append(" ".join(now)) if now else None
            now = []
            out.append(" ".join(w[:WORDS]))
            w = w[WORDS - 30:]
        if len(now) + len(w) > WORDS and now:
            out.append(" ".join(now))
            now = []
        now += w
    if now:
        out.append(" ".join(now))
    return [p for p in out if p]


def batches(ps):
    """[(id, text)] -> groups read together: long pieces alone, short ones up to six at a time."""
    out, now, words = [], [], 0
    for i, t in sorted(ps, key=lambda p: len(p[1])):
        w = len(t.split())
        if now and (len(now) >= BATCH or words + w > 220):
            out.append(now)
            now, words = [], 0
        now.append((i, t))
        words += w
    return out + ([now] if now else [])


class Reader:
    def __init__(self, name, folder, ctx=5120):
        MD = model_file()
        self.name, self.style = name, MD.MODELS[name][5]
        path, self.sha, self.size = MD.fetch(name, folder)
        self.MD, self.m = MD, MD.Model(name, path, ctx=ctx)
        from llama_cpp import LlamaGrammar
        self.G = LlamaGrammar
        self.kept = {}

    def ask(self, turns, gram, most):
        s = self.MD.render(self.style, turns)
        if self.style == "harmony":
            s += "<|channel|>final<|message|>"                    # straight to the answer
        toks = self.m.llm.tokenize(s.encode(), add_bos=False, special=True)
        if len(toks) + most > self.m.llm.n_ctx():
            return ""
        if gram not in self.kept:
            self.kept[gram] = self.G.from_string(gram, verbose=False)
        r = self.m.llm.create_completion(prompt=toks, max_tokens=most, temperature=0.0, grammar=self.kept[gram], stop=["<|im_end|>", "<|endoftext|>", "<|return|>", "<|end|>"], repeat_penalty=1.0)
        self.m.tokens_in += len(toks)
        self.m.tokens_out += r["usage"]["completion_tokens"]
        return r["choices"][0]["text"]

    def read(self, group):
        """[(id, text)] -> {id: "off" | "none" | [idea]}"""
        clean = lambda t: re.sub(r"<\|[^|]*\|>", " ", t)                      # a note can't speak as the system  # noqa: E731
        q = "Notes:\n" + "\n".join("%d: %s" % (i + 1, clean(t)) for i, (_, t) in enumerate(group)) + "\nAnswer:"
        a = self.ask([("system", HEAD), ("user", q)], grammar(len(group), MOST if len(group) == 1 else 3), 90 * len(group) + 60)
        rows = {}
        for ln in a.split("\n"):
            m = re.match(r"(\d+): (.+)$", ln.strip())
            if m and 1 <= int(m.group(1)) <= len(group):
                rows[int(m.group(1)) - 1] = parse(m.group(2))
        return {i: rows.get(j, "none") for j, (i, _) in enumerate(group)}

    def says(self, text, idea):
        """does the note really say it?"""
        t = re.sub(r"<\|[^|]*\|>", " ", text)
        a = self.ask([("system", ASK), ("user", 'Note: "%s"\n\nClaim: %s\n\nDoes the note say this? yes or no' % (t, K.sentence(*idea)))], 'root ::= "yes" | "no"', 3)
        return a.strip() == "yes"
