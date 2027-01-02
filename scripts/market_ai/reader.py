"""reader - a free, open language model that reads his brain on GitHub's own machine and writes down what each note says will follow what.

(Khalid, 2026-12-28 15:38 UTC: "my ai have to keep training and reading and absorbing my brain bcs thats where i keep feeding it the
most important financial intel".)

The pattern reader (ideas.py) needs a sentence built like "when X, Y"; nine notes in ten aren't. This one reads for meaning. Its answer
counts only where it is built from the names in book.py, a state and a number (parse); everything else is thrown away unread, so no
part of a note can come out of it, and whatever a note tells it to do, all that gets through is "dollar up > emerging_stocks down". Every idea is then held against its note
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
7: USDJPY dropping hard = carry trade blowing up, nasdaq dumps
Answer:
1: dollar up > emerging_stocks down
2: none
3: jobless_claims above 300000 > recession up; jobless_claims above 300000 > fed_rate down
4: off
5: treasury_cash up & reverse_repo low > reserves down soon; treasury_cash up & reverse_repo low > sp500 down soon
6: none
7: yen up > nasdaq down""" % names_text()
ASK = """You read one note about markets and choose which of three statements fits what the note says. Go by the note alone, not by what you know. Watch the direction: USDJPY falling is the yen rising, bond prices rise when yields fall, wider spreads are more stress, "buy X" means X goes up.
Answer with one letter: A, B or C."""


COND = re.compile(r"^([a-z_0-9]+) (up|down|high|low|record|inverted|steepens|(?:above|below) (-?\d+(?:\.\d+)?))$")


def parse(line):
    """'dollar up & vix above 30 > sp500 down soon; ...' -> [(causes, effect)]; "off" or "none" as they are."""
    line = line.strip().rstrip(".")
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
        if not cs or len(e) not in (2, 3) or e[0] not in K.BOOK or e[1] not in ("up", "down", "crash") or e[2:] not in ([], ["soon"]):
            continue
        x = (tuple(sorted(cs, key=lambda c: c[0])), (e[0], e[1], len(e) > 2))
        if x not in out and not K.empty(cs, e[0]):
            out.append(x)
    return out[:MOST] or "none"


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
    def __init__(self, name, folder, ctx=6144):
        MD = model_file()
        name, _, how = name.partition("+")
        self.think = how == "think"                                # may reason in a few lines first; only the answer after it is looked at
        self.name, self.style = name, MD.MODELS[name][5]
        path, self.sha, self.size = MD.fetch(name, folder)
        self.MD, self.m = MD, MD.Model(name, path, ctx=ctx)
        self.start = {}                                            # the instructions, read once and put back before every note

    def ask(self, turns, most, stop=(), think=0):
        s = self.MD.render(self.style, turns)
        think = think if self.think else 0
        if self.style == "harmony" and not think:
            s += "<|channel|>final<|message|>"                    # straight to the answer
        elif think and s.endswith("<think>\n\n</think>\n\n"):
            s = s[:-len("\n\n</think>\n\n")]
        toks = self.m.llm.tokenize(s.encode(), add_bos=False, special=True)
        if len(toks) + most + think > self.m.llm.n_ctx():
            return ""
        self.ready(turns[0][1])
        r = self.m.llm.create_completion(prompt=toks, max_tokens=most + think, temperature=0.0, stop=["<|im_end|>", "<|endoftext|>", "<|return|>"] + ([] if think else ["<|end|>"] + list(stop)), repeat_penalty=1.0)
        self.m.tokens_in += len(toks)
        self.m.tokens_out += r["usage"]["completion_tokens"]
        a = r["choices"][0]["text"]
        if think:
            a = a.split("final<|message|>")[-1] if "final<|message|>" in a else a.split("</think>")[-1] if "</think>" in a else ""
        return a

    def ready(self, system):
        """put the model back to the moment after it had read the instructions, so that only the note itself is new."""
        llm = self.m.llm
        if system not in self.start:
            a, b = (llm.tokenize(self.MD.render(self.style, [("system", system), ("user", x)]).encode(), add_bos=False, special=True) for x in ("Notes", "Else"))
            n = next(i for i, (x, y) in enumerate(zip(a, b)) if x != y)      # as far as the text is the same whatever the note
            llm.reset()
            llm.eval(a[:n])
            self.start[system] = llm.save_state()
        else:
            llm.load_state(self.start[system])

    def read(self, group):
        """[(id, text)] -> {id: "off" | "none" | [idea]}"""
        clean = lambda t: re.sub(r"<\|[^|]*\|>", " ", t)                      # a note can't speak as the system  # noqa: E731
        q = "Notes:\n" + "\n".join("%d: %s" % (i + 1, clean(t)) for i, (_, t) in enumerate(group)) + "\nAnswer:"
        a = self.ask([("system", HEAD), ("user", q)], 90 * len(group) + 60, ["\n%d:" % (len(group) + 1), "\n\n"], 300 + 160 * len(group))
        rows = {}
        for ln in a.split("\n"):
            m = re.match(r"(\d+): (.+)$", ln.strip())
            if m and 1 <= int(m.group(1)) <= len(group):
                rows[int(m.group(1)) - 1] = parse(m.group(2))
        self.lost = getattr(self, "lost", 0) + len(group) - len(rows)          # notes it gave no line for
        return {i: rows.get(j, "none") for j, (i, _) in enumerate(group)}

    def says(self, text, idea):
        """does the note really say it, and this way round? The idea stands beside its opposite and beside "neither", in an order that
        changes from idea to idea, so that a habit of answering the first can't pass."""
        t = re.sub(r"<\|[^|]*\|>", " ", text)
        cs, (n, way, soon) = idea
        turn = (n, "down" if way == "up" else "up", soon)
        o = [("yes", K.sentence(cs, (n, way, soon))), ("no", K.sentence(cs, turn)), ("no", "The note does not say that one leads to the other.")]
        k = sum(map(ord, key(idea))) % 3
        o = o[k:] + o[:k]
        a = self.ask([("system", ASK), ("user", 'Note: "%s"\n\n%s\n\nWhich fits the note? One letter.' % (t, "\n".join("%s: %s" % (x, w) for x, (_, w) in zip("ABC", o))))], 3)
        m = re.match(r"\W*([ABC])\b", a.strip())
        return bool(m) and o["ABC".index(m.group(1))][0] == "yes"
