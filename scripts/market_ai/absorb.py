#!/usr/bin/env python3
"""absorb - the brain read through, note by note, and kept up to date: what each note says follows what (reader.py), written down once.

(Khalid, 2026-12-28 15:38 UTC: "my ai have to keep training and reading and absorbing my brain bcs thats where i keep feeding it the
most important financial intel".)

  plan   how many notes are new, changed or not yet read by today's reader -> how many machines are needed (none on most runs)
  work   one machine reads its share; what it has so far is saved every few minutes, so nothing is read twice after a stop
  keep   all shares together -> the list of ideas his brain holds, each with how many notes say it and the rule history can test

What is kept, in the private bucket: per note its number, a fingerprint, its day, how many words, and the ideas in fixed names.
No text. What is printed: counts."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
import sys
import time

import book as K
import reader as R
import store as S

STATE, PART, LINKS = S.PRIV + "brain/read.json", S.PRIV + "brain/parts/%d.json", S.PRIV + "brain/links.json"
MODEL = "gptoss20b"
STAMP = R.VERSION + "|" + MODEL
OFF, NONE, IDEAS = "off", "none", "ideas"
NOW = lambda: datetime.now(timezone.utc)  # noqa: E731


def arg(name, default=None):
    return sys.argv[sys.argv.index(name) + 1] if name in sys.argv else default


def print_of(text, doubt=None):
    return hashlib.sha1((STAMP + "|" + text + "|" + json.dumps(doubt)).encode()).hexdigest()[:14]


def material():
    """every note that may be read: [(id, day it was written, "note" or "video", text, fingerprint)]; and why there is none."""
    import brain as B
    import claims as N
    ns, why = B.raw_notes()
    out = []
    for n in ns:
        v, text = B.video_of(n), str(n.get("text") or "")
        if v and "doubt" not in n:
            continue                                                       # its accuracy check hasn't finished
        if v:
            text = N.without_doubt(text, n.get("doubt"))
        day = datetime.fromtimestamp(int(n.get("created") or 0) / 1000, timezone.utc).strftime("%Y-%m-%d")
        out.append((str(n.get("id")), day, "video" if v else "note", text, print_of(text, n.get("doubt"))))
    return out, why


def waiting(mat, st):
    """what is new, changed, or was read by an older reader; the newest first."""
    done = st.get("notes") or {}
    return sorted((m for m in mat if (done.get(m[0]) or [None])[0] != m[4]), key=lambda m: m[1], reverse=True)


def machines(n):
    return 0 if not n else 1 if n <= 900 else min(8, 1 + n // 1700)


def plan():
    mat, why = material()
    st = S.get(STATE, S.PRIVATE) or {}
    w = waiting(mat, st)
    k = int(arg("--machines", 0) or 0) or machines(len(w))
    k = min(k, max(1, len(w))) if w else 0
    print("notes", len(mat), "to read", len(w), "words", sum(len(m[3].split()) for m in w), "machines", k, why)
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as f:
            f.write("shards=%s\n" % json.dumps(list(range(k))))


def work(i, n, minutes):
    t0 = time.time()
    mat, _ = material()
    st = S.get(STATE, S.PRIVATE) or {}
    part = S.get(PART % i, S.PRIVATE) or {}
    mine = [m for m in waiting(mat, st) if int(hashlib.sha1(m[0].encode()).hexdigest(), 16) % n == i]
    have = {k: v for k, v in (part.get("notes") or {}).items()}
    mine = [m for m in mine if (have.get(m[0]) or [None])[0] != m[4]]
    print("mine", len(mine), "already done", len(have), flush=True)
    out = dict(have)
    todo = []
    for m in mine:
        ps = R.pieces(m[3])
        if not ps or len(m[3].split()) < 3:
            out[m[0]] = [m[4], OFF, [], m[1], len(m[3].split()), m[2]]
            continue
        todo.append((m, ps))
    rd = R.Reader(MODEL, os.environ.get("CODE_AI_MODELS", "/tmp/models"))
    print("reader ready %.0f s" % (time.time() - t0), flush=True)
    said = Counter()
    last, t1 = time.time(), time.time()
    for a in range(0, len(todo), 240):                                    # a few hundred notes at a time: read, look again, save
        block = todo[a:a + 240]
        got, text = {}, {}
        for m, ps in block:
            for j, p in enumerate(ps):
                text[(m[0], j)] = p
        for g in R.batches(list(text.items())):
            got.update(rd.read(g))
            if time.time() - t0 > minutes * 60 + 600:
                break
        for m, ps in block:
            rs = [got.get((m[0], j)) for j in range(len(ps))]
            if any(r is None for r in rs):
                continue                                                   # out of time: another run reads it
            keep = []
            for j, r in enumerate(rs):
                for x in r if isinstance(r, list) else []:
                    ok = rd.says(ps[j], x)
                    said["yes" if ok else "no"] += 1
                    if ok and R.key(x) not in keep:
                        keep.append(R.key(x))
            out[m[0]] = [m[4], IDEAS if keep else OFF if all(r == OFF for r in rs) else NONE, keep, m[1], len(m[3].split()), m[2]]
        S.put(PART % i, {"notes": out, "at": NOW().isoformat(timespec="seconds")}, S.PRIVATE)
        print("%5.0f s  read %d of %d, second look %s, tokens in %d out %d, no answer %d" % (time.time() - t1, min(a + 240, len(todo)), len(todo), dict(said), rd.m.tokens_in, rd.m.tokens_out, getattr(rd, "lost", 0)), flush=True)
        if time.time() - t0 > minutes * 60:
            print("time is up; the rest is read next time")
            break


def links_of(notes):
    """{idea: how many notes and when} -> the list of ideas, the most repeated first, each with its rule or the reason it has none."""
    z = {}
    for h, s, ks, day, words, kind in notes.values():
        for k in ks:
            a = z.setdefault(k, {"n": 0, "videos": 0, "first": day, "last": day})
            a["n"] += kind != "video"
            a["videos"] += kind == "video"
            a["first"], a["last"] = min(a["first"], day), max(a["last"], day)
    out = []
    for k, a in z.items():
        x = R.parse(k)
        if not isinstance(x, list):
            continue
        cs, e = x[0]
        lack = sorted({n for n in [c[0] for c in cs] + [e[0]] if K.BOOK[n][0] == "x"})
        r = None if lack else K.rule([tuple(c) for c in cs], e)
        out.append(dict(a, key=k, causes=[list(c) for c in cs], effect=list(e), rule=r, lack=lack))
    return sorted(out, key=lambda a: (-(a["n"] + a["videos"]), a["key"]))


def keep():
    mat, why = material()
    if why or not mat:
        raise SystemExit("the notes could not be read; nothing changed")
    now = {m[0]: m[4] for m in mat}
    st = S.get(STATE, S.PRIVATE) or {}
    notes = {k: v for k, v in (st.get("notes") or {}).items() if k in now}       # a note he deleted is forgotten
    before = {k: v[0] for k, v in notes.items()}
    for i in range(8):
        for k, v in ((S.get(PART % i, S.PRIVATE) or {}).get("notes") or {}).items():
            if now.get(k) == v[0]:
                notes[k] = v
    day = NOW().astimezone(__import__("zoneinfo").ZoneInfo("America/Chicago")).strftime("%Y-%m-%d")
    old = {a["key"] for a in (S.get(LINKS, S.PRIVATE) or {}).get("links", [])}
    ls = links_of(notes)
    fresh = [k for k, v in notes.items() if before.get(k) != v[0]]
    d = st.setdefault("days", {}).setdefault(day, {"read": 0, "words": 0, "ideas": 0, "with": 0})
    d["read"] += len(fresh)
    d["words"] += sum(notes[k][4] for k in fresh)
    d["with"] += sum(notes[k][1] == IDEAS for k in fresh)
    d["ideas"] += sum(a["key"] not in old for a in ls)
    left = sum(notes.get(k, [None])[0] != h for k, h in now.items())
    st.update(v=STAMP, notes=notes, at=NOW().isoformat(timespec="seconds"), total=len(now), left=left)
    S.put(STATE, st, S.PRIVATE)
    S.put(LINKS, {"at": st["at"], "links": ls, "sums": sums(notes, ls, len(now), left), "days": st["days"]}, S.PRIVATE)
    print("kept", {k: v for k, v in sums(notes, ls, len(now), left).items() if not isinstance(v, (list, dict))}, "today", d)


def sums(notes, ls, total, left):
    c = Counter(v[1] for v in notes.values())
    lack = Counter(x for a in ls for x in a["lack"] for _ in range(a["n"] + a["videos"]))
    return {"total": total, "read": len(notes), "left": left, "words": sum(v[4] for v in notes.values()), "off": c[OFF], "none": c[NONE], "with": c[IDEAS], "ideas": len(ls), "testable": sum(bool(a["rule"]) for a in ls),
            "once": sum(a["n"] + a["videos"] == 1 for a in ls), "lack": dict(lack.most_common())}


if __name__ == "__main__":
    {"plan": plan, "work": lambda: work(int(arg("--shard", 0)), int(arg("--of", 1)), float(arg("--minutes", 150))), "keep": keep}[sys.argv[1]]()
