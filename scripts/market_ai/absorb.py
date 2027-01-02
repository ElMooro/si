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
import re
import sys
import time

import book as K
import focus as FO
import reader as R
import store as S

STATE, PART, LINKS = S.PRIV + "brain/read.json", S.PRIV + "brain/parts/%d.json", S.PRIV + "brain/links.json"
MODEL = "qwen36-35b"                              # 90 of 100 ideas right on notes it had never seen (studies/reader_bench.py, Dec 28 2026); gpt-oss 20B got 50
STAMP = R.VERSION + "|" + MODEL
OFF, NONE, IDEAS = "off", "none", "ideas"
NOW = lambda: datetime.now(timezone.utc)  # noqa: E731


def arg(name, default=None):
    return sys.argv[sys.argv.index(name) + 1] if name in sys.argv else default


def print_of(text, doubt=None):
    return hashlib.sha1((STAMP + "|" + text + "|" + json.dumps(doubt)).encode()).hexdigest()[:14]


def material(since=0):
    """every note that may be read: [(id, day it was written, "note" or "video", text, fingerprint, moment)]; and why something is missing."""
    import brain as B
    import claims as N
    ns, why = B.raw_notes(since)
    out = []
    for n in ns:
        v, text = B.video_of(n), str(n.get("text") or "").encode("utf-16", "surrogatepass").decode("utf-16", "ignore")      # half a character cut off in a paste
        if v and "doubt" not in n:
            continue                                                       # its accuracy check hasn't finished
        if v:
            text = N.without_doubt(text, n.get("doubt"))
        day = datetime.fromtimestamp(int(n.get("created") or 0) / 1000, timezone.utc).strftime("%Y-%m-%d")
        out.append((str(n.get("id")), day, "video" if v else "note", text, print_of(text, n.get("doubt")), int(n.get("created") or 0)))
    return out, why


def so_far():
    """{(note, fingerprint)} of all that was read: what is put together, and what machines have saved since, so that a run that was stopped
    early costs no second reading."""
    return {(k, v[0]) for name in [STATE] + [PART % i for i in range(8)] for k, v in ((S.get(name, S.PRIVATE) or {}).get("notes") or {}).items()}


def waiting(mat, done):
    """what is new, changed, or was read by an older reader: his own notes before any video, then the newest first."""
    return sorted((m for m in mat if (m[0], m[4]) not in done), key=lambda m: (m[2] != "video", m[1]), reverse=True)


def machines(own, videos=0):
    """one machine reads about 270 words a minute; none is asked for when nothing is new. Seven at most for his own notes, so that the others'
    work isn't held up; three for videos alone, because a whole channel can wait a day or two."""
    m = lambda words, most: 0 if not words else min(most, 1 + words // 50000)  # noqa: E731
    return max(m(own, 7), m(videos, 3))


def plan():
    mat, why = material()
    w = waiting(mat, so_far())
    k = int(arg("--machines", 0) or 0) or machines(*[sum(1 + len(m[3].split()) for m in w if (m[2] == "video") == v) for v in (False, True)])
    k = min(k, max(1, len(w))) if w else 0
    print("notes", len(mat), "videos", len({video(m[0]) for m in mat if m[2] == "video"}), "to read", len(w), "words", sum(len(m[3].split()) for m in w), "machines", k, why)
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as f:
            f.write("shards=%s\nsince=%d\n" % (json.dumps(list(range(k))), max(0, min((m[5] for m in w if m[2] == "video"), default=int(time.time() * 1000)) - 1000)))      # the machines fetch only the videos still to be read


def blocks(todo, notes=240, words=8000):
    """what is read before the next save: a few hundred notes, or half an hour of a video."""
    out, n = [[]], 0
    for m, ps in todo:
        w = len(m[3].split())
        if out[-1] and (len(out[-1]) >= notes or n + w > words):
            out.append([])
            n = 0
        out[-1].append((m, ps))
        n += w
    return out if out[0] else []


def work(i, n, minutes, since=0):
    t0 = time.time()
    mat, _ = material(since)
    part = S.get(PART % i, S.PRIVATE) or {}
    mine = [m for m in waiting(mat, so_far()) if int(hashlib.sha1(m[0].encode()).hexdigest(), 16) % n == i]
    have = dict(part.get("notes") or {})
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
    t1, seen = time.time(), 0
    for block in blocks(todo):                                             # some notes at a time: read, look again, save
        seen += len(block)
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
        print("%5.0f s  read %d of %d, second look %s, tokens in %d out %d, no answer %d" % (time.time() - t1, seen, len(todo), dict(said), rd.m.tokens_in, rd.m.tokens_out, getattr(rd, "lost", 0)), flush=True)
        if time.time() - t0 > minutes * 60:
            print("time is up; the rest is read next time")
            break


def video(note_id):
    """a video's note is named yt-<video>-<part>."""
    return note_id.rsplit("-", 1)[0]


def writings(texts):
    """how many different writings these notes are. 301 notes made from one 18-word form are one writing with other numbers in it, and the same
    article pasted twice is one too: two notes belong together when half of the shorter one's runs of four words stand in the other."""
    found = []
    for t in texts:
        w = re.findall(r"[^\W\d_]+", t.lower())
        s = {" ".join(w[i:i + 4]) for i in range(len(w) - 3)} or {" ".join(w)}
        for g in found:
            if 2 * len(s & g) >= min(len(s), len(g)):
                break
        else:
            found.append(s)
    return len(found)


def links_of(notes, text=None):
    """{idea: how many notes and when} -> the list of ideas, the most repeated first, each with its rule or the reason it has none."""
    z = {}
    for i, (h, s, ks, day, words, kind) in notes.items():
        for k in ks:
            a = z.setdefault(k, {"n": [], "videos": set(), "first": day, "last": day})
            if kind == "video":
                a["videos"].add(video(i))                                 # a long video is several notes, and still one video
            else:
                a["n"].append(i)
            a["first"], a["last"] = min(a["first"], day), max(a["last"], day)
    out = []
    for k, a in z.items():
        a["videos"], a["notes"] = len(a["videos"]), len(a["n"])
        a["n"] = writings([text[i] for i in a["n"]]) if text else a["notes"]
        x = R.parse(k)
        if not isinstance(x, list):
            continue
        cs, e = x[0]
        lack = sorted({n for n in [c[0] for c in cs] + [e[0]] if K.BOOK[n][0] == "x"})
        r = None if lack else K.rule([tuple(c) for c in cs], e)
        out.append(dict(a, key=k, causes=[list(c) for c in cs], effect=list(e), rule=r, lack=lack))
    return sorted(out, key=lambda a: (-FO.voice(a), -a["n"], a["key"]))


def keep():
    mat, why = material()
    if why or not mat:
        raise SystemExit("the notes could not be read; nothing changed")
    now, kind = {m[0]: m[4] for m in mat}, {m[0]: m[2] for m in mat}
    st = S.get(STATE, S.PRIVATE) or {}
    notes = {k: v for k, v in (st.get("notes") or {}).items() if k in now}       # a note he deleted is forgotten
    before = {k: v[0] for k, v in notes.items()}
    for i in range(8):
        for k, v in ((S.get(PART % i, S.PRIVATE) or {}).get("notes") or {}).items():
            if now.get(k) == v[0]:
                notes[k] = v
    day = NOW().astimezone(__import__("zoneinfo").ZoneInfo("America/Chicago")).strftime("%Y-%m-%d")
    old = {a["key"] for a in (S.get(LINKS, S.PRIVATE) or {}).get("links", [])}
    ls = links_of(notes, {m[0]: m[3] for m in mat})
    fresh = [k for k, v in notes.items() if before.get(k) != v[0]]
    d = st.setdefault("days", {}).setdefault(day, {"read": 0, "words": 0, "ideas": 0, "with": 0})
    d["read"] += sum(kind[k] != "video" for k in fresh)
    d["videos"] = d.get("videos", 0) + len({video(k) for k in fresh if kind[k] == "video"})
    d["words"] += sum(notes[k][4] for k in fresh)
    d["with"] += sum(notes[k][1] == IDEAS for k in fresh)
    d["ideas"] += sum(a["key"] not in old for a in ls)
    s = sums(notes, ls, kind)
    st.update(v=STAMP, notes=notes, at=NOW().isoformat(timespec="seconds"), total=s["total"], left=s["left"])
    S.put(STATE, st, S.PRIVATE)
    S.put(LINKS, {"at": st["at"], "links": ls, "sums": s, "days": st["days"]}, S.PRIVATE)
    print("kept", {k: v for k, v in s.items() if k != "lack"}, "today", d)



def sums(notes, ls, kind):
    """his own notes and the videos counted apart. kind: {every note there is: "note" or "video"}."""
    own = {k: v for k, v in notes.items() if v[5] != "video"}
    c, total = Counter(v[1] for v in own.values()), sum(x != "video" for x in kind.values())
    there, open_ = {video(k) for k, x in kind.items() if x == "video"}, {video(k) for k, x in kind.items() if x == "video" and k not in notes}
    done = [v for v in notes.values() if v[5] == "video"]
    videos = {"total": len(there), "read": len(there - open_), "words": sum(v[4] for v in done), "with": len({video(k) for k, v in notes.items() if v[5] == "video" and v[1] == IDEAS})}
    lack = Counter(x for a in ls for x in a["lack"] for _ in range(FO.voice(a)))
    return {"total": total, "read": len(own), "left": total - len(own), "videos": videos, "words": sum(v[4] for v in own.values()), "off": c[OFF], "none": c[NONE], "with": c[IDEAS], "ideas": len(ls), "testable": sum(bool(a["rule"]) for a in ls),
            "once": sum(FO.voice(a) == 1 for a in ls), "lack": dict(lack.most_common())}


def public(L, claims, tests=None, today=None):
    """what the page shows of his brain: counts, his most repeated ideas in our own words with what history says, and the map of what he
    links to what. L: links.json; claims: the checker's list; tests: the changes that give his notes more weight."""
    import brain as B
    ls, out = L.get("links", []), dict(L.get("sums") or {})
    say = {}
    for a in ls:
        c = claims.get("rule|" + B.fingerprint(a["rule"])) if a["rule"] else None
        say[a["key"]] = c or {"status": "open", "why": "JustHodl has no history to test it on"}
    seen, rows = set(), []
    for a in ls:                                                            # two ideas can end in the same rule
        f = B.fingerprint(a["rule"]) if a["rule"] else a["key"]
        if f in seen:
            continue
        seen.add(f)
        c, same = say[a["key"]], [b for b in ls if b["rule"] and B.fingerprint(b["rule"]) == f] if a["rule"] else [a]
        w = a["rule"]["words"] if a["rule"] else K.cap(sentence_of(a))
        rows.append({"words": w, "n": sum(b["n"] for b in same), "notes": sum(b.get("notes") or 0 for b in same), "videos": max(b["videos"] for b in same), "status": c["status"], "why": c["why"], "last": a["last"], "gain": c.get("gain"), "dir": (a["rule"] or {}).get("dir"), "on": c.get("on"), "lack": bool(a["lack"])})
    tested = [r for r in rows if r["status"] in ("held", "failed") and r["gain"] is not None]
    most = lambda r: (-r["n"], -r["videos"])  # noqa: E731 - his own notes first
    right = lambda z: [sum(r["gain"] * r["dir"] > 0 for r in z), len(z)]  # noqa: E731
    out.update(status={k: sum(r["status"] == k for r in rows) for k in ("held", "failed", "open")}, way=right(tested), way_often=right([r for r in tested if r["n"] >= 3]), lists={k: sorted((r for r in rows if r["status"] == k), key=most)[:40] for k in ("held", "failed", "open")},
               often=sorted(rows, key=most)[:40], lack=[[K.BOOK[k][2], n] for k, n in list((out.get("lack") or {}).items())[:10]], days=[[d, v["read"], v["words"], v["ideas"]] for d, v in sorted((L.get("days") or {}).items())][-120:], today=(L.get("days") or {}).get(today), at=L.get("at"), map=chart(ls, say))
    if tests:
        out["weight"] = tests
    return out


def sentence_of(a):
    a_, b = K.sentence([tuple(c) for c in a["causes"]], tuple(a["effect"])).split(", ")[0], a["effect"]
    nm = K.BOOK[b[0]][2]
    return "%s: %s" % (a_, nm if K.BOOK[b[0]][0] == "e" else nm + {"up": ", higher", "down": ", lower", "crash": ", a crash"}[b[1]])


def chart(ls, say):
    """the map of his brain: causes down, what they move across, how many notes say so and which way, and whether any of it held up."""
    cell, r, c = {}, Counter(), Counter()
    for a in ls:
        n = FO.voice(a)
        e, way = a["effect"][0], 1 if a["effect"][1] == "up" else -1
        for name, st, _ in a["causes"]:
            up = -1 if st in ("down", "low", "below", "inverted") else 1
            z = cell.setdefault((name, e), [0, 0, 0, 0])
            z[0] += n
            z[1] += n * way * up                                            # + they move together, - against each other
            z[2] += say[a["key"]]["status"] == "held"
            z[3] += 1
            r[name] += n
            c[e] += n
    rs, cs = [k for k, _ in r.most_common(16)], [k for k, _ in sorted(c.most_common(12), key=lambda x: (x[0] != "sp500", -x[1]))]
    return {"rows": [[k, K.cap(K.BOOK[k][2]), r[k]] for k in rs], "cols": [[k, K.cap(K.BOOK[k][2]), c[k]] for k in cs], "cells": [[rs.index(a), cs.index(b), *v] for (a, b), v in sorted(cell.items()) if a in rs and b in cs and a != b]}


def main(job):
    """an error is named by its kind and its place; its text could hold a note, so it is never printed."""
    try:
        {"plan": plan, "work": lambda: work(int(arg("--shard", 0)), int(arg("--of", 1)), float(arg("--minutes", 150)), int(arg("--since", 0) or 0)), "keep": keep}[job]()
        return 0
    except Exception as ex:  # noqa: BLE001
        tb, at = ex.__traceback__, []
        while tb:
            at.append("%s:%d" % (os.path.basename(tb.tb_frame.f_code.co_filename), tb.tb_lineno))
            tb = tb.tb_next
        print("FAILED", job, type(ex).__name__, " < ".join(at[::-1][:4]))
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1]))
