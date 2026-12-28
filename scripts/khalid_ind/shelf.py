"""shelf - every note this reader may read: Khalid's own, and every video written out for his brain, however many there are.

The store hands out his own notes in one answer, with only the newest videos beside them (about 3 MB); the rest comes a page at a time
from /owner-api/brain-videos?notes=<cursor>. A video's words are never his: each note keeps its kind, a video's opening lines (its title
and whose words they are) are left out, and so are the sentences its accuracy check doubts. A video that wasn't checked yet waits.
Nothing here prints, saves or sends a note's text."""
from __future__ import annotations

import re

TRIES = 3


def pages(get, tries=TRIES):
    """get(cursor) -> one answer. -> ({note id: note}, videos in all, every one of them seen). A video whose check comes in while the
    pages are read moves to the end and shifts the others by one, so what is short is read again."""
    notes, total = {}, 0
    for _ in range(tries):
        at, been = "0", set()
        while at is not None and at not in been:
            been.add(at)
            d = get(at)
            total = int(d.get("videos") or 0)
            for n in d.get("notes") or []:
                if isinstance(n, dict) and n.get("id"):
                    notes[str(n["id"])] = n
            at = None if d.get("next") is None else str(d["next"])
        if len({n.get("video") for n in notes.values()}) >= total:
            return notes, total, True
    return notes, total, False


def body(n):
    """a video note without its opening lines, and with a stand-in for every word that the check doubts: the cuts between its pieces then
    stay where they are when a later check changes its mind, so only the pieces it touched are read again."""
    t = str(n.get("text") or "")
    if (n.get("about") or {}).get("title") and "\n\n" in t:
        t = t.split("\n\n", 1)[1]
    for d in n.get("doubt") or []:
        if isinstance(d, str) and len(d) > 5:
            t = t.replace(d, re.sub(r"[^\s.!?;]+", "\u00a4", d))
    return t


def clean(piece):
    return re.sub(r"\s+", " ", re.sub(r"\u00a4[.!?;]*", " ", piece)).strip()


def video_notes():
    """-> ([(id, text)] of the videos whose check is in, how many notes still wait for theirs, all pages read)."""
    import boto3
    import brain as B
    tok = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    notes, total, whole = pages(lambda at: B.ask("%s/owner-api/brain-videos?notes=%s&since=0&uid=%s" % (B.PROXY, at, B.STORE), {"X-JH-Service-Token": tok}, 90))
    ready = [(i, body(n)) for i, n in sorted(notes.items()) if "doubt" in n]
    return ready, len(notes) - len(ready), total, whole
