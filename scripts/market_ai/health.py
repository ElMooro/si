"""health - the market AI looks after itself: it notices a run that failed, an input that is missing or late and a method that went bad,
repairs what is safe to repair, and says on its page what it could not.

(Khalid, 2026-12-27 17:47 UTC: "keep evolving and keep improving and self healing non stop".)

Safe repairs, and only these: run the lesson again; use the last good copy of a missing input and say how old it is; fall back to the
usual odds where its own went wrong. It never starts an engine, changes a schedule or a limit, or spends money."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import os

import numpy as np

import features as F
import series as Q
import store as S

COPY, RUNS = S.PRIV + "kept/inputs.npz", S.PRIV + "school/runs.json"
OUTSIDE = ("fred:", "ice:", "gap:", "repo:", "calc:", "auction:", "px:", "web:")        # what is asked of others; an engine's file stays in the bucket when it fails
MOST = {"web:": 120, "px:": 6}                                                          # days a copy may stand in for the real thing
ENDED = 250


def keep(ser, px):
    """a copy of everything asked of others today."""
    a, meta = {}, {}
    for sid, s in ser.items():
        if sid.startswith(OUTSIDE):
            a["t|" + sid], a["v|" + sid] = s.t.astype(np.int32), s.v
            meta[sid] = [s.group, s.name, s.source, s.kind]
    for k, p in px.items():
        a["d|" + k], a["c|" + k] = np.array([Q.dn(d) for d, _ in p], dtype=np.int32), np.array([c for _, c in p])
    a["meta"] = np.array(json.dumps(meta))
    S.put_npz(COPY, **a)


def mend(ser, px, notes, kept=None):
    """put yesterday's copy where today's answer is missing. -> [what was mended]."""
    kept = S.get_npz(COPY) if kept is None else kept
    if not kept:
        return []
    last = max([s.t[-1] for s in ser.values() if len(s.t)], default=0)
    meta, out = json.loads(str(kept["meta"])), []
    for k in [x[2:] for x in kept if x.startswith("d|")]:
        if k not in px and last - int(kept["d|" + k][-1]) <= MOST["px:"]:
            px[k] = [(Q.ds(d), float(c)) for d, c in zip(kept["d|" + k], kept["c|" + k])]
    for sid, (group, name, source, kind) in meta.items():
        t = kept["t|" + sid]
        most = next((n for p, n in MOST.items() if sid.startswith(p)), 45)
        if sid in ser or not len(t) or last - int(t[-1]) > most:
            continue
        s = Q.Series(sid, group, name, source, [], kind=kind)
        s.t, s.v = t.astype(np.int64), kept["v|" + sid]
        ser[sid] = s
        out.append({"id": sid, "name": name, "until": min(Q.ds(t[-1]), datetime.now(timezone.utc).strftime("%Y-%m-%d"))})
    if out:
        notes.append("%d inputs from the last good copy" % len(out))
    return out


def late(ser, as_of):
    """inputs that should have had a newer reading by now -> [{name, source, last, days}], and how many ended long ago."""
    d, out, ended, of = Q.dn(as_of), {}, 0, {}
    for s in ser.values():
        of[s.source] = of.get(s.source, 0) + 1
    for sid, s in ser.items():
        if len(s.t) < 20 or s.group == "brain":
            continue
        age = int(d - s.t[-1])
        step = float(np.median(np.diff(s.t[-40:])))
        if age > ENDED:
            ended += 1
        elif age > max(2.6 * step + 6, 9):
            k = s.source if sid.startswith("eng:") else sid
            z = out.setdefault(k, {"name": s.name.split(":")[0] if sid.startswith("eng:") else s.name, "source": s.source, "last": Q.ds(s.t[-1]), "days": age, "n": 0, "of": of[s.source] if sid.startswith("eng:") else 1})
            z["n"] += 1
            if age < z["days"]:
                z["last"], z["days"] = Q.ds(s.t[-1]), age
    return sorted(out.values(), key=lambda r: -r["days"]), ended


def wild(calls, before):
    """odds no honest run would give: outside 0.5% to 99.5%, not a number, or 45 points away from the last call on the same thing."""
    was, out = {c["id"]: c["odds"] for c in before or []}, []
    for c in calls:
        p = c["odds"]
        if p is None or not np.isfinite(p) or not .005 <= p <= .995 or (c["id"] in was and abs(p - was[c["id"]]) > .45):
            out.append(c["id"])
    return out


def bad(record):
    """predictions whose live grades say to stop listening to them for now: 40 or more, clearly further from the truth than the usual odds.
    record: {id: [(miss of its odds, miss of the usual odds)]}"""
    out = []
    for k, v in record.items():
        if len(v) >= 40:
            d = np.array([a - b for a, b in v[-120:]])
            if d.mean() > 0 and d.mean() / max(d.std() / np.sqrt(len(d) / 5), 1e-9) > 2.3:
                out.append(k)
    return out


def book(entry=None, last=None):
    """the list of runs. entry: a new one is added and written; last: the newest one is completed."""
    b = S.get(RUNS, S.PRIVATE) or []
    if entry:
        b.append(entry)
    if last and b:
        b[-1].update(last)
    if entry or last:
        S.put(RUNS, b[-400:], S.PRIVATE)
    return b


def runs(b, now):
    """what the list says: how many ran, failed, were done again by themselves, and any still broken."""
    week = [r for r in b if now - r["t"] < 7 * 86400]
    dead = [r for r in b if r.get("ok") is None and now - r["t"] > 3 * 3600]
    failed = [r for r in week if r.get("ok") is False or r in dead]
    again = [r for r in week if r.get("ok") and r.get("tries", 1) > 1]
    good = [r for r in b if r.get("ok")]
    broken = [r for r in failed if not any(g["t"] > r["t"] for g in good)]
    return {"week": len(week), "failed": len(failed), "again": len(again), "recovered": len(failed) - len(broken), "broken": [{"at": r["at"], "what": r.get("why") or "it stopped before the end"} for r in broken][-3:], "last_good": good[-1]["at"] if good else None}


def machine():
    return "his computer" if os.environ.get("JH_HOME") else "GitHub"
