"""The loop that makes his own coding AI better without anybody (Khalid, Dec 28: "teach mine how to self evolve and self improve on its own non stop"):

  1. it works through practice problems (daily.py, desk.py) and gets checked lessons, first of all where it failed (lessons.py)
  2. when enough new lessons lie there, a new version of it is trained from ALL lessons (school/train.py), free, on Kaggle's cards
  3. the new version and the one in use answer the same problems, which neither ever trained on; another set every round
  4. only a clear win (sign test, p < 0.01) puts the new version to work; otherwise the old one stays, and the loop goes on collecting

It can't buy anything: Kaggle's allowance is free and holds no card, the rented teacher stops at the limit in rent.py, and nothing here names a price.
  tick   (AWS + Kaggle key)  one step of the above; run by the clock
  sit    (no key, walled)    one share of the comparison
  judge  (AWS)               the decision, written down for good"""
import argparse
import glob
import gzip
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone

import lessons as L
import rent as R
import tasks as T

HERE = os.path.dirname(os.path.abspath(__file__))
LOOP, SHELF = "code-ai/loop.json.gz", "code-ai/versions/"
PUBLIC = "data/code-ai-loop.json"
TOKEN = "/justhodl/kaggle/api-token"
NEW = (1500, 800)                                                             # lessons it takes for the first round, and new ones for each later round
GATE = 440                                                                    # problems in a comparison
SURE = .01
BASE, REV = "Qwen/Qwen2.5-Coder-7B-Instruct", "main"
PACKS = ["transformers==5.27.1", "peft==0.22.0", "accelerate==1.16.0", "bitsandbytes==0.51.0"]


def fresh():
    return {"round": 0, "phase": "collect", "used": 0, "current": None, "rounds": []}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def gate_set(D, n, rounds):
    """Problems for round n: from the trial shelf only, every kind alike, another choice every round."""
    order = {k: sorted(D["trial"][k], key=lambda t: T.h("gate", n, t["id"])) for k in T.KINDS}
    out, i = [], 0
    while len(out) < rounds and any(i < len(v) for v in order.values()):
        out += [v[i] for v in order.values() if i < len(v)]
        i += 1
    assert all(t["shelf"] == "trial" for t in out)
    return out[:rounds]


def lesson_file(book, lost, system):
    """What the training reads. A problem it once got wrong counts twice."""
    b = io.BytesIO()
    with gzip.GzipFile(fileobj=b, mode="wb", mtime=0) as z:
        z.write((json.dumps({"system": system}) + "\n").encode())
        for i in sorted(book["rows"]):
            r = book["rows"][i]
            z.write((json.dumps({"id": i, "ask": r["ask"], "answer": r["answer"], "weight": 2 if i in lost else 1}, ensure_ascii=False) + "\n").encode())
    return b.getvalue()


RUN = '''import glob, os, subprocess, sys
subprocess.run([sys.executable, "-m", "pip", "install", "-q", *%(packs)r], check=True)
import torch
here = os.path.dirname(glob.glob("/kaggle/input/**/lessons.jsonl.gz", recursive=True)[0])
n = max(1, torch.cuda.device_count())
print("cards", n, [torch.cuda.get_device_name(i) for i in range(torch.cuda.device_count())], flush=True)
assert torch.cuda.is_available(), "no graphics card in this session"
subprocess.run([sys.executable, "-m", "torch.distributed.run", "--nproc_per_node", str(n), here + "/train.py", "--lessons", here + "/lessons.jsonl.gz", "--out", "/kaggle/working/version", "--base", %(base)r, "--hours", "%(hours)s"], check=True)
'''


def pack(folder, user, n, data):
    """The two folders Kaggle gets: the lessons (private) and the program that reads them (private)."""
    d, k = folder + "/data", folder + "/kernel"
    os.makedirs(d, exist_ok=True)
    os.makedirs(k, exist_ok=True)
    open(d + "/lessons.jsonl.gz", "wb").write(data)
    shutil.copy(HERE + "/school/train.py", d + "/train.py")
    ds, kn = "code-lessons-%d" % n, "code-round-%d" % n
    json.dump({"title": "Code lessons %d" % n, "id": "%s/%s" % (user, ds), "licenses": [{"name": "other"}]}, open(d + "/dataset-metadata.json", "w"))
    open(k + "/run.py", "w").write(RUN % {"packs": PACKS, "base": BASE, "hours": 10.5})
    json.dump({"id": "%s/%s" % (user, kn), "title": "Code round %d" % n, "code_file": "run.py", "language": "python", "kernel_type": "script", "is_private": True, "enable_gpu": True, "enable_internet": True, "machine_shape": "NvidiaTeslaT4",
               "dataset_sources": ["%s/%s" % (user, ds)], "competition_sources": [], "kernel_sources": [], "model_sources": []}, open(k + "/kernel-metadata.json", "w"))
    return d, k, "%s/%s" % (user, kn)


def kaggle(*a, ok=True):
    """The official command; its words are shown without the key, which it reads from the surroundings and never prints."""
    r = subprocess.run(["kaggle", *a], capture_output=True, text=True, timeout=1200)
    said = (r.stdout + r.stderr).replace(os.environ.get("KAGGLE_API_TOKEN") or "\0", "***").strip()
    if ok and r.returncode:
        raise SystemExit("kaggle %s: %s" % (a[1], said[-300:]))
    return said


def shown(S, book, made, spent, limit, key):
    """data/code-ai-loop.json for its page: counts and results only."""
    by = {}
    for r in book["rows"].values():
        by[r.get("by", "teacher")] = by.get(r.get("by", "teacher"), 0) + 1
    keep = ("round", "at", "lessons", "against", "n", "old", "new", "win", "loss", "better", "failed")
    return {"updated": now(), "phase": S["phase"], "round": S["round"], "lessons": len(book["rows"]), "by": by, "made": made, "need": max(0, NEW[1 if S["round"] else 0] - len(book["rows"]) + S["used"]), "learning": S.get("learning"),
            "key": bool(key), "current": S["current"] and {q: S["current"][q] for q in ("name", "since")}, "rounds": [{q: r[q] for q in keep if q in r} for r in S["rounds"][-40:]], "spent": round(spent, 2), "limit": limit}


def publish(N):
    import boto3
    import invent as V
    p = R.ledger(N)
    try:
        key = bool(boto3.client("ssm", region_name="us-east-1").get_parameter(Name=TOKEN)["Parameter"]["Name"])   # is it there? its value stays sealed
    except Exception:  # noqa: BLE001
        key = False
    N.put(PUBLIC, shown(N.get(LOOP, None) or fresh(), N.get(L.BOOK, None) or L.fresh(), len(V.sure(N)), p.spent("lessons"), p.limit("lessons"), key), N.LIVE)


def due(state, lessons):
    return lessons - state["used"] >= NEW[1 if state["round"] else 0]


def verdict(old, new):
    """{id: right} twice -> what the comparison says"""
    import memory as K
    both = [i for i in new if i in old]
    w, z = sum(new[i] and not old[i] for i in both), sum(old[i] and not new[i] for i in both)
    p = K.sign_p(w, z)
    return {"n": len(both), "old": sum(old[i] for i in both), "new": sum(new[i] for i in both), "win": w, "loss": z, "p": round(p, 6), "better": len(both) >= 200 and w > z and p < SURE}


def out(**k):
    if os.environ.get("GITHUB_OUTPUT"):
        open(os.environ["GITHUB_OUTPUT"], "a").write("".join("%s=%s\n" % x for x in k.items()))


def cmd_tick(a):
    import boto3
    import daily as N
    import model as M
    S, book = N.get(LOOP, None) or fresh(), N.get(L.BOOK, None) or L.fresh()
    print("round", S["round"], "phase", S["phase"], "lessons", len(book["rows"]), "used", S["used"], "in use", S["current"] and S["current"]["name"])
    if S["phase"] == "collect" and not due(S, len(book["rows"])):
        return print("collecting: not enough new lessons yet")
    ssm = boto3.client("ssm", region_name="us-east-1")
    try:
        os.environ["KAGGLE_API_TOKEN"] = ssm.get_parameter(Name=TOKEN, WithDecryption=True)["Parameter"]["Value"].strip()
    except Exception as e:  # noqa: BLE001
        return print("the Kaggle key is not there yet:", type(e).__name__)
    if S["phase"] == "collect":
        user = next((x.split(":")[1].strip() for x in kaggle("config", "view").splitlines() if "username" in x), "")
        assert user and user != "None", "Kaggle did not say whose key this is"
        n = S["round"] + 1
        lost = {i for i, m in (N.get(N.STATE, None) or {}).get("seen", {}).items() if isinstance(m, dict) and m.get("ok") is False}
        d, k, name = pack("/tmp/round", user, n, lesson_file(book, lost, M.SYSTEM))
        kaggle("datasets", "create", "-p", d)
        for _ in range(40):                                                   # it takes a moment until the lessons can be read there
            if "ready" in kaggle("datasets", "status", "%s/code-lessons-%d" % (user, n), ok=False).lower():
                break
            time.sleep(15)
        kaggle("kernels", "push", "-p", k, "--accelerator", "NvidiaTeslaT4", "--timeout", "42000")
        S.update(round=n, phase="train", kernel=name, since=now(), learning=len(book["rows"]))
        N.put(LOOP, S)
        return print("round", n, "is training on", len(book["rows"]), "lessons")
    if S["phase"] == "train":
        said = kaggle("kernels", "status", S["kernel"], ok=False).lower()
        print("training:", said[-120:])
        if any(x in said for x in ("error", "cancel")):
            S["rounds"].append({"round": S["round"], "at": now(), "lessons": S["learning"], "failed": True})
            S.update(phase="collect", used=S["learning"] if sum(bool(r.get("failed")) for r in S["rounds"][-2:]) == 2 else S["used"])   # twice in a row: wait for new lessons
            N.put(LOOP, S)
            raise SystemExit("the training stopped with an error")
        if "complete" not in said:
            return
        kaggle("kernels", "output", S["kernel"], "-p", "/tmp/trained")
        f = glob.glob("/tmp/trained/**/adapter_model.safetensors", recursive=True)
        assert f, "the training left no file"
        folder = os.path.dirname(f[0])
        report = json.load(open(folder + "/report.json"))
        print("trained:", json.dumps({k: v for k, v in report.items() if k != "log"}))
        for x in ("adapter_model.safetensors", "adapter_config.json", "report.json"):
            s3(N).upload_file(folder + "/" + x, N.PRIVATE, SHELF + "%d/%s" % (S["round"], x))
        S.update(phase="gate", report={k: v for k, v in report.items() if k != "log"})
        N.put(LOOP, S)
    D = T.shelves(os.environ["CODE_AI_DATA"], T.LANGS, (N.get(N.HARD, {"tasks": []}) or {}).get("tasks", []))
    os.makedirs("/tmp/gate", exist_ok=True)
    for x in ("adapter_model.safetensors", "adapter_config.json"):
        s3(N).download_file(N.PRIVATE, SHELF + "%d/%s" % (S["round"], x), "/tmp/gate/" + x)
    if S["current"]:
        s3(N).download_file(N.PRIVATE, S["current"]["key"], "/tmp/gate/old.gguf")
    R.save("/tmp/gate/set.json.gz", gate_set(D, S["round"], GATE))
    out(gate="true")


def s3(N):
    return N.s3()


def cmd_sit(a):
    """Both versions answer the same share of the problems, one after the other, on the same machine."""
    import daily as N
    import judge as J
    import model as M
    run = lambda c: J.run_program("python", c, 8)[:2]                        # noqa: E731
    P = [t for t in (N.ready_task(t, run) for t in R.load(a.dir + "/set.json.gz")[a.part:: a.parts]) if t]
    can, path = set(J.ready()), M.fetch(M.OWN, os.environ.get("CODE_AI_MODELS", "/tmp/models"))[0]
    P = [t for t in P if t["kind"] not in T.LANGS or t["lang"] in can]
    both = {}
    for who, lay in (("new", a.dir + "/new.gguf"), ("old", a.dir + "/old.gguf")):
        m, rows, t0 = M.Model(M.OWN, path, lay=lay if os.path.exists(lay) else None), {}, time.time()
        assert who == "old" or os.path.exists(lay), "the new version is not there"
        for t in P:
            v = J.judge(t, m.say([("system", M.SYSTEM), ("user", T.ask_of(t))], N.MOST.get(t["kind"], 700)))
            rows[t["id"]] = bool(v["ok"])
            print(who, t["id"], "ok" if v["ok"] else "NO", round(time.time() - t0), flush=True)
        both[who] = rows
        del m
    os.makedirs(a.out, exist_ok=True)
    json.dump(both, open("%s/sat-%d.json" % (a.out, a.part), "w"))


def cmd_show(a):
    pass


def cmd_judge(a):
    import daily as N
    S = N.get(LOOP, None)
    assert S and S["phase"] == "gate", "no comparison is due"
    old, new = {}, {}
    for f in glob.glob(a.dir + "/sat-*.json"):
        d = json.load(open(f))
        old.update(d["old"])
        new.update(d["new"])
    v = verdict(old, new)
    r = {"round": S["round"], "at": now(), "lessons": S["learning"], "against": S["current"]["name"] if S["current"] else "September", **v, "training": S.get("report")}
    if v["better"]:
        b = open(a.dir + "/new.gguf", "rb").read()
        name, key = "round %d" % S["round"], SHELF + "%d/version.gguf" % S["round"]
        s3(N).put_object(Bucket=N.PRIVATE, Key=key, Body=b, ContentType="application/octet-stream")
        S["current"] = {"name": name, "key": key, "sha256": hashlib.sha256(b).hexdigest(), "bytes": len(b), "since": now()}
    S["rounds"].append(r)
    S.update(phase="collect", used=S["learning"])
    N.put(LOOP, S)
    print(json.dumps(r))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("cmd", choices=["tick", "sit", "judge", "show"])
    p.add_argument("--dir", default="/tmp/gate")
    p.add_argument("--out", default="/tmp/sat")
    p.add_argument("--part", type=int, default=0)
    p.add_argument("--parts", type=int, default=1)
    a = p.parse_args()
    globals()["cmd_" + a.cmd](a)
    if a.cmd != "sit":
        import daily as N
        publish(N)


if __name__ == "__main__":
    sys.exit(main())
