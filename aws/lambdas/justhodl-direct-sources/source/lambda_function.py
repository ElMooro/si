"""justhodl-direct-sources - FRED's numbers read from the agencies that publish them (Khalid, 2026-12-24: "Keep fred and
also get those numbers from their main sources directly").

FRED stays as it is.  Once a day this engine asks each publisher for its own file, keeps the series the platform uses
(ds_map.json: FRED id -> the publisher's file, its own series id and the power of ten between the two units), works out
the few series FRED works out itself from the same parts, and compares what changed with FRED's newest readings.

  data/warm/direct/s/<FRED id>.json.gz   private: {id, source, native, freq, obs [[day, value]], ok, check, at}
  data/direct-late.json                  readings a publisher has and FRED does not yet (aws/shared/direct_stand_in.py)
  data/direct-sources.json               the list: every series, its publisher, the last day on both sides, the comparison,
                                         and the series that have no free direct source with their owner
  data/warm/direct/_state.json           which file was read when (a file that did not change is not read again)

A series that no longer matches FRED is kept and shown but never stands in.  It starts nothing and logs no signal."""
import gzip
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import boto3

import ds_core as C
import ds_read as R
from managed_secret import managed_secret

ENGINE, VERSION = "justhodl-direct-sources", "1.1.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT, OUT, LATE = "data/warm/direct/", "data/direct-sources.json", "data/direct-late.json"
STATE = ROOT + "_state.json"
UA = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl data reader)", "Accept": "*/*"}
FRED = "https://api.stlouisfed.org/fred/series/observations?"
BUDGET_S, CHECKS, GAP_S, RECHECK_D = 780, 420, 0.55, 14
s3 = boto3.client("s3", region_name="us-east-1")


def now():
    return datetime.now(timezone.utc)


def load(key, default=None):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except s3.exceptions.NoSuchKey:
        return default


def put(key, doc, public=False):
    b = json.dumps(doc, separators=(",", ":")).encode()
    if key.endswith(".gz"):
        s3.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(b, mtime=0), ContentType="application/gzip")
    else:
        s3.put_object(Bucket=BUCKET, Key=key, Body=b, ContentType="application/json", CacheControl="public, max-age=300" if public else "no-cache")


# ------------------------------------------------------------------ one publisher file
class Same(Exception):
    """the file has not changed since it was last read."""


def ask(url, data=None, headers=None, timeout=120):
    return urllib.request.urlopen(urllib.request.Request(url, headers=dict(UA, **(headers or {})), data=data), timeout=timeout)


def dated(s):
    t = now()
    return s.replace("{year}", str(t.year)).replace("{year-6}", str(t.year - 6)).replace("{ym}", t.strftime("%Y%m")).replace("{today}", t.strftime("%Y-%m-%d"))


def download(k, f, seen, tmp):
    """-> (path, mark). mark tells a changed file from the same one: the publisher's own stamp, else the content's."""
    if f["kind"] == "lib":
        h = s3.head_object(Bucket=BUCKET, Key=f["url"])
        if h["ETag"] == seen:
            raise Same()
        s3.download_file(BUCKET, f["url"], tmp)
        return tmp, h["ETag"]
    url, form = dated(f["url"]), urllib.parse.urlencode({a: dated(b) for a, b in f["form"].items()}).encode() if f.get("form") else None
    last = None
    for i in range(3):
        try:
            with ask(url, form) as r, open(tmp, "wb") as out:
                stamp = r.headers.get("Last-Modified") if f.get("stamp", True) else None
                if stamp and stamp == seen:
                    raise Same()
                while True:
                    b = r.read(1 << 20)
                    if not b:
                        break
                    out.write(b)
            break
        except Same:
            raise
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as e:
            last = e
            if getattr(e, "code", 0) in (400, 401, 403, 404):
                raise
            time.sleep(4 * (i + 1))
    else:
        raise last
    if not stamp:
        with open(tmp, "rb") as fh:
            head = fh.read(2)
        if head == b"PK":
            stamp = C.digest([[i.filename, i.CRC] for i in zipfile.ZipFile(tmp).infolist() if i.filename.lower().endswith((".xml", ".csv"))])
        else:
            import hashlib
            stamp = hashlib.sha256(open(tmp, "rb").read()).hexdigest()[:20]
        if stamp == seen:
            raise Same()
    return tmp, stamp


def parse(f, path, wanted):
    kind = f["kind"]
    if kind == "bea":
        return R.bea(open(path, encoding="latin-1"), wanted)
    if kind == "bls":
        return R.bls(open(path, encoding="latin-1"), wanted)
    raw = open(path, "rb").read()
    if kind == "frb":
        return R.frb(raw, wanted)
    if kind == "census":
        return R.census(raw, wanted)
    if kind == "lib":
        d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        return ((i, [o for o in d[i]["o"] if o[1] is not None]) for i in wanted if i in d)
    return R.READERS[kind](raw, wanted=wanted, **f.get("kw", {}))


def read_files(m, st, t0, force=(), log=print):
    """{fred id: obs} for every series of every file that changed; the state notes each file."""
    by = {}
    for sid, x in m["series"].items():
        by.setdefault(x["f"], {}).setdefault(x["s"], []).append(sid)
    got, files = {}, st.setdefault("files", {})
    order = sorted(by, key=lambda k: (files.get(k, {}).get("at", ""), k))
    for k in order:
        if time.time() - t0 > BUDGET_S * 0.62:
            log("out of time before %s" % k)
            break
        f, seen = m["files"][k], {} if k in force or "all" in force else files.get(k) or {}
        tmp = "/tmp/ds_%s" % k.replace(":", "_").replace("/", "_").replace("#", "_")
        want, t1 = by[k], time.time()
        sig = C.digest(sorted(want))                                     # a longer list for the same file is a reason to read it again
        if f.get("every") and seen.get("want") == sig and not seen.get("error") and seen.get("read", "") > (now() - timedelta(days=f["every"] - 0.5)).isoformat():
            continue                                                     # a quarterly release needs no daily look
        try:
            path, mark = download(k, f, seen.get("mark") if seen.get("want") == sig and not f.get("always") else None, tmp)
            n, old = 0, {}
            for more in f.get("first") or [] if seen.get("want") != sig else []:      # earlier years come in files of their own, read once
                g = dict(f, url=more.get("url", f["url"]), form=dict(f.get("form") or {}, **more.get("form", {})) or None)
                for native, obs in parse(f, download(k, g, None, tmp + "_old")[0], set(want)):
                    old[native] = C.join(old.get(native, []), obs)
                os.remove(tmp + "_old")
            for native, obs in parse(f, path, set(want)):
                obs = C.join(old[native], obs) if native in old else obs
                for sid in want.get(native, ()):
                    x = m["series"][sid]
                    got[sid] = [o for o in C.scaled(obs, x.get("k", 0)) if o[0] >= x.get("since", "")]
                    n += 1
            if not n:
                raise ValueError("none of the %d series is in the file" % len(want))
            files[k] = {"mark": mark, "want": sig, "at": now().isoformat(timespec="seconds"), "read": now().isoformat(timespec="seconds"), "changed": now().isoformat(timespec="seconds"), "n": n}
            log("%s: %d of %d series, %.0f s" % (k, n, len(want), time.time() - t1))
        except Same:
            files[k] = dict(files[k], at=now().isoformat(timespec="seconds"), read=now().isoformat(timespec="seconds"), error=None)
        except Exception as e:  # noqa: BLE001 - one publisher that does not answer never stops the others
            files[k] = dict(files.get(k) or {}, at=now().isoformat(timespec="seconds"), error="%s %s" % (type(e).__name__, str(e)[:120]))
            log("%s: %s %s" % (k, type(e).__name__, str(e)[:120]))
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)
    return got


# ------------------------------------------------------------------ the bank
def stored(sid):
    return load(ROOT + "s/%s.json.gz" % sid)


def work_out(m, got, log=print):
    """the series FRED works out itself, whenever one of their parts changed."""
    memo = {}

    def part(p):
        if p not in memo:
            memo[p] = got.get(p) or (stored(p) or {}).get("obs") or []
        return memo[p]
    for _ in (0, 1):                                                     # a few are worked out from another worked-out one
        for sid, x in m["calc"].items():
            if any(p in got for p in x["of"]):
                parts = [part(p) for p in x["of"]]
                if all(parts):
                    try:
                        got[sid] = C.CALC[x["fn"]](parts, **x.get("kw", {}))
                        memo[sid] = got[sid]
                    except Exception as e:  # noqa: BLE001
                        log("%s: %s %s" % (sid, type(e).__name__, str(e)[:80]))


def fred_tail(sid, key, n=40):
    q = urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json", "sort_order": "desc", "limit": n})
    for i in range(3):
        try:
            with ask(FRED + q, timeout=30) as r:
                d = json.loads(r.read())
            return sorted([o["date"], float(o["value"])] for o in d["observations"] if o["value"] not in (".", ""))
        except urllib.error.HTTPError as e:
            if e.code == 400:
                return []
            time.sleep(6 * (i + 1))
        except Exception:  # noqa: BLE001
            time.sleep(3)
    return None


def lambda_handler(event=None, context=None):
    t0, event = time.time(), event or {}
    m = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "ds_map.json")))
    st = load(STATE, {}) or {}
    rows = st.setdefault("series", {})
    notes = []

    def log(s):
        notes.append(s)
        print(s)
    got = read_files(m, st, t0, set(event.get("force") or ()), log)
    work_out(m, got, log)
    allm = dict(m["series"], **m["calc"])
    today, changed, docs = now().date().isoformat(), [], {}
    for sid, obs in got.items():
        x, h = allm[sid], C.digest(obs)
        if len(obs) < 2 or (rows.get(sid, {}).get("n", 0) > 20 and len(obs) < 0.6 * rows[sid]["n"] and not x.get("join")):
            log("%s: %d readings, had %s: the stored ones stay" % (sid, len(obs), rows.get(sid, {}).get("n")))
            continue
        if x.get("join"):                                                # a publisher that serves only recent years: earlier ones are kept
            obs = C.join((stored(sid) or {}).get("obs") or [], obs)
            h = C.digest(obs)
        if rows.get(sid, {}).get("h") != h or event.get("rewrite"):
            changed.append(sid)
            docs[sid] = obs
            rows[sid] = dict(rows.get(sid) or {}, h=h, n=len(obs), first=obs[0][0], last=obs[-1][0], v=obs[-1][1], changed=today)
    log("%d series read, %d changed" % (len(got), len(changed)))

    # ---------------------------------------------------------------- beside FRED
    key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    old = (now() - timedelta(days=RECHECK_D)).date().isoformat()
    due = changed + sorted((s for s in rows if s in allm and s not in docs and (rows[s].get("late") or not rows[s].get("ok") or rows[s].get("checked", "") < old)), key=lambda s: rows[s].get("checked", ""))
    n = silent = 0
    for sid in due:
        if n >= int(event.get("checks") or CHECKS) or time.time() - t0 > BUDGET_S - 60 or silent >= 8 or not key:
            break
        t1, f = time.time(), fred_tail(sid, key)
        n += 1
        if f is None:
            silent += 1
        elif f:
            silent = 0
            obs = docs.get(sid) or (stored(sid) or {}).get("obs") or []
            c = C.compare(f, obs, allm[sid].get("soft", 0))
            was = rows[sid].get("ok")
            rows[sid].update(ok=c["ok"], shared=c["n"], off=c["off"], off_days=c["off_days"], fred_last=c["fred_last"], fred_v=f[-1][1], checked=today)
            rows[sid]["late"] = C.late_rows(obs, c["fred_last"]) if c["ok"] and not allm[sid].get("no_late") else []
            if was != c["ok"]:
                docs.setdefault(sid, obs)
                if was is not None:
                    log("%s: %s FRED now (%d of %d days differ)" % (sid, "matches" if c["ok"] else "differs from", c["off"], c["n"]))
        time.sleep(max(0, GAP_S - (time.time() - t1)))
    if silent >= 8:
        log("FRED did not answer %d times in a row: the last comparison stands" % silent)

    def write(sid):
        x, r = allm[sid], rows[sid]
        put(ROOT + "s/%s.json.gz" % sid, {"id": sid, "source": x["p"], "native": x.get("s") or "worked out from " + ", ".join(x["of"]), "freq": C.freq(docs[sid]), "ok": bool(r.get("ok")), **({"short": x["short"]} if x.get("short") else {}),
                                          "check": {k: r.get(k) for k in ("shared", "off", "fred_last", "checked")}, "at": now().isoformat(timespec="seconds"), "obs": docs[sid]})
    with ThreadPoolExecutor(12) as ex:
        list(ex.map(write, docs))
    put(LATE, {"engine": ENGINE, "generated_at": now().isoformat(timespec="seconds"), "note": "Readings the publisher has and FRED does not have yet. after = FRED's last day.",
               "series": {s: {"after": r["fred_last"], "rows": r["late"], "source": allm[s]["p"]} for s, r in sorted(rows.items()) if s in allm and r.get("ok") and r.get("late")}}, public=True)
    st["at"] = now().isoformat(timespec="seconds")
    put(STATE, st)
    ok = [s for s in rows if s in allm and rows[s].get("ok")]
    table = [{"id": s, "name": x.get("n"), "source": x["p"], "native": x.get("s") or "worked out from " + ", ".join(x["of"]), "first": r.get("first"), "last": r.get("last"), "value": r.get("v"),
              "fred_last": r.get("fred_last"), "fred_value": r.get("fred_v"), "same": r.get("ok"), "shared": r.get("shared"), "off": r.get("off"), "checked": r.get("checked"), "note": x.get("x"), "used": x.get("u", 0)}
             for s, x in allm.items() for r in [rows.get(s) or {}]]
    table.sort(key=lambda r: (-r["used"], r["id"]))
    put(OUT, {"engine": ENGINE, "version": VERSION, "generated_at": now().isoformat(timespec="seconds"), "as_of": today,
              "counts": {"series": len(allm), "same_as_fred": len(ok), "ahead_of_fred": sum(1 for s in ok if rows[s].get("late")), "read_today": len(got), "changed_today": len(changed), "compared_today": n,
                         "publishers": len({x["p"] for x in allm.values()}), "no_free_source": sum(len(g["ids"]) for g in m["none"])},
              "files": {k: {"at": v.get("at"), "changed": v.get("changed"), "error": v.get("error"), "series": v.get("n")} for k, v in st["files"].items() if k in m["files"]},
              "series": table, "no_free_direct_source": m["none"], "notes": notes[-60:]}, public=True)
    res = {"ok": True, "series": len(allm), "same": len(ok), "read": len(got), "changed": len(changed), "compared": n, "failed_files": sorted(k for k, v in st["files"].items() if v.get("error")), "seconds": round(time.time() - t0, 1)}
    print(json.dumps(res))
    return res
