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

A series the publisher has revised since (rev in ds_map.json) is judged by its line, not by equal numbers; when FRED's copy of it
has stopped, the publisher's whole history takes its place ("whole" in both files), never glued to FRED's.
A series that no longer matches FRED is kept and shown but never stands in.  It starts nothing and logs no signal."""
import gzip
import json
import os
import re
import signal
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

ENGINE, VERSION = "justhodl-direct-sources", "1.3.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT, OUT, LATE = "data/warm/direct/", "data/direct-sources.json", "data/direct-late.json"
STATE = ROOT + "_state.json"
UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)", "Accept": "*/*"}
FRED = "https://api.stlouisfed.org/fred/series/observations?"
BUDGET_S, CHECKS, GAP_S, RECHECK_D, FILE_S = 780, 420, 0.55, 14, 150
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
class Slow(Exception):
    """one file took longer than its share of the run."""


def too_slow(*_):
    raise Slow("took longer than %d s, left for the next run" % FILE_S)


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
    if f["kind"] == "eia_api":
        key, rows, off = managed_secret(("EIA_API_KEY",), ("/justhodl/eia/api-key",)), [], 0
        q = [("api_key", key), ("frequency", f["fq"]), ("data[0]", "value"), ("sort[0][column]", "period"), ("sort[0][direction]", "asc"), ("length", 5000)] + [("facets[series][]", s) for s in f["ids"]]
        while True:
            with ask(f["url"] + "?" + urllib.parse.urlencode(q + [("offset", off)]), headers={"User-Agent": "research-data-reader/1.0", "Accept": "application/json"}) as r:
                d = json.loads(r.read())["response"]
            rows += [{a: o.get(a) for a in ("series", "period", "value")} for o in d["data"]]
            off += 5000
            if off >= int(d.get("total") or 0) or not d["data"]:
                break
            time.sleep(0.4)
        mark = C.digest(rows)
        if mark == seen:
            raise Same()
        with open(tmp, "w") as out:
            json.dump(rows, out)
        return tmp, mark
    if f["kind"] == "bea_api":                                           # the balance of payments and the investment position
        key = managed_secret(("BEA_API_KEY",), ("/justhodl/bea-api-key",))
        q = dict(f["ask"], method="GetData", ResultFormat="JSON", Year="ALL", UserID=key)
        for i in range(4):                                               # this service answers 503 now and then
            try:
                with ask("https://apps.bea.gov/api/data?" + urllib.parse.urlencode(q)) as r:
                    d = json.loads(r.read())["BEAAPI"]["Results"]
                rows = [{a: o.get(a) for a in ("TimeSeriesId", "TimePeriod", "DataValue")} for o in (d[0] if isinstance(d, list) else d)["Data"]]
                break
            except Exception as e:  # noqa: BLE001
                if i == 3:
                    raise ValueError(("%s %s" % (type(e).__name__, e)).replace(key or "\0", "[key]")[:110]) from None
                time.sleep(5 * (i + 1))
        mark = C.digest(rows)
        if mark == seen:
            raise Same()
        with open(tmp, "w") as out:
            json.dump(rows, out)
        return tmp, mark
    if f["kind"] == "dol_api":                                           # one row a week since 1967: one question a day
        key = managed_secret((), (f["secret"],)).strip()              # pasted by hand: a line break around it is no part of it
        q = {"limit": 10000, "offset": 0, "sort": "asc", "sort_by": "rptdate", "X-API-KEY": key}
        try:
            with ask(f["url"] + "?" + urllib.parse.urlencode(q)) as r:
                rows = json.loads(r.read())["data"]
        except Exception as e:  # noqa: BLE001 - the key stands in the address: it must never reach a note
            raise ValueError(("%s %s" % (type(e).__name__, e)).replace(urllib.parse.quote_plus(key) or "\0", "[key]").replace(key or "\0", "[key]")[:110]) from None
        mark = C.digest(rows)
        if mark == seen:
            raise Same()
        with open(tmp, "w") as out:
            json.dump(rows, out)
        return tmp, mark
    if f.get("find"):                                                    # the file's address changes with every release: its page links to it
        page = f["url"]
        with ask(page) as r:
            g = re.search(f["find"], r.read().decode("utf-8", "replace"))
        if not g:
            raise ValueError("the page no longer links to its file")
        f = dict(f, url=urllib.parse.urljoin(page, g.group(1)))
        if urllib.parse.urlparse(f["url"]).hostname != urllib.parse.urlparse(page).hostname:
            raise ValueError("the page links to another site")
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
        if m["files"][x["f"]].get("bank"):                               # BLS: read_bls
            continue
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
        signal.signal(signal.SIGALRM, too_slow)
        signal.alarm(FILE_S)                                             # one slow file must never cost the whole day's run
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
            signal.alarm(0)
            if os.path.exists(tmp):
                os.remove(tmp)
    return got


BLS_API, BLS_YEARS = "https://api.bls.gov/publicAPI/v2/timeseries/data/", 20


def bls_answers(ids, key, log=print):
    """BLS's own data service: 50 series and 20 years a question. -> ({id: obs}, first refusal)"""
    out, bad, y = {}, None, now().year
    for i in range(0, len(ids), 50):
        body = {"seriesid": ids[i:i + 50], "startyear": str(y - BLS_YEARS + 1), "endyear": str(y), **({"registrationkey": key} if key else {})}
        for turn in (0, 1):
            try:
                with ask(BLS_API, json.dumps(body).encode(), {"Content-Type": "application/json"}) as r:
                    d = json.loads(r.read())
                if d.get("status") != "REQUEST_SUCCEEDED":
                    raise ValueError(" ".join(d.get("message") or [str(d.get("status"))])[:110])
                for s in (d.get("Results") or {}).get("series") or []:
                    o = [[R.period(x["year"], x["period"]), R.num(x["value"])] for x in s.get("data") or []]
                    if o:
                        out[s["seriesID"]] = sorted(x for x in o if x[0] and x[1] is not None)
                break
            except Exception as e:  # noqa: BLE001
                err = ("%s %s" % (type(e).__name__, str(e)[:120])).replace(key or "\0", "[key]")
                time.sleep(2)
        else:
            bad = bad or err
            log("bls: %s" % err)
            if "threshold" in err or "Forbidden" in err:                  # the day's questions are used up, or the door is closed: don't press on
                break
        time.sleep(0.5)
    return out, bad


def read_bls(m, st, log=print):
    """{fred id: obs}: the last 20 years from BLS's data service every day, earlier years once from the mirror of its files."""
    want = {sid: x for sid, x in m["series"].items() if m["files"][x["f"]].get("bank")}
    if not want:
        return {}
    seen, files, got, at = st.setdefault("bls", {}), st.setdefault("files", {}), {}, now().isoformat(timespec="seconds")
    new, bad = bls_answers(sorted({x["s"] for x in want.values()}), managed_secret(("BLS_API_KEY",), ("/justhodl/bls-api-key", "/justhodl/bls/api-key")), log)
    base = {}
    for k in sorted({x["f"] for sid, x in want.items() if sid not in seen}):   # a series seen for the first time: its whole past
        tmp, ids = "/tmp/ds_bls", {x["s"] for sid, x in want.items() if x["f"] == k and sid not in seen}
        try:
            s3.download_file(BUCKET, m["files"][k]["url"], tmp)
            with open(tmp, encoding="latin-1") as fh:
                base.update(R.bls(fh, ids))
        except Exception as e:  # noqa: BLE001
            log("%s: %s %s" % (k, type(e).__name__, str(e)[:100]))
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)
    n = {}
    for sid, x in want.items():
        o = [r for r in new.get(x["s"], []) if r[0] >= x.get("since", "")]
        first = [r for r in base.get(x["s"], []) if r[0] >= x.get("since", "")]
        if not o and not first or not first and sid not in seen and not stored(sid):      # never 20 years passed off as the whole past
            continue
        n[x["f"]] = n.get(x["f"], 0) + 1
        h = C.digest(o)
        if first or seen.get(sid) != h:
            old = C.scaled(first, x.get("k", 0)) if first else (stored(sid) or {}).get("obs") or []
            got[sid] = C.join(old, C.scaled(o, x.get("k", 0)))
            if first or sid in seen:
                seen[sid] = h
    for k in {x["f"] for x in want.values()}:
        files[k] = dict(files.get(k) or {}, at=at, **({"read": at, "n": n[k]} if n.get(k) else {}), error=bad)
    log("bls: %d of %d series answered, %d changed" % (len(new), len({x["s"] for x in want.values()}), len(got)))
    return got


# ------------------------------------------------------------------ the bank
def stored(sid):
    return load(ROOT + "s/%s.json.gz" % sid)


def work_out(m, got, log=print, rows=None):
    """the series FRED works out itself, whenever one of their parts changed, or when it was never worked out before."""
    memo = {}

    def part(p):
        if p not in memo:
            memo[p] = got.get(p) or (stored(p) or {}).get("obs") or []
        return memo[p]
    for _ in (0, 1):                                                     # a few are worked out from another worked-out one
        for sid, x in m["calc"].items():
            if any(p in got for p in x["of"]) or rows is not None and sid not in rows:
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


def with_keys(m, secret=managed_secret):
    """publishers that answer only with a key of the owner's join the list on the first run that finds the key; until then
    their numbers stay with FRED and the list says why."""
    for w in m.get("waiting") or []:
        if secret((), (w["secret"],)):
            m["files"].update(w["files"])
            m["series"].update(w["series"])
            m["refused"] = [g for g in ({**g, "ids": [i for i in g["ids"] if i not in w["series"]]} for g in m.get("refused") or []) if g["ids"]]
    return m


def look(m):
    """does the service of each publisher in waiting answer this engine at all?  Asks its public catalog, which needs no key."""
    out = []
    for w in m.get("waiting") or []:
        d = {"owner": w["owner"], "key_saved": bool(managed_secret((), (w["secret"],)))}
        try:
            with ask(w["catalog"], headers={"Accept": "application/json"}, timeout=40) as r:
                d.update(status=r.status, updated_at=json.loads(r.read())["dataset"].get("updated_at"))
        except Exception as e:  # noqa: BLE001
            d.update(status=getattr(e, "code", None), error="%s %s" % (type(e).__name__, str(e)[:100]))
        out.append(d)
    return {"ok": True, "look": out}


def lambda_handler(event=None, context=None):
    t0, event = time.time(), event or {}
    m = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "ds_map.json")))
    if event.get("look") == "release":                                   # one polite question: does the Department's weekly release answer this engine?
        try:
            with ask(m["files"].get("dol_release", {}).get("url") or "https://www.dol.gov/ui/data.pdf", timeout=60) as r:
                b = r.read(8 << 20)
                s3.put_object(Bucket=BUCKET, Key=ROOT + "_release.pdf", Body=b, ContentType="application/pdf")
                return {"ok": True, "status": r.status, "bytes": len(b), "type": r.headers.get("Content-Type"), "changed": r.headers.get("Last-Modified")}
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "status": getattr(e, "code", None), "error": "%s %s" % (type(e).__name__, str(e)[:100])}
    if event.get("look"):
        return look(m)
    m = with_keys(m)
    st = load(STATE, {}) or {}
    rows = st.setdefault("series", {})
    notes = []

    def log(s):
        notes.append(s)
        print(s)
    got = read_bls(m, st, log)
    got.update(read_files(m, st, t0, set(event.get("force") or ()), log))
    work_out(m, got, log, rows)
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
    changed.sort(key=lambda s: -allm[s].get("u", 0))
    mute = {k for k, v in st["files"].items() if v.get("error")}           # their numbers may be falling behind
    due = changed + sorted((s for s in rows if s in allm and s not in docs and (allm[s].get("f") in mute or rows[s].get("late") or not rows[s].get("ok") or rows[s].get("checked", "") < old)), key=lambda s: rows[s].get("checked", ""))
    n = silent = 0
    for sid in due:
        if n >= int(event.get("checks") or CHECKS) or time.time() - t0 > BUDGET_S - 60 or silent >= 8 or not key:
            break
        rev = allm[sid].get("rev")
        t1, f = time.time(), fred_tail(sid, key, 240 if rev else 40)
        n += 1
        if f is None:
            silent += 1
        elif f:
            silent = 0
            obs = docs.get(sid) or (stored(sid) or {}).get("obs") or []
            c = C.carried_on(f, obs) if rev else C.compare(f, obs, allm[sid].get("soft", 0))
            was, whole = rows[sid].get("ok"), rows[sid].get("whole")
            rows[sid].update(ok=c["ok"], shared=c["n"], off=c["off"], off_days=c["off_days"], fred_last=c["fred_last"], fred_v=f[-1][1], checked=today, whole=bool(c.get("whole")))
            rows[sid]["late"] = C.late_rows(obs, c["fred_last"]) if c["ok"] and not c.get("whole") and c.get("step", 0) <= 0.1 and not allm[sid].get("no_late") else []
            if was != c["ok"] or bool(whole) != bool(c.get("whole")):
                docs.setdefault(sid, obs)
                if was is not None and was != c["ok"]:
                    log("%s: %s FRED now (%d of %d days differ)" % (sid, "matches" if c["ok"] else "differs from", c["off"], c["n"]))
        time.sleep(max(0, GAP_S - (time.time() - t1)))
    if silent >= 8:
        log("FRED did not answer %d times in a row: the last comparison stands" % silent)

    def write(sid):
        x, r = allm[sid], rows[sid]
        put(ROOT + "s/%s.json.gz" % sid, {"id": sid, "source": x["p"], "native": x.get("s") or "worked out from " + ", ".join(x["of"]), "freq": C.freq(docs[sid]), "ok": bool(r.get("ok")), **({"short": x["short"]} if x.get("short") else {}), **({"rev": 1} if x.get("rev") else {}), **({"whole": 1} if r.get("ok") and r.get("whole") else {}),
                                          "check": {k: r.get(k) for k in ("shared", "off", "fred_last", "checked")}, "at": now().isoformat(timespec="seconds"), "obs": docs[sid]})
    with ThreadPoolExecutor(12) as ex:
        list(ex.map(write, docs))
    for sid in [s for s in rows if s not in allm]:                          # taken off the list: its last copy must never stand in again
        d = stored(sid)
        if d and d.get("ok"):
            put(ROOT + "s/%s.json.gz" % sid, dict(d, ok=False, retired=today))
        rows.pop(sid)
    put(LATE, {"engine": ENGINE, "generated_at": now().isoformat(timespec="seconds"), "note": "Readings the publisher has and FRED does not have yet. after = FRED's last day. whole = FRED's copy has stopped: read the publisher's own history instead.",
               "series": {s: {"after": r["fred_last"], "rows": r["late"], "source": allm[s]["p"], **({"whole": 1} if r.get("whole") else {})}
                          for s, r in sorted(rows.items()) if s in allm and r.get("ok") and (r.get("late") or r.get("whole"))}}, public=True)
    st["files"] = {k: v for k, v in st["files"].items() if k in m["files"]}
    st["at"] = now().isoformat(timespec="seconds")
    put(STATE, st)
    ok = [s for s in rows if s in allm and rows[s].get("ok")]
    table = [{"id": s, "name": x.get("n"), "source": x["p"], "native": x.get("s") or "worked out from " + ", ".join(x["of"]), "first": r.get("first"), "last": r.get("last"), "value": r.get("v"),
              "fred_last": r.get("fred_last"), "fred_value": r.get("fred_v"), "same": r.get("ok") if not x.get("rev") else False, **({"goes_on": bool(r.get("ok")), "stopped_on_fred": bool(r.get("whole"))} if x.get("rev") else {}), "shared": r.get("shared"), "off": r.get("off"), "checked": r.get("checked"), "note": x.get("x"), "used": x.get("u", 0)}
             for s, x in allm.items() for r in [rows.get(s) or {}]]
    table.sort(key=lambda r: (-r["used"], r["id"]))
    put(OUT, {"engine": ENGINE, "version": VERSION, "generated_at": now().isoformat(timespec="seconds"), "as_of": today,
              "counts": {"series": len(allm), "same_as_fred": sum(1 for s in ok if not allm[s].get("rev")), "revised_since": sum(1 for s in ok if allm[s].get("rev")), "stopped_on_fred": sum(1 for s in ok if rows[s].get("whole")), "ahead_of_fred": sum(1 for s in ok if rows[s].get("late")), "read_today": len(got), "changed_today": len(changed), "compared_today": n,
                         "publishers": len({x["p"] for x in allm.values()}), "no_free_source": sum(len(g["ids"]) for g in m["none"])},
              "files": {k: {"at": v.get("at"), "changed": v.get("changed"), "error": v.get("error"), "series": v.get("n")} for k, v in st["files"].items() if k in m["files"]},
              "series": table, "no_free_direct_source": m["none"], "refused_by_the_publisher": m.get("refused") or [], "notes": notes[-60:]}, public=True)
    res = {"ok": True, "series": len(allm), "same": len(ok), "read": len(got), "changed": len(changed), "compared": n, "failed_files": sorted(k for k, v in st["files"].items() if v.get("error")), "seconds": round(time.time() - t0, 1)}
    print(json.dumps(res))
    return res
