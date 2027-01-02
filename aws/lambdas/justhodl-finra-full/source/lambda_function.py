"""justhodl-finra-full v1.0.0 -- COMPLETE FINRA Query API warehouse.

Khalid: every FINRA metric, full history since inception, on the
board. api.finra.org doctrine:

  AUTH      OAuth2 client-credentials (FINRA_CLIENT_ID/SECRET env,
            injected by ops from wherever the fleet holds them --
            never committed); token cached ~50min. A plain
            FINRA_API_KEY env, if that is what exists, rides as a
            fallback header.
  DISCOVER  /metadata/group/{g} for the known public groups ->
            every datasetName; probe-validated (1-row data call)
            before joining the universe; invalid named
  DRAIN     per dataset: /data/group/{g}/name/{n} paginated
            limit=5000&offset=k, JSON records spooled to /tmp as
            JSONL then gz-uploaded verbatim-rows at
            data/warm/finra-full/src/{g}__{n}.jsonl.gz
            (RAM-safe; full history = walk offsets to exhaustion)
  REFRESH   daily re-pull per dataset when its newest row moved
            (cheap 1-row probe ordered desc by best date field);
            weekly force redrain
  CHAIN     MIDAS self-chain; save-first; 3-strike named failures
"""
import gzip
import json
import os
import time
import urllib.error
import urllib.request
from base64 import b64encode
from datetime import datetime, timezone

import boto3
import chain_guard  # ops 5260 — bounded-lineage self-chaining (aws/shared)

ENGINE_VERSION = "justhodl-finra-full v1.1.0 keyless-resume"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
CID = os.environ.get("FINRA_CLIENT_ID", "")
CSEC = os.environ.get("FINRA_CLIENT_SECRET", "")
APIKEY = os.environ.get("FINRA_API_KEY", "")
TOKEN_URL = ("https://ews.fip.finra.org/fip/rest/ews/oauth2/"
             "access_token?grant_type=client_credentials")
API = "https://api.finra.org"
GROUPS = ["otcMarket", "fixedIncomeMarket"]
# v1.0.2: /metadata is AUTH-LOCKED on the public tier while /data
# answers keyless -- when metadata refuses, fall back to these
# known public dataset names, each still probe-validated via a
# 1-row /data call (wrong names fail named).
SEED_DATASETS = {
    "otcMarket": [
        "weeklySummary", "monthlySummary", "blocksSummary",
        "otcBlocksSummary", "consolidatedShortInterest",
        "regShoDaily", "weeklyDownloadDetails",
        "monthlyDownloadDetails", "atsIssueData",
        "otcIssueData"],
    "fixedIncomeMarket": [
        "treasuryWeeklyAggregates", "treasuryMonthlyAggregates",
        "corporatesAndAgenciesCappedVolume",
        "corporateMarketSentiment", "agencyMarketSentiment",
        "corporate144AMarketSentiment",
        "treasuryDailyAggregates", "securitizedProductsCapped",
        "corporateMarketBreadth"],
}
ROOT = "data/warm/finra-full/"
STATE_KEY = ROOT + "_state/state.json"
MANIFEST_KEY = ROOT + "manifest.json"
UA = {"User-Agent": "JustHodl-Research/1.1 (personal, non-commercial)"}
BUDGET_S = int(os.environ.get("FIN_BUDGET_S", "660"))
PAGE = 5000
SPACING = 0.3
CHAIN_DEPTH_MAX = 40

s3 = boto3.client("s3", region_name="us-east-1")
_t0 = time.time()
_tok = {"v": "", "exp": 0}


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _j(key, default=None):
    try:
        return json.loads(
            s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception:
        return default


def _put_json(key, obj):
    s3.put_object(Bucket=BUCKET, Key=key,
                  Body=json.dumps(obj, indent=1).encode(),
                  ContentType="application/json")


def token():
    # v1.1.0: OAuth only when BOTH client id and secret exist. Since late August the function carried a client id with no
    # secret, so every call first asked the token endpoint with an empty secret and failed with HTTP 400 before reaching
    # the data; FINRA's public datasets answer without a token (ops 7668: 200 on every otcMarket dataset, keyless).
    if not (CID and CSEC):
        return None
    if _tok["v"] and time.time() < _tok["exp"]:
        return _tok["v"]
    if _tok.get("failed_at") and time.time() - _tok["failed_at"] < 3600:
        return None
    try:
        req = urllib.request.Request(
            TOKEN_URL, method="POST",
            headers={"Authorization": "Basic " + b64encode(
                ("%s:%s" % (CID, CSEC)).encode()).decode(),
                **UA})
        with urllib.request.urlopen(req, timeout=45) as r:
            js = json.loads(r.read(20_000))
    except Exception:
        _tok["failed_at"] = time.time()      # a refused token falls back to the keyless public tier
        return None
    _tok["v"] = js.get("access_token") or ""
    _tok["exp"] = time.time() + 50 * 60
    return _tok["v"]


def call(path, timeout=120, cap=40_000_000, accept="application/json"):
    # v1.0.4: FINRA's edge 400s the custom UA (runner's bare
    # Accept-only probe returned 200; engine's UA'd calls returned
    # 400 across metadata AND all 19 seeds). Ship the PROVEN
    # request shape: Accept only, default urllib UA.
    h = {"Accept": accept}
    t = token()
    if t:
        h["Authorization"] = "Bearer " + t
    elif APIKEY:
        h["X-API-KEY"] = APIKEY
    req = urllib.request.Request(API + path, headers=h)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read(cap)


def discover(state):
    uni, invalid = dict(state.get("universe") or {}), \
        dict(state.get("invalid") or {})
    for g in GROUPS:
        names = []
        try:
            raw = call("/metadata/group/%s" % g, cap=4_000_000)
            js = json.loads(raw)
            items = js if isinstance(js, list) else \
                js.get("datasets") or js.get("data") or []
            for it in items:
                nm = it.get("datasetName") or it.get("name") \
                    if isinstance(it, dict) else it
                if nm:
                    names.append(nm)
            # v1.0.5: metadata IS the catalog -- trust its names
            # directly (per-name probing of a big catalog blew the
            # Lambda budget and died before any state write).
            # Invalid names surface naturally at drain time.
            for nm in names:
                if nm:
                    uni.setdefault("%s__%s" % (g, nm),
                                   {"group": g, "name": nm})
            state["failures"].pop("_meta_" + g, None)
            continue
        except Exception as e:
            state["failures"]["_meta_" + g] = \
                ("metadata refused (%s) -> seed fallback"
                 % str(e)[:60])
            names = list(SEED_DATASETS.get(g) or [])
        for nm in names:
            if time.time() - _t0 > BUDGET_S - 90:
                break
            if not nm:
                continue
            key = "%s__%s" % (g, nm)
            if key in uni or key in invalid:
                continue
            try:
                call("/data/group/%s/name/%s?limit=2" % (g, nm),
                     cap=200_000)
                uni[key] = {"group": g, "name": nm}
            except urllib.error.HTTPError as e:
                invalid[key] = "HTTP %s" % e.code
            except Exception as e:
                invalid[key] = str(e)[:60]
            time.sleep(SPACING)
    state["universe"], state["invalid"] = uni, invalid
    q = state.setdefault("queue", [])
    queued = {x[0] for x in q}
    for k in sorted(uni):
        if k not in state.get("have", {}) and k not in queued:
            q.append([k, 0])
    state["last_discover"] = {"at": _now(), "n": len(uni)}
    return len(uni)


def _concat_parts(parts, dest_key, tmp):
    """Gzip members joined end to end are one valid gzip file: fetch each part in order and upload the whole."""
    with open(tmp, "wb") as out:
        for pk in parts:
            body = s3.get_object(Bucket=BUCKET, Key=pk)["Body"]
            for chunk in iter(lambda: body.read(8 << 20), b""):
                out.write(chunk)
    s3.upload_file(tmp, BUCKET, dest_key, ExtraArgs={"ContentType": "application/gzip"})
    nb = os.path.getsize(tmp)
    os.remove(tmp)
    for pk in parts:
        try:
            s3.delete_object(Bucket=BUCKET, Key=pk)
        except Exception:
            pass
    return nb


def drain_one(state, key):
    """v1.1.0: resumable. A dataset too big for one run (monthlySummary ~5.7M rows) is saved part by part under
    src/_parts/<key>/ and continued from its offset in the next run; the parts are joined into src/<key>.jsonl.gz
    when the last page arrives. Returns True when done (or given up), False to keep it queued."""
    g, nm = key.split("__", 1)
    tmp = "/tmp/finra.jsonl.gz"
    res = state.setdefault("resume", {}).get(key) or {"off": 0, "parts": [], "rows": 0}
    off, rows = int(res.get("off") or 0), 0
    finished = False
    try:
        with gzip.open(tmp, "wt", encoding="utf-8") as f:
            while True:
                raw = call("/data/group/%s/name/%s?limit=%d"
                           "&offset=%d" % (g, nm, PAGE, off))
                js = json.loads(raw)
                batch = js if isinstance(js, list) else \
                    js.get("data") or []
                for r_ in batch:
                    f.write(json.dumps(r_, separators=(",", ":"))
                            + "\n")
                rows += len(batch)
                off += len(batch)
                if len(batch) < PAGE:
                    finished = True
                    break
                if time.time() - _t0 > BUDGET_S - 70:
                    break
                time.sleep(SPACING)
        part = ROOT + "src/_parts/%s/%010d.jsonl.gz" % (key, int(res.get("off") or 0))
        if rows:
            s3.upload_file(tmp, BUCKET, part, ExtraArgs={"ContentType": "application/gzip"})
            res["parts"] = list(res.get("parts") or []) + [part]
        os.remove(tmp)
        res["off"], res["rows"] = off, int(res.get("rows") or 0) + rows
        res["at"] = _now()
        state["resume"][key] = res
        if not finished:
            return False
        total = res["rows"]
        nb = _concat_parts(res["parts"], ROOT + "src/%s.jsonl.gz" % key, tmp) if res["parts"] else 0
        state["resume"].pop(key, None)
        state["have"][key] = {"rows": total, "bytes": nb,
                              "at": _now(), "status": "fresh"}
        state["failures"].pop(key, None)
        return True
    except Exception as e:
        fl = state["failures"]
        tries = (fl.get(key) or {}).get("tries", 0) + 1
        fl[key] = {"err": str(e)[:100], "tries": tries, "at": _now()}
        try:
            os.remove(tmp)
        except Exception:
            pass
        return tries >= 3


def lambda_handler(event, ctx=None):
    chain_guard.begin(event)  # ops 5260: bounded lineage, parks at hop 12 (AWS drops at 16)
    global _t0, BUDGET_S
    _t0 = time.time()
    event = event or {}
    if event.get("budget_s"):
        BUDGET_S = int(event["budget_s"])   # sync-drive links
    # v1.0.1: keyless PUBLIC-tier mode allowed -- FINRA's public
    # datasets answer unauthenticated (rate-limited); creds, when
    # they arrive, upgrade the same engine in place.
    state = _j(STATE_KEY, None) or {
        "version": "1.0.0", "phase": "DISCOVER", "queue": [],
        "have": {}, "failures": {}, "universe": {}, "invalid": {}}
    if float(state.get("lease_until") or 0) > time.time():
        return {"skipped": "lease_held"}
    state["lease_until"] = time.time() + BUDGET_S + 150
    _put_json(STATE_KEY, state)

    age = 10**9
    try:
        age = time.time() - datetime.fromisoformat(
            (state.get("last_discover") or {}).get("at")
        ).timestamp()
    except Exception:
        pass
    if state["phase"] == "DISCOVER" or event.get("rediscover") or \
            age > 20 * 3600 or not state.get("universe"):
        # v1.0.3: an EMPTY universe is never a fresh discovery --
        # v1's 0-dataset run left last_discover<20h and the skip-
        # guard no-opped every later link (seed-fallback never ran)
        try:
            discover(state)
            if state["phase"] == "DISCOVER" or state.get("queue"):
                state["phase"] = "DRAIN"
        except Exception as e:
            state["failures"]["_discover"] = {"err": str(e)[:110]}
        _put_json(STATE_KEY, state)

    if event.get("redrain") and state.get("phase") == "COMPLETE":
        state["queue"] = [[k, 0] for k in sorted(state["have"])]
        state["phase"] = "DRAIN"
    # v1.1.0: a dataset whose last full drain is over 8 days old is queued again (the weekly redrain alone never got
    # past the first failure of a big dataset), and failures from the token era are forgotten once.
    if state.get("auth_fix") != "1.1.0":
        state["failures"] = {k: v for k, v in (state.get("failures") or {}).items() if k.startswith("_")}
        state["auth_fix"] = "1.1.0"
    queued = {x[0] for x in state.get("queue") or []}
    for k, v in sorted((state.get("have") or {}).items()):
        try:
            old = time.time() - datetime.fromisoformat(v.get("at")).timestamp() > 8 * 86400
        except Exception:
            old = True
        if old and k not in queued:
            state.setdefault("queue", []).append([k, 0])
            queued.add(k)
    if state.get("queue") and state.get("phase") == "COMPLETE":
        state["phase"] = "DRAIN"

    if state["phase"] == "DRAIN" and state["queue"]:
        while state["queue"]:
            if time.time() - _t0 > BUDGET_S - 50:
                break
            k, att = state["queue"][0]
            resuming = k in (state.get("resume") or {})
            if att >= 4 and not resuming:
                state["queue"].pop(0)
                _put_json(STATE_KEY, state)
                continue
            if not resuming:
                state["queue"][0][1] = att + 1
            _put_json(STATE_KEY, state)
            if drain_one(state, k):
                state["queue"].pop(0)
            _put_json(STATE_KEY, state)
            time.sleep(SPACING)
        if not state["queue"]:
            state["phase"] = "COMPLETE"

    n_left = len(state["queue"])
    depth = int(event.get("chain_depth") or 0)
    chain = bool(n_left and depth < CHAIN_DEPTH_MAX
                 and not event.get("no_chain"))
    state["lease_until"] = 0
    state["as_of"] = _now()
    state["n_banked"] = len(state["have"])
    _put_json(STATE_KEY, state)
    have = state["have"]
    _put_json(MANIFEST_KEY, {
        "as_of": state["as_of"], "engine": "justhodl-finra-full",
        "version": "1.0.0",
        "datasets_catalog": len(state.get("universe") or {}),
        "datasets_banked": len(have),
        "rows": sum(v.get("rows") or 0 for v in have.values()),
        "mb": round(sum(v.get("bytes") or 0
                        for v in have.values()) / 1e6, 1),
        "invalid_named": len(state.get("invalid") or {}),
        "failures": len(state.get("failures") or {}),
        "phase": state.get("phase"),
        "note": ("complete FINRA Query API warehouse: every "
                 "discovered dataset fully paginated since "
                 "inception (OTC/ATS weeklies, TRACE aggregates, "
                 "short interest...); daily rediscovery, weekly "
                 "redrain")})
    if chain:
        try:
            chain_guard.chain_invoke({"chain_depth": depth + 1}, context=ctx)
        except Exception:
            chain = False
    return {"ok": True, "phase": state["phase"],
            "banked": state["n_banked"],
            "rows": sum(v.get("rows") or 0 for v in have.values()),
            "queue_left": n_left, "chained": chain,
            "elapsed_s": round(time.time() - _t0, 1)}
