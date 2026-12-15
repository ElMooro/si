"""justhodl-imf-full v1.0.0 -- COMPLETE IMF SDMX 2.1 warehouse.

Built on the ops-4961 grammar probe: legacy dataservices.imf.org is
DNS-dead; the live platform api.imf.org/external/sdmx/2.1 publishes
~222 dataflows, many VINTAGE-SCOPED (e.g. CPI_WCA_2026_MAY_VINTAGE)
-- each vintage is a first-class snapshot worth keeping. Doctrine:

  DISCOVER  parse /dataflow/IMF XML (format param ignored at the
            source) -> every flow id + name; vintages accumulate --
            new vintages join the queue, old ones are retained
  DRAIN     per flow: /data/{FLOW} full-pull streamed to /tmp,
            gzipped, uploaded verbatim (RAM-safe); on refusal ->
            ?lastNObservations=200000 fallback (tagged partial);
            still refused -> NAMED failure, 3-strike quarantine
  REFRESH   daily rediscovery (new vintages auto-queue); weekly
            redrain of NON-vintage flows (vintages are snapshots,
            re-pulling them is waste); {"redrain":true} forces all
  CHAIN     MIDAS self-chain, ~640s links, save-first
Keys data/warm/imf-full/src/{FLOW}.xml.gz; manifest -> imf-note-v2.

v1.1.0 (ops 7966-7969): every weekly run since Nov 30 hit the 850 s
Lambda timeout three times and never published. Cause: pull() had no
wall-clock bound (urlopen's timeout is per socket read), and IMTS
vintages stream at ~1.3 MB/s for GBs, so one flow outlived the link;
the killed run never chained or wrote the manifest, the 3rd attempt
popped the flow WITHOUT recording a failure, and the next week's
rediscovery queued it again -> forever. The redrain was also skipped
whenever rediscovery had queued new flows (phase was DRAIN, not
COMPLETE), so non-vintage flows had not been refreshed since Aug 25.
Now: every pull is bounded by the link deadline and a per-flow cap
(FLOW_CAP_S); a flow cut by its own cap is a named "too_large"
strike (held copy kept, retried weekly, quarantined after 3); a flow
cut only by the link deadline is deferred to the next link; a flow is
only started when its expected time fits the link; redrain appends
the non-vintage flows whatever the phase; unchanged bodies (md5) are
not re-uploaded; gzip level 6 (level 9 was CPU-bound on 0.58 vCPU).
"""
import gzip
import hashlib
import json
import os
import re
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

import boto3
import chain_guard  # ops 5260 — bounded-lineage self-chaining (aws/shared)

ENGINE_VERSION = "justhodl-imf-full v1.1.0 ops7967 bounded-pulls"
VERSION = "1.1.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
API = "https://api.imf.org/external/sdmx/2.1"
ROOT = "data/warm/imf-full/"
STATE_KEY = ROOT + "_state/state.json"
MANIFEST_KEY = ROOT + "manifest.json"
UA = {"User-Agent": "JustHodl Research (raafouis@gmail.com)",
      "Accept": "application/xml"}
BUDGET_S = int(os.environ.get("IMF_BUDGET_S", "640"))
SPACING = 0.35
CHAIN_DEPTH_MAX = 40
LASTN = 200000
FLOW_CAP_S = int(os.environ.get("IMF_FLOW_CAP_S", "540"))  # one flow's own wall clock
SOCK_TIMEOUT = 60          # per socket read; the wall clock is enforced in pull()
EST_MBPS = 1.5             # conservative delivery rate for "will it fit this link"
GZ_LEVEL = 6
RETRY_FAILED_AFTER_S = 6 * 86400
_VINT = re.compile(r"_(19|20)\d\d_[A-Z]+_VINTAGE$")


class Cut(Exception):
    """A pull stopped by the clock: .by is "flow" (the flow's own cap) or "link" (the run's deadline)."""

    def __init__(self, by, nbytes, secs):
        super().__init__("cut by %s after %.0f MB in %.0f s" % (by, nbytes / 1e6, secs))
        self.by, self.nbytes, self.secs = by, nbytes, secs

s3 = boto3.client("s3", region_name="us-east-1")
_t0 = time.time()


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


CATALOG_CANDS = ["/dataflow/all", "/dataflow", "/dataflow/IMF"]


def discover(state):
    # ops-4971 evidence: agency-scoped /dataflow/IMF now returns 204
    # No Content while /dataflow/all serves the full 222-flow XML --
    # ladder the catalog path, record which shape answered
    xml, used = "", None
    for cp in CATALOG_CANDS:
        try:
            req = urllib.request.Request(API + cp, headers=UA)
            with urllib.request.urlopen(req, timeout=120) as r:
                body = r.read(12_000_000)
            if len(body) > 5000:
                xml, used = body.decode("utf-8", "replace"), cp
                break
        except Exception:
            continue
        time.sleep(0.3)
    state["catalog_endpoint"] = used
    # ops-4961 proven parse: loose id capture (the source emits
    # namespaced/self-closing forms a closing-tag anchor misses --
    # that anchor produced 0 flows live in 4967 v1)
    ids = re.findall(
        r'Dataflow[^>]*\bid="([A-Za-z0-9_.\-]+)"', xml)
    flows = {}
    for fid in ids:
        if fid in flows:
            continue
        nm = re.search(
            r'id="%s"[^>]*>\s*<[^>]*Name[^>]*>([^<]+)<'
            % re.escape(fid), xml)
        flows[fid] = (nm.group(1).strip() if nm else "")[:120]
    if not flows:
        raise RuntimeError("catalog parse yielded 0 flows")
    state["universe"] = flows
    state.setdefault("failures", {}).pop("_discover", None)
    q = state.setdefault("queue", [])
    queued = {x[0] for x in q}
    added = 0
    fails = state.get("failures") or {}
    for fid in sorted(flows):
        if fid in state.get("have", {}) or fid in queued:
            continue
        f = fails.get(fid)
        if f is not None:
            # a failed flow gets another try a week later, 3 tries in all
            if int(f.get("tries") or 0) >= 3 or \
                    time.time() - float(f.get("ts") or 0) < RETRY_FAILED_AFTER_S:
                continue
        q.append([fid, 0])
        added += 1
    state["last_discover"] = {"at": _now(), "flows": len(flows),
                              "queued_new": added}
    return len(flows)


def pull(url, flow_deadline, link_deadline):
    """Stream to /tmp gz, never past either deadline.
    -> (path, raw_bytes, obs_hint, md5); raises Cut when the clock stops it."""
    tmp = "/tmp/imf_pull.xml.gz"
    n, obs = 0, 0
    h = hashlib.md5()
    t0 = time.time()
    stop = min(flow_deadline, link_deadline)
    req = urllib.request.Request(url, headers=UA)
    try:
        with urllib.request.urlopen(
                req, timeout=max(5, min(SOCK_TIMEOUT, stop - t0))) as r, \
                gzip.open(tmp, "wb", compresslevel=GZ_LEVEL) as f:
            while True:
                if time.time() >= stop:
                    raise Cut("flow" if flow_deadline <= link_deadline
                              else "link", n, time.time() - t0)
                c = r.read(1 << 20)
                if not c:
                    break
                n += len(c)
                obs += c.count(b"<Obs")
                h.update(c)
                f.write(c)
    except Cut:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise
    if n < 200:
        raise RuntimeError("empty body (%dB)" % n)
    return tmp, n, obs, h.hexdigest()


def base_flow(fid):
    return _VINT.sub("", fid)


def est_s(state, fid):
    """Seconds this flow is expected to take (held size, else its base flow's), None if unknown."""
    have = state.get("have") or {}
    v = have.get(fid) or have.get(base_flow(fid))
    if not v or not v.get("raw_bytes"):
        return None
    return min(FLOW_CAP_S, 5 + v["raw_bytes"] / (EST_MBPS * 1e6))


def _strike(state, fid, err):
    fl = state["failures"]
    tries = (fl.get(fid) or {}).get("tries", 0) + 1
    fl[fid] = {"err": err[:110], "tries": tries, "at": _now(),
               "ts": time.time()}
    return tries


def drain_one(state, fid, link_deadline, fresh=False):
    """-> "done" | "retry" (strike, try again this walk) | "drop" (leave the queue) | "defer" (next link)"""
    key = ROOT + "src/%s.xml.gz" % fid
    modes = [("full", API + "/data/" + fid),
             ("lastN", API + "/data/" + fid +
              "?lastNObservations=%d" % LASTN)]
    last = "none"
    t_flow = time.time()
    flow_deadline = t_flow + FLOW_CAP_S
    prev = (state.get("have") or {}).get(fid)
    for mode, url in modes:
        try:
            tmp, raw, obs, md5 = pull(url, flow_deadline, link_deadline)
            gzb = os.path.getsize(tmp)
            same = bool(prev and prev.get("md5") == md5
                        and prev.get("mode") == mode)
            if not same:
                s3.upload_file(tmp, BUCKET, key, ExtraArgs={
                    "ContentType": "application/gzip",
                    "Metadata": {"engine": "imf-full", "flow": fid[:80],
                                 "mode": mode, "obs_hint": str(obs)}})
            os.remove(tmp)
            state["have"][fid] = {
                "raw_bytes": raw, "gz_bytes": gzb, "obs_hint": obs,
                "mode": mode, "vintage": "_VINTAGE" in fid,
                "md5": md5, "secs": round(time.time() - t_flow, 1),
                "unchanged": same, "at": _now(),
                "changed_at": (prev or {}).get("changed_at") or
                (prev or {}).get("at") if same else _now()}
            state["failures"].pop(fid, None)
            return "done"
        except Cut as c:
            if c.by == "link" and not fresh and \
                    time.time() - t_flow < 0.9 * FLOW_CAP_S:
                return "defer"             # not the flow's fault: next link
            msg = "too_large: %s cut at %.0f MB in %.0f s" % (
                mode, c.nbytes / 1e6, c.secs)
            if prev:                       # held copy stays; refresh next week
                prev["refresh_cut"] = {"at": _now(), "mb": round(
                    c.nbytes / 1e6), "s": round(c.secs)}
                return "drop"
            _strike(state, fid, msg)
            return "drop"                  # lastN would be as big; no 2nd try this walk
        except urllib.error.HTTPError as e:
            last = "%s HTTP %s" % (mode, e.code)
        except Exception as e:
            last = "%s %s: %s" % (mode, type(e).__name__,
                                  str(e)[:60])
        if time.time() >= link_deadline:
            break
        time.sleep(SPACING)
    if prev:                               # refresh failed: keep the held copy
        prev["refresh_err"] = {"at": _now(), "err": last[:110]}
        return "drop"
    return "drop" if _strike(state, fid, last) >= 3 else "retry"


def write_manifest(state):
    have = state.get("have") or {}
    _put_json(MANIFEST_KEY, {
        "as_of": _now(), "engine": "justhodl-imf-full",
        "version": VERSION,
        "flows_catalog": len(state.get("universe") or {}),
        "flows_banked": len(have),
        "vintages_banked": sum(1 for v in have.values()
                               if v.get("vintage")),
        "gb": round(sum(v.get("raw_bytes") or 0
                        for v in have.values()) / 1e9, 2),
        "obs_hint": sum(v.get("obs_hint") or 0
                        for v in have.values()),
        "lastN_partial": sum(1 for v in have.values()
                             if v.get("mode") == "lastN"),
        "queue_left": len(state.get("queue") or []),
        "failures": len(state.get("failures") or {}),
        "phase": state.get("phase"),
        "redrain": state.get("redrain"),
        "last_link": state.get("last_link"),
        "refreshed_since_redrain": sum(
            1 for v in have.values() if (v.get("at") or "") >=
            ((state.get("redrain") or {}).get("started") or "9")),
        "note": ("complete IMF SDMX-2.1 warehouse on api.imf.org "
                 "(legacy host DNS-dead): every dataflow verbatim, "
                 "vintage snapshots retained, daily rediscovery + "
                 "weekly non-vintage redrain")})


def lambda_handler(event, ctx=None):
    chain_guard.begin(event)  # ops 5260: bounded lineage, parks at hop 12 (AWS drops at 16)
    global _t0
    _t0 = time.time()
    event = event or {}
    # the link's own deadline: the budget, and never closer than 150 s
    # to the Lambda timeout (final state, manifest and hand-on need room)
    link_deadline = _t0 + BUDGET_S
    try:
        link_deadline = min(link_deadline, _t0 + ctx.get_remaining_time_in_millis() / 1000.0 - 150)
    except Exception:
        pass
    state = _j(STATE_KEY, None) or {
        "version": VERSION, "phase": "DISCOVER", "queue": [],
        "have": {}, "failures": {}, "universe": {}}
    if float(state.get("lease_until") or 0) > time.time():
        return {"skipped": "lease_held"}
    state["lease_until"] = time.time() + BUDGET_S + 200
    state["version"] = VERSION
    _put_json(STATE_KEY, state)

    disc_age = 0
    try:
        disc_age = time.time() - datetime.fromisoformat(
            (state.get("last_discover") or {}).get("at")
        ).timestamp()
    except Exception:
        disc_age = 10**9
    if state["phase"] == "DISCOVER" or event.get("rediscover") or \
            disc_age > 20 * 3600:
        try:
            discover(state)
            if state["phase"] == "DISCOVER" or state.get("queue"):
                state["phase"] = "DRAIN"
        except Exception as e:
            state["failures"]["_discover"] = {"err": str(e)[:110]}
        _put_json(STATE_KEY, state)

    if event.get("redrain"):
        # whatever the phase (v1.0 skipped it whenever rediscovery had
        # queued new flows): append every held non-vintage flow once
        vint_skip = not event.get("include_vintages")
        queued = {x[0] for x in state["queue"]}
        add = [fid for fid in sorted(state["have"])
               if fid not in queued and
               not (vint_skip and state["have"][fid].get("vintage"))]
        state["queue"].extend([fid, 0] for fid in add)
        state["redrain"] = {"started": _now(), "flows": len(add)}
        if state["queue"]:
            state["phase"] = "DRAIN"
        _put_json(STATE_KEY, state)

    done = deferred = 0
    if state["phase"] == "DRAIN" and state["queue"]:
        while state["queue"]:
            left = link_deadline - time.time()
            if left < 20:
                break
            fid, att = state["queue"][0]
            if att >= 3:
                # v1.0 popped it silently -> rediscovery re-queued it
                # every week; now it is a named failure
                state["queue"].pop(0)
                if fid not in state["have"]:
                    _strike(state, fid, "3 attempts cut by the Lambda timeout")
                _put_json(STATE_KEY, state)
                continue
            est = est_s(state, fid)
            if left < (est if est is not None else min(FLOW_CAP_S, 120)) \
                    and done:
                break                      # will not fit: fresh link
            state["queue"][0][1] = att + 1
            _put_json(STATE_KEY, state)
            out = drain_one(state, fid, link_deadline, fresh=not done)
            if out in ("done", "drop"):
                state["queue"].pop(0)
                done += 1
            elif out == "defer":
                state["queue"][0][1] = att  # the link ran out, not the flow
                deferred += 1
                _put_json(STATE_KEY, state)
                break
            _put_json(STATE_KEY, state)
            time.sleep(SPACING)
        if not state["queue"]:
            state["phase"] = "COMPLETE"
            if state.get("redrain") and not state["redrain"].get("finished"):
                state["redrain"]["finished"] = _now()

    n_left = len(state["queue"])
    depth = int(event.get("chain_depth") or 0)
    chain = bool(n_left and depth < CHAIN_DEPTH_MAX
                 and not event.get("no_chain"))
    elapsed = round(time.time() - _t0, 1)
    state["lease_until"] = 0
    state["as_of"] = _now()
    state["n_banked"] = len(state["have"])
    state["last_link"] = {"at": state["as_of"], "elapsed_s": elapsed,
                          "flows_done": done, "deferred": deferred,
                          "queue_left": n_left, "chain_depth": depth}
    _put_json(STATE_KEY, state)
    write_manifest(state)
    handed = None
    if chain:
        try:
            handed = chain_guard.chain_invoke({"chain_depth": depth + 1}, context=ctx)
            chain = bool((handed or {}).get("chained") or (handed or {}).get("parked"))
        except Exception:
            chain = False
    res = {"ok": True, "version": VERSION, "phase": state["phase"],
           "banked": state["n_banked"], "queue_left": n_left,
           "flows_done": done, "chained": chain, "chain_depth": depth,
           "elapsed_s": round(time.time() - _t0, 1)}
    print(json.dumps(res))
    return res
