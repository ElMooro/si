"""justhodl-nyfed-markets-full — registry worklist item 2 (ops 4463).

Beyond E8's five reference rates: the rest of the NY Fed Markets API that
the council unanimously flagged (0.8% share vs plumbing-platform thesis).
v1 pulls the bounded JSON endpoints — SOMA holdings summary, repo &
reverse-repo operation results, securities lending — and DISCOVERS the
Primary Dealer timeseries catalog (candidate-chain) storing it as the
cursor worklist for 100% PD convergence via hourly tranches. Explicit
failures; F4 snapshots; keyless."""
import gzip
import json
import os
import time
import urllib.request
from datetime import datetime, timezone

import boto3

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
s3 = boto3.client("s3", region_name="us-east-1")
try:
    from raw_snapshot import snapshot
except Exception:
    snapshot = None

BASE = "https://markets.newyorkfed.org/api"
BOUNDED = {
    "soma_summary": "/soma/summary.json",
    "repo_ops_latest": "/rp/all/all/results/latest.json",
    # ops 4502: real shapes vary — candidate lists, first-hit wins
    "seclending_latest": ["/seclending/all/results/latest.json",
                          "/seclending/all/results/lastTwoWeeks.json",
                          "/seclending/all/all/results/latest.json"],
    "ambs_latest": ["/ambs/all/all/results/latest.json",
                    "/ambs/all/results/latest.json",
                    "/ambs/all/all/results/lastTwoWeeks.json"],
}
PD_CATALOG_CANDS = ["/pd/list/timeseries.json",
                    "/pd/list/seriesbreaks.json"]
# hist-v1 (ops 4963, Khalid priority lane #1): the bounded block
# stores LATEST-only for whole families while the source holds full
# history (4962 probe: repo ops 8,125 since 2000, AMBS 2,875 since
# 2009, EFFR 6,568 since 2000). Full-window search pulls, verbatim,
# candidate-ladder per family (this engine's own house pattern),
# refreshed when >20h stale.
HIST = {
    "rates_sofr": ["/rates/secured/sofr/search.json"
                   "?startDate=2014-01-01&endDate=2030-01-01"],
    "rates_bgcr": ["/rates/secured/bgcr/search.json"
                   "?startDate=2014-01-01&endDate=2030-01-01"],
    "rates_tgcr": ["/rates/secured/tgcr/search.json"
                   "?startDate=2014-01-01&endDate=2030-01-01"],
    "rates_effr": ["/rates/unsecured/effr/search.json"
                   "?startDate=2000-01-01&endDate=2030-01-01"],
    "rates_obfr": ["/rates/unsecured/obfr/search.json"
                   "?startDate=2000-01-01&endDate=2030-01-01"],
    "repo_ops": ["/rp/results/search.json?startDate=2000-01-01"],
    "ambs_ops": ["/ambs/all/results/summary/search.json"
                 "?startDate=2009-01-01",
                 "/ambs/all/all/results/summary/search.json"
                 "?startDate=2009-01-01"],
    "seclending_ops": ["/seclending/all/results/search.json"
                       "?startDate=2000-01-01",
                       "/seclending/all/all/results/search.json"
                       "?startDate=2000-01-01",
                       "/seclending/results/search.json"
                       "?startDate=2000-01-01",
                       "/seclending/all/results/summary/search.json"
                       "?startDate=2000-01-01"],
    "tsy_ops": ["/tsy/results/search.json?startDate=2000-01-01",
                "/tsy/all/results/search.json"
                "?startDate=2000-01-01",
                "/tsy/all/all/results/search.json"
                "?startDate=2000-01-01",
                "/tsy/all/results/summary/search.json"
                "?startDate=2000-01-01",
                "/tsy/results/summary/search.json"
                "?startDate=2000-01-01"],
    "fxs_all": ["/fxs/all/search.json?startDate=2000-01-01",
                "/fxs/all/all/search.json?startDate=2000-01-01"],
    "soma_asofdates": ["/soma/asofdates/list.json"],
}
HIST_STALE_S = 20 * 3600
HIST_MARK = "nyfed-hist-v1b ops4963"
TRANCHE = int(os.environ.get("PD_TRANCHE", "150"))


def _fetch(path, timeout=45):
    req = urllib.request.Request(BASE + path, headers={
        "User-Agent": "JustHodl research admin@justhodl.ai"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def lambda_handler(event, context):
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    summary = {"as_of": now, "bounded": {}, "pd": {}}
    for name, path in BOUNDED.items():
        cands = path if isinstance(path, list) else [path]
        last = "none"
        for cp in cands:
            try:
                raw = _fetch(cp)
                d = json.loads(raw)
                rk = (snapshot("nyfed", BASE + cp, raw)
                      if snapshot else None)
                s3.put_object(Bucket=BUCKET,
                              Key=f"data/warm/nyfed-markets/{name}"
                                  f".json.gz",
                              Body=gzip.compress(json.dumps(
                                  {"endpoint": cp, "as_of": now,
                                   "raw_snapshot_key": rk,
                                   "payload": d}).encode()),
                              ContentType="application/gzip")
                summary["bounded"][name] = {"ok": True,
                                            "endpoint": cp,
                                            "bytes": len(raw)}
                break
            except Exception as e:
                last = (f"{cp} -> {type(e).__name__}: "
                        f"{str(e)[:50]}")
        else:
            summary["bounded"][name] = {"data_unavailable": True,
                                        "reason": last}
    # hist-v1: full-window family histories (verbatim) --------------
    hstate_key = "data/warm/nyfed-markets/hist-state.json"
    try:
        hstate = json.loads(s3.get_object(
            Bucket=BUCKET, Key=hstate_key)["Body"].read())
    except Exception:
        hstate = {"mark": HIST_MARK, "families": {}}
    hstate["mark"] = HIST_MARK
    for fam, cands in HIST.items():
        prev = (hstate["families"].get(fam) or {})
        try:
            age_ok = (time.time() - float(prev.get("epoch") or 0)
                      ) < HIST_STALE_S
        except Exception:
            age_ok = False
        if age_ok and prev.get("ok"):
            continue
        if context.get_remaining_time_in_millis() < 150000:
            hstate["families"][fam] = dict(
                prev, deferred="time-budget")
            break
        last = "none"
        for cp in cands:
            try:
                raw = _fetch(cp)
                d = json.loads(raw)
                nrec = max(raw.count(b'"effectiveDate"'),
                           raw.count(b'"operationId"'),
                           raw.count(b'"asofdate"'),
                           raw.count(b'"') // 20)
                s3.put_object(
                    Bucket=BUCKET,
                    Key=f"data/warm/nyfed-markets/hist/{fam}"
                        f".json.gz",
                    Body=gzip.compress(json.dumps(
                        {"family": fam, "endpoint": cp,
                         "as_of": now, "hist_mark": HIST_MARK,
                         "n_hint": nrec,
                         "payload": d}).encode()),
                    ContentType="application/gzip")
                hstate["families"][fam] = {
                    "ok": True, "endpoint": cp, "bytes": len(raw),
                    "n_hint": nrec, "as_of": now,
                    "epoch": time.time()}
                summary.setdefault("hist", {})[fam] = {
                    "ok": True, "bytes": len(raw), "n_hint": nrec}
                break
            except Exception as e:
                last = (f"{cp} -> {type(e).__name__}: "
                        f"{str(e)[:60]}")
            time.sleep(0.2)
        else:
            hstate["families"][fam] = {"ok": False, "reason": last,
                                       "epoch": time.time()}
            summary.setdefault("hist", {})[fam] = {
                "data_unavailable": True, "reason": last}
    # pd-all (ops 7677): one call returns every primary dealer series since 1998 (all series breaks, ~27 MB CSV), and
    # the catalog names the 1,539 current series. The per-key worklist below never re-pulls a key once done, so this
    # is what keeps the dealer series current: refreshed with the other families, at most once per HIST_STALE_S.
    prev = hstate["families"].get("pd_all") or {}
    if not (prev.get("ok") and time.time() - float(prev.get("epoch") or 0) < HIST_STALE_S) \
            and context.get_remaining_time_in_millis() > 120000:
        try:
            raw = _fetch("/pd/get/all/timeseries.csv", timeout=150)
            head = raw[:200].decode("utf-8", "replace")
            if "As Of Date" not in head or len(raw) < 1000000:
                raise ValueError("unexpected CSV head %r (%d bytes)" % (head[:80], len(raw)))
            cat = json.loads(_fetch("/pd/list/timeseries.json"))
            rows = (cat.get("pd") or {}).get("timeseries") or []
            s3.put_object(Bucket=BUCKET, Key="data/warm/nyfed-markets/pd-all.csv.gz", Body=gzip.compress(raw),
                          ContentType="application/gzip")
            s3.put_object(Bucket=BUCKET, Key="data/warm/nyfed-markets/pd-catalog.json.gz",
                          Body=gzip.compress(json.dumps({"as_of": now, "endpoint": "/pd/list/timeseries.json",
                                                         "timeseries": rows}).encode()),
                          ContentType="application/gzip")
            hstate["families"]["pd_all"] = {"ok": True, "bytes": len(raw), "lines": raw.count(b"\n"),
                                            "catalog": len(rows), "as_of": now, "epoch": time.time()}
            summary.setdefault("hist", {})["pd_all"] = {"ok": True, "bytes": len(raw), "catalog": len(rows)}
        except Exception as e:
            hstate["families"]["pd_all"] = {"ok": False, "reason": "%s: %s" % (type(e).__name__, str(e)[:80]),
                                            "epoch": time.time()}
            summary.setdefault("hist", {})["pd_all"] = {"data_unavailable": True, "reason": str(e)[:80]}
    s3.put_object(Bucket=BUCKET, Key=hstate_key,
                  Body=json.dumps(hstate, default=str).encode(),
                  ContentType="application/json",
                  CacheControl="no-cache")

    # PD catalog discovery + cursored tranche
    state_key = "data/warm/nyfed-markets/pd-state.json"
    try:
        state = json.loads(s3.get_object(
            Bucket=BUCKET, Key=state_key)["Body"].read())
    except Exception:
        state = {"catalog": None, "done": []}
    # ── v3 (Khalid, 2nd report of the 5MB freeze): the v2 reconvergence
    # ran under rev-2's label URLs — every historical break 404'd into
    # the silent continue, every key fell to the <current-only> fallback
    # and was marked done SHALLOW. rev-3 fixed the URLs but never bumped
    # hist_v, so nothing ever re-queued (ops 4602, the depth proof, died
    # on a sync-invoke read timeout before it could catch this).
    # hist_v=3 resets done[] once; hourly tranches re-pull deep.
    if state.get("hist_v") != 3:
        state["hist_v"] = 3
        state["done"] = []
        state["failures"] = {}
        state["shallow"] = []
        state["shallow_n"] = 0
        state["depth"] = None
        state["status"] = "converging-v3-full-history"
    # rev-4: rev-3 GUESSED the id field and zero deep files ever landed,
    # so the guess is unproven. Discovery now takes every candidate
    # string a seriesbreaks entry carries and keeps only ids that pass a
    # LIVE probe fetch (probe-then-wire): a real break id returns
    # parseable JSON for a known key; labels and wrong fields 404 (or
    # InvalidURL on spaces) out of the list. Validated set cached once.
    if (state.get("seriesbreaks_v") != 3
            or not state.get("seriesbreaks")
            or any(" " in str(b) for b in state["seriesbreaks"])):
        try:
            sb = json.loads(_fetch("/pd/list/seriesbreaks.json"))
            cands = []
            for lst in (sb.get("pd") or {}).values():
                if isinstance(lst, list):
                    for x in lst:
                        if isinstance(x, dict):
                            for v in x.values():
                                v = str(v)
                                if v and v.lower() != "none" \
                                        and len(v) < 40:
                                    cands.append(v)
            ordered = sorted(set(cands),
                             key=lambda z: (" " in z, len(z), z))
            probes_k = [(state.get("catalog") or ["PDABTOT"])[0],
                        "PDPOSGS-B"]
            valid, probes = [], {}
            for c in ordered[:24]:
                verdict = None
                for pk in probes_k:
                    try:
                        json.loads(_fetch(
                            "/pd/get/%s/timeseries/%s.json" % (c, pk)))
                        verdict = "ok"
                        break
                    except Exception as e2:
                        verdict = type(e2).__name__
                    time.sleep(0.12)
                probes[c] = verdict
                if verdict == "ok":
                    valid.append(c)
            state["seriesbreaks"] = valid or None
            state["seriesbreaks_probe"] = probes
            state["seriesbreaks_v"] = 3
        except Exception as e:
            state["seriesbreaks_note"] = ("%s: %s"
                                          % (type(e).__name__,
                                             str(e)[:60]))
    if not state.get("catalog"):
        for cand in PD_CATALOG_CANDS:
            try:
                d = json.loads(_fetch(cand))
                ts = (d.get("pd", {}).get("timeseries")
                      or d.get("timeseries") or [])
                keys = sorted({(x.get("keyid") or x.get("key")
                                or x.get("timeseries"))
                               for x in ts if isinstance(x, dict)} - {None})
                if len(keys) > 20:
                    state["catalog"] = keys
                    state["catalog_source"] = cand
                    break
            except Exception as e:
                state["catalog_note"] = (f"{cand}: {type(e).__name__}: "
                                         f"{str(e)[:60]}")
    got = 0
    # v2 lease: hourly schedule + manual kicks must not race the cursor
    # (done[] last-write-wins would lose progress)
    if (state.get("lease_until") or 0) > time.time():
        state["skipped"] = "lease_held"
        s3.put_object(Bucket=BUCKET, Key=state_key,
                      Body=json.dumps(state, default=str).encode(),
                      ContentType="application/json",
                      CacheControl="no-cache")
        return {"pd": "lease_held"}
    state["lease_until"] = time.time() + 620
    state.pop("skipped", None)
    if state.get("catalog"):
        # depth ledger backfill (once): keys converged before the ledger
        # existed get counted from their own stored docs
        if state.get("done") and not state.get("depth"):
            dep = {"keys": 0, "n_obs_sum": 0, "first_min": None,
                   "multi": 0, "ge500": 0}
            for k in list(state["done"]):
                if context.get_remaining_time_in_millis() < 120000:
                    break
                try:
                    d0 = json.loads(gzip.decompress(s3.get_object(
                        Bucket=BUCKET,
                        Key=f"data/warm/nyfed-markets/pd/{k}.json.gz"
                    )["Body"].read()))
                    dep["keys"] += 1
                    dep["n_obs_sum"] += int(d0.get("n_obs") or 0)
                    f0 = d0.get("first")
                    if f0 and (dep["first_min"] is None
                               or str(f0) < str(dep["first_min"])):
                        dep["first_min"] = str(f0)
                    if len(d0.get("breaks_used") or []) >= 2:
                        dep["multi"] += 1
                    if int(d0.get("n_obs") or 0) >= 500:
                        dep["ge500"] += 1
                except Exception:
                    continue
            state["depth"] = dep
        todo = [k for k in state["catalog"]
                if k not in set(state["done"])][:TRANCHE]
        breaks = state.get("seriesbreaks") or []
        if not breaks:
            todo = []   # blocked-honest: retry discovery next run
        for k in todo:
            if context.get_remaining_time_in_millis() < 90000:
                state["budget_break"] = ("stopped after %d this run "
                                         "(90s headroom kept)" % got)
                break
            try:
                rows, used = [], []
                for brk in breaks:
                    try:
                        d2 = json.loads(_fetch(
                            f"/pd/get/{brk}/timeseries/{k}.json"))
                        r2 = ((d2.get("pd") or {}).get("timeseries")
                              or [])
                        if r2:
                            rows += r2
                            used.append(brk)
                        time.sleep(0.15)
                    except Exception:
                        continue
                if not rows:
                    # fallback: the bare path (current break only) —
                    # better than nothing, honestly labeled
                    d2 = json.loads(_fetch(f"/pd/get/{k}.json"))
                    rows = ((d2.get("pd") or {}).get("timeseries")
                            or [])
                    used = ["<current-only>"]
                    sh = state.setdefault("shallow", [])
                    if len(sh) < 50:
                        sh.append(k)
                    state["shallow_n"] = state.get("shallow_n", 0) + 1
                seen, dedup = set(), []
                for r2 in rows:
                    ad = r2.get("asofdate")
                    if ad and ad not in seen:
                        seen.add(ad)
                        dedup.append(r2)
                dedup.sort(key=lambda x: str(x.get("asofdate")))
                s3.put_object(
                    Bucket=BUCKET,
                    Key=f"data/warm/nyfed-markets/pd/{k}.json.gz",
                    Body=gzip.compress(json.dumps(
                        {"series": k, "as_of": now, "hist_v": 3,
                         "breaks_used": used,
                         "n_obs": len(dedup),
                         "first": (dedup[0].get("asofdate")
                                   if dedup else None),
                         "last": (dedup[-1].get("asofdate")
                                  if dedup else None),
                         "rows": dedup}).encode()),
                    ContentType="application/gzip")
                dep = state.get("depth") or {
                    "keys": 0, "n_obs_sum": 0, "first_min": None,
                    "multi": 0, "ge500": 0}
                dep["keys"] += 1
                dep["n_obs_sum"] += len(dedup)
                f0 = dedup[0].get("asofdate") if dedup else None
                if f0 and (dep["first_min"] is None
                           or str(f0) < str(dep["first_min"])):
                    dep["first_min"] = str(f0)
                if len(used) >= 2:
                    dep["multi"] += 1
                if len(dedup) >= 500:
                    dep["ge500"] += 1
                state["depth"] = dep
                state["done"].append(k)
                got += 1
            except Exception as e:
                state.setdefault("failures", {})[k] = \
                    f"{type(e).__name__}: {str(e)[:50]}"
            time.sleep(0.2)
        n = len(state["catalog"])
        nd = len(set(state["done"]))
        state["progress_pct"] = round(100 * nd / n, 1) if n else 0
        state["status"] = ("blocked-no-valid-breaks" if not breaks
                           else "COMPLETE-maintaining" if nd >= n
                           else "converging-v3")
    state["as_of"] = now
    state["lease_until"] = 0
    s3.put_object(Bucket=BUCKET, Key=state_key,
                  Body=json.dumps(state, default=str).encode(),
                  ContentType="application/json", CacheControl="no-cache")
    summary["pd"] = {"catalog": len(state.get("catalog") or []),
                     "catalog_source": state.get("catalog_source"),
                     "pulled_this_run": got,
                     "done_total": len(set(state.get("done", []))),
                     "progress_pct": state.get("progress_pct"),
                     "depth": (dict(state["depth"],
                                    mean_n_obs=round(
                                        state["depth"]["n_obs_sum"]
                                        / max(1, state["depth"]["keys"]),
                                        1))
                               if state.get("depth") else None)}
    s3.put_object(Bucket=BUCKET,
                  Key="data/warm/nyfed-markets/latest-summary.json",
                  Body=json.dumps(summary, default=str).encode(),
                  ContentType="application/json", CacheControl="no-cache")
    res = {"ok": True,
           "bounded_ok": [k for k, v in summary["bounded"].items()
                          if v.get("ok")],
           "bounded_failed": [k for k, v in summary["bounded"].items()
                              if v.get("data_unavailable")],
           "pd": summary["pd"]}
    print(json.dumps(res))
    return {"statusCode": 200, "body": json.dumps(res)}
