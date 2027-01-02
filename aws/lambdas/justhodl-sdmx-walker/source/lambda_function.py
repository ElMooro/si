"""justhodl-sdmx-walker — the E10 data-walks (ops 4503). Four agencies,
one cursor machine: full-dataset pulls flow-by-flow from the catalogs
already banked. Priority-ordered (BIS all first; OECD CLI/MEI/QNA family;
Eurostat macro prefixes before the long tail; StatCan priority cubes),
2 flows/agency/run hourly, 40MB byte-cap per flow (truncated flagged,
never silently), per-agency state with failures ledger. COMPLETE is a
computed fact, not a claim."""
import gzip
import io
import json
import time
import os
import urllib.error
import urllib.request
import zipfile
from datetime import datetime, timezone

import boto3

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
# ops 4538 (Khalid: expedite): 2/agency/hour was ~170 days for Eurostat.
# 12/agency + 15-min cadence + elapsed budget = ~50x, still polite.
PER = int(os.environ.get("FLOWS_PER_AGENCY", "120"))
BUDGET_S = int(os.environ.get("WALK_BUDGET_S", "230"))  # < 5-min cadence: zero overlap
CAP = 40 * 1024 * 1024
s3 = boto3.client("s3", region_name="us-east-1")

EURO_PRI = ("ei_", "nama_", "namq_", "une_", "prc_hicp", "sts_",
            "irt_", "gov_", "bop_", "ext_")
OECD_PRI = ("CLI", "MEI", "QNA", "KEI", "STLABOUR", "PRICES", "FIN")


def _get_json(key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if key.endswith(".gz"):
        b = gzip.decompress(b)
    return json.loads(b)


def _fetch_capped(u, headers=None, timeout=240, cap=None):
    h = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                       "Chrome/126 Safari/537.36", "Accept": "*/*"}
    h.update(headers or {})
    req = urllib.request.Request(u, headers=h)
    buf = io.BytesIO()
    truncated = False
    with urllib.request.urlopen(req, timeout=timeout) as r:
        while True:
            c = r.read(4 * 1024 * 1024)
            if not c:
                break
            buf.write(c)
            if buf.tell() >= (cap or CAP):
                truncated = True
                break
    b = buf.getvalue()
    if b[:2] == b"\x1f\x8b":
        try:
            b = gzip.decompress(b)
        except Exception:
            pass
    return b, truncated


def _state(agency):
    k = f"data/_state/sdmx-walk-{agency}.json"
    try:
        return k, json.loads(s3.get_object(Bucket=BUCKET,
                                           Key=k)["Body"].read())
    except Exception:
        return k, {"done": [], "failures": {}}


def _save(k, st, total):
    nd = len(set(st["done"]))
    st["as_of"] = datetime.now(timezone.utc).isoformat(
        timespec="seconds")
    st["n_total"] = total
    st["progress_pct"] = round(100 * nd / total, 2) if total else 0
    st["status"] = "COMPLETE" if total and nd >= total else "converging"
    s3.put_object(Bucket=BUCKET, Key=k,
                  Body=json.dumps(st, default=str).encode(),
                  ContentType="application/json", CacheControl="no-cache")
    return st["progress_pct"], st["status"]


def _order(ids, pri_prefixes):
    pri = [i for i in ids if str(i).upper().startswith(
        tuple(p.upper() for p in pri_prefixes))]
    pri_set = None
    rest = []
    for i in ids:
        # Build on the second pass: a one-shot iterator may already be empty.
        if pri_set is None:
            pri_set = set(pri)
        if i not in pri_set:
            rest.append(i)
    return pri + rest


def _walk_generic(agency, ids, url_fn, out_prefix, S,
                  _budget=None, alt_attempts=None, retry=False,
                  _per=None, _cap=None, retry_trunc=False,
                  _workers=None):
    k, st = _state(agency)
    done = set(st["done"])
    if retry:
        # wo4600 (Khalid: accelerate the other providers): the failures
        # ledger IS the acceleration target — re-attempt exactly those
        # flows. They already live in done, so done is ignored for
        # selection and never double-appended below.
        ids = list(st.get("failures", {}).keys())
        done = set()
    if retry_trunc:
        # ops 4895: re-pull flows the 40MB cap truncated, with a
        # bigger event cap — full-inception guarantee pass. st["done"]
        # is never touched here (they are done); success pops the
        # truncated ledger, a still-truncated result re-appends via
        # the normal path below.
        ids = list(dict.fromkeys(st.get("truncated") or []))
        done = set()
    _budget = _budget or BUDGET_S
    # ops 4542 lease: long-budget agencies may outlive the 5-min cadence
    # — skip if a sibling holds the lease (overlap-safe).
    if (st.get("lease_until") or 0) > time.time():
        S[agency] = {"skipped": "lease_held"}
        return
    st["lease_until"] = time.time() + _budget + 90
    _tot = (st.get("n_total") if (retry or retry_trunc) else None) or len(ids)
    _save(k, st, _tot)
    todo = [i for i in ids if i not in done][:(_per or PER)]
    _wt0 = time.time()
    # ops 4542: as_completed(timeout=) RAISED past the deadline and
    # DISCARDED every finished download — the Eurostat-blitz-gained-0
    # bug. Salvage loop: wait() in slices, keep everything that
    # finished, budget from the event (Eurostat's server prepares big
    # extractions slowly and needs a longer lane).
    from concurrent.futures import (ThreadPoolExecutor, wait,
                                    FIRST_COMPLETED)

    # ops 4576 (ECB 406): some agencies refuse a representation unless
    # the Accept header matches — negotiate once per run, remember the
    # winner, lead with it for every later flow.
    _neg = {"i": 0}

    def _dl_one(_fid):
        if not alt_attempts:
            return _fetch_capped(url_fn(_fid), cap=_cap)
        order = list(range(len(alt_attempts)))
        order.remove(_neg["i"]); order.insert(0, _neg["i"])
        last = None
        for ai in order:
            ufn, hdrs = alt_attempts[ai]
            try:
                r = _fetch_capped(ufn(_fid), headers=hdrs, cap=_cap)
                _neg["i"] = ai
                return r
            except urllib.error.HTTPError as e:
                last = e
                if e.code not in (406, 400, 415, 501):
                    raise
            except Exception as e:
                last = e
                break
        raise last
    _pool = ThreadPoolExecutor(max_workers=(_workers or 24))
    _futs = {_pool.submit(_dl_one, f2): f2 for f2 in todo}
    _results = {}
    _pend = set(_futs)
    _deadline = _wt0 + _budget
    while _pend and time.time() < _deadline:
        _done, _pend = wait(_pend, timeout=8,
                            return_when=FIRST_COMPLETED)
        for _fu in _done:
            _fid2 = _futs[_fu]
            try:
                _results[_fid2] = ("ok", _fu.result())
            except Exception as _e:
                _results[_fid2] = ("err", _e)
    _pool.shutdown(wait=False, cancel_futures=True)
    got = 0
    for fid in todo:
        if fid not in _results:
            break  # budget cut the tail; resumes next run
        u = url_fn(fid)
        try:
            _tag, _payload = _results[fid]
            if _tag == "err":
                raise _payload
            raw, trunc = _payload
            if len(raw) < 200:
                raise ValueError(f"tiny {len(raw)}b")
            s3.put_object(
                Bucket=BUCKET,
                Key=f"{out_prefix}/{str(fid).replace('/', '_')}"
                    f".dat.gz",
                Body=gzip.compress(raw),
                Metadata={"truncated": str(trunc),
                          "source": u[:200]},
                ContentType="application/gzip")
            if retry_trunc and not trunc:
                st["truncated"] = [x for x in st.get("truncated", [])
                                   if x != fid]
            if trunc and fid not in (st.get("truncated") or []):
                st.setdefault("truncated", []).append(fid)
            elif trunc and retry_trunc:
                pass  # still truncated at the bigger cap — stays listed
            if not (retry or retry_trunc):
                st["done"].append(fid)
            elif retry:
                st.get("failures", {}).pop(str(fid), None)
                st["retried_ok"] = st.get("retried_ok", 0) + 1
            got += 1
        except Exception as e:
            st.setdefault("failures", {})[str(fid)] = \
                f"{type(e).__name__}: {str(e)[:60]}"
            if not (retry or retry_trunc):
                st["done"].append(fid)  # advance; ledger keeps it
            else:
                st["retried_fail"] = st.get("retried_fail", 0) + 1
    st["lease_until"] = 0
    pct, status = _save(k, st, _tot)
    S[agency] = {"pulled": got, "of_run": len(todo),
                 "progress_pct": pct, "status": status,
                 "n_total": len(ids),
                 "n_failures": len(st.get("failures", {}))}
    if retry:
        from collections import Counter
        hist = Counter(str(v).split(":")[0]
                       for v in st.get("failures", {}).values())
        S[agency]["retry"] = {
            "ok": st.get("retried_ok", 0),
            "fail": st.get("retried_fail", 0),
            "remaining_reasons_top": hist.most_common(5)}


AGENTS = ("bis", "eurostat", "oecd", "statcan", "ecb")


def lambda_handler(event, context):
    S = {"as_of": datetime.now(timezone.utc).isoformat(
        timespec="seconds")}
    ag = (event or {}).get("agency")
    rf = bool((event or {}).get("retry_failures"))
    _eper = int((event or {}).get("per") or 0) or None
    _ecap = (int((event or {}).get("cap_mb") or 0) or 0) * 1024 * 1024 or None
    _ert = bool((event or {}).get("retry_truncated"))
    _erd = bool((event or {}).get("reset_done"))
    _eworkers = int((event or {}).get("workers") or 0) or None
    if not ag:
        # ops 4539: cron fans out one async invoke PER agency — each
        # gets its own full 700s budget instead of sharing one.
        import boto3 as _b3
        _lam = _b3.client("lambda", region_name="us-east-1")
        for _a in AGENTS:
            _lam.invoke(FunctionName=context.function_name,
                        InvocationType="Event",
                        Payload=json.dumps(
                            {"agency": _a,
                             "budget": (700 if _a in
                                        ("eurostat", "ecb")
                                        else 230)}).encode())
        return {"statusCode": 200,
                "body": json.dumps({"fanout": list(AGENTS)})}
    S["agency_mode"] = ag
    _ebud = int((event or {}).get("budget") or 0) or None
    try:
        bis_ids = [f["id"] for f in _get_json(
            "data/warm/bis/catalog.json.gz")["dataflows"]]
        if ag == "bis":
          _walk_generic(
            "bis", bis_ids,
            lambda f: (f"https://stats.bis.org/api/v1/data/{f}/all/all"
                       f"?format=csv"),
            "data/warm/bis/data", S, _budget=_ebud, retry=rf)
    except Exception as e:
        S["bis"] = {"data_unavailable": True,
                    "reason": f"{type(e).__name__}: {str(e)[:60]}"}
    try:
        eu_ids = _order([f["id"] for f in _get_json(
            "data/warm/eurostat/catalog.json.gz")["dataflows"]],
            EURO_PRI)
        if ag == "eurostat":
          _walk_generic(
            "eurostat", eu_ids,
            lambda f: ("https://ec.europa.eu/eurostat/api/"
                       "dissemination/sdmx/2.1/data/"
                       f"{f}?format=TSV&compressed=true"),
            "data/warm/eurostat/data", S, _budget=_ebud, retry=rf,
            _workers=_eworkers)  # ops 4911 eurostat paced lane
    except Exception as e:
        S["eurostat"] = {"data_unavailable": True,
                         "reason": f"{type(e).__name__}: "
                                   f"{str(e)[:60]}"}
    try:
        ecb_ids = _order([f["id"] for f in _get_json(
            "data/warm/ecb/catalog.json.gz")["dataflows"]],
            ("BSI", "MIR", "ICP", "STS", "GFS", "BOP", "EXR"))
        if ag == "ecb" and _erd:
            # ops 4896 weekly rewalk: full re-pull keeps every fast
            # flow current AND inception-complete (bare pull = full
            # history). Giants stay skipped -- done := truncated; the
            # ecb-deep engine owns them.
            _k0, _st0 = _state("ecb")
            _st0["done"] = list(dict.fromkeys(
                _st0.get("truncated") or []))
            _st0["rewalk_at"] = datetime.now(
                timezone.utc).isoformat(timespec="seconds")
            _save(_k0, _st0, _st0.get("n_total") or len(ecb_ids))
        if ag == "ecb":
          _ecb_base = "https://data-api.ecb.europa.eu/service/data/"
          # ops 4898: "AGENCY:ID" catalog ids -> "AGENCY,ID" flowRef
          _fr = lambda f: str(f).replace(":", ",")
          _ecb_alts = [
            (lambda f: _ecb_base + _fr(f) + "?format=csvdata",
             {"Accept": "text/csv"}),
            (lambda f: _ecb_base + _fr(f),
             {"Accept": "application/vnd.sdmx.data+csv;version=1.0.0"}),
            (lambda f: _ecb_base + _fr(f)
             + "?format=csvdata&detail=dataonly",
             {"Accept": "text/csv"}),
            (lambda f: _ecb_base + _fr(f) + "?format=genericdata",
             {"Accept": "application/xml"}),
          ]

          _walk_generic(
            "ecb", ecb_ids, _ecb_alts[0][0],
            "data/warm/ecb/data", S, _budget=_ebud,
            alt_attempts=_ecb_alts, retry=rf,
            _per=_eper, _cap=_ecap, retry_trunc=_ert)
    except Exception as e:
        S["ecb"] = {"data_unavailable": True,
                    "reason": f"{type(e).__name__}: {str(e)[:60]}"}
    try:
        oe_ids = _order([f["id"] for f in _get_json(
            "data/warm/oecd/catalog.json.gz")["dataflows"]], OECD_PRI)
        if ag == "oecd":
          # rev-C (ops 4600 evidence: 991/991 uniform HTTPError = bare
          # flow IDs; OECD's data endpoint wants AGENCY,ID,VERSION).
          # Resolve triplets once from the structure endpoint, cache
          # them, and build data URLs from the triplet when known.
          _trip = {}
          if rf:
            try:
                _trip = (_get_json(
                    "data/warm/oecd/flow-triplets.json.gz") or {}
                    ).get("map") or {}
            except Exception:
                _trip = {}
            if not _trip:
                try:
                    raw_x, _ = _fetch_capped(
                        "https://sdmx.oecd.org/public/rest/dataflow/"
                        "all/all/latest", timeout=90)
                    import re as _re
                    for m in _re.finditer(
                            r'id="([^"]+)"[^>]*agencyID="([^"]+)"'
                            r'[^>]*version="([^"]+)"',
                            raw_x.decode("utf-8", "replace")):
                        _trip[m.group(1)] = "%s,%s,%s" % (
                            m.group(2), m.group(1), m.group(3))
                    if not _trip:
                        for m in _re.finditer(
                                r'agencyID="([^"]+)"[^>]*id="([^"]+)"'
                                r'[^>]*version="([^"]+)"',
                                raw_x.decode("utf-8", "replace")):
                            _trip[m.group(2)] = "%s,%s,%s" % (
                                m.group(1), m.group(2), m.group(3))
                    if _trip:
                        s3.put_object(
                            Bucket=BUCKET,
                            Key="data/warm/oecd/flow-triplets.json.gz",
                            Body=gzip.compress(json.dumps(
                                {"map": _trip,
                                 "n": len(_trip)}).encode()),
                            ContentType="application/gzip")
                except Exception as _te:
                    S["oecd_triplets"] = ("resolve failed: %s"
                                          % str(_te)[:80])
            S["oecd_triplets_n"] = len(_trip)
          _oe_url = lambda f: (
              f"https://sdmx.oecd.org/public/rest/data/"
              f"{_trip.get(f, f)}"
              f"/all?format=csvfile")
          # retry variants: OECD's classic denial class is size/timeout
          # on unconstrained pulls — startPeriod bounds clear most of it.
          _oe_alts = ([
              (_oe_url, {}),
              (lambda f: _oe_url(f) + "&startPeriod=2015", {}),
              (lambda f: _oe_url(f) + "&startPeriod=2020"
                         "&dimensionAtObservation=AllDimensions", {}),
          ] if rf else None)
          _walk_generic(
            "oecd", oe_ids, _oe_url,
            "data/warm/oecd/data", S, _budget=_ebud,
            alt_attempts=_oe_alts, retry=rf,
            _workers=_eworkers)
    except Exception as e:
        S["oecd"] = {"data_unavailable": True,
                     "reason": f"{type(e).__name__}: {str(e)[:60]}"}
    try:
        cubes = _get_json("data/warm/statcan/cube-catalog.json.gz")
        pl = cubes.get("payload", cubes)
        pids = [str(c.get("productId")) for c in
                (pl if isinstance(pl, list) else [])
                if c.get("productId")]
        def sc_url(pid):
            meta = json.loads(_fetch_capped(
                "https://www150.statcan.gc.ca/t1/wds/rest/"
                f"getFullTableDownloadCSV/{pid}/en",
                timeout=60)[0])
            return meta.get("object")
        def sc_fetch(pid):
            return sc_url(pid)
        if ag == "statcan":
          _walk_generic(
            "statcan", pids,
            lambda pid: sc_fetch(pid),
            "data/warm/statcan/data", S, _budget=_ebud, retry=rf,
            _workers=_eworkers)  # ops 4904 statcan paced lane
    except Exception as e:
        S["statcan"] = {"data_unavailable": True,
                        "reason": f"{type(e).__name__}: "
                                  f"{str(e)[:60]}"}
    s3.put_object(Bucket=BUCKET,
                  Key="data/warm/sdmx-walker-summary.json",
                  Body=json.dumps(S, default=str).encode(),
                  ContentType="application/json", CacheControl="no-cache")
    print(json.dumps(S, default=str)[:500])
    return {"statusCode": 200, "body": json.dumps(S, default=str)}
