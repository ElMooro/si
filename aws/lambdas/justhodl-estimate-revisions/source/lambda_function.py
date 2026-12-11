"""justhodl-estimate-revisions — pre-earnings estimate momentum (FMP depth + FMP forward calendar; Benzinga until 3.4.0).

FUSION:
  - FMP analyst-estimates  -> immediate forward-EPS growth slope, analyst coverage,
    consensus dispersion (deep history; available day 1, no warm-up).
  - Benzinga forward calendar -> the timely current quarter estimate + importance +
    BMO/AMC + earnings date.
  - Self-built daily snapshots (S3 state) -> true revision deltas that accrue over time.

estimate_strength (0-100) is computable on day 1 from FMP; revision deltas refine it
as snapshots accumulate. Bullish names -> signal-harvester eng:estimate-revisions
(MEASURE-BEFORE-TRUST).
"""

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import os
import json
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, date as dtdate

import boto3
from benzinga import fetch_calendar
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

S3 = boto3.client("s3", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/estimate-revisions.json"
STATE_KEY = "estimate-revisions/state.json"
UNIVERSE_KEY = "data/universe.json"
FMP_KEY = managed_secret(('FMP_KEY', 'FMP_API_KEY'), ("/justhodl/fmp/api-key",))

HORIZON_DAYS = 75
MIN_IMPORTANCE = 2
MAX_OBS = 10
MAX_KEYS = 1200
REV_THRESHOLD_PCT = 1.0
FMP_SEED_CAP = 280       # how many names to enrich with FMP (soonest / most important)


def getj(key):
    try:
        return json.loads(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception:
        return None


def _num(v):
    return v if isinstance(v, (int, float)) else None


def _days_between(d1, d2):
    try:
        return (dtdate.fromisoformat(d1) - dtdate.fromisoformat(d2)).days
    except Exception:
        return None


def fmp_estimate_profile(ticker):
    """FMP forward annual consensus -> growth slope + coverage + dispersion."""
    url = (f"https://financialmodelingprep.com/stable/analyst-estimates?symbol={ticker}"
           f"&period=annual&limit=6&apikey={FMP_KEY}")
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "jh-rev/1"})
        data = json.loads(urllib.request.urlopen(req, timeout=12).read())
    except Exception:
        return None
    if not isinstance(data, list) or not data:
        return None
    today = dtdate.today().isoformat()
    fwd = sorted([r for r in data if (r.get("date") or "") >= today],
                 key=lambda r: r.get("date"))
    if len(fwd) < 1:
        fwd = sorted(data, key=lambda r: r.get("date"))[-2:]
    cur = fwd[0]
    nxt = fwd[1] if len(fwd) > 1 else None
    eps_cur = _num(cur.get("epsAvg"))
    eps_nxt = _num(nxt.get("epsAvg")) if nxt else None
    growth = None
    if eps_cur and eps_nxt is not None and eps_cur != 0:
        growth = round((eps_nxt - eps_cur) / abs(eps_cur) * 100, 1)
    n_an = cur.get("numAnalystsEps")
    hi, lo, av = _num(cur.get("epsHigh")), _num(cur.get("epsLow")), eps_cur
    disp = round((hi - lo) / abs(av) * 100, 1) if (hi is not None and lo is not None and av) else None
    return {"fwd_eps_growth_pct": growth, "fwd_eps_cur": eps_cur, "fwd_eps_next": eps_nxt,
            "n_analysts": n_an, "dispersion_pct": disp}


def _strength(growth, eps_rev_pct, n_an):
    s = 50.0
    if growth is not None:
        s += max(-30, min(30, growth * 0.5))
    if eps_rev_pct is not None:
        s += max(-15, min(15, eps_rev_pct * 1.5))
    if isinstance(n_an, (int, float)):
        s += min(5, n_an / 4.0)
    return round(max(0, min(100, s)), 1)


def _legacy_lambda_handler(event=None, context=None):
    t0 = time.time()
    today = datetime.now(timezone.utc).date().isoformat()

    rows = fetch_calendar(days_ahead=HORIZON_DAYS, min_importance=MIN_IMPORTANCE, limit=1000) or []
    print(f"[revisions] forward calendar rows={len(rows)}")

    state = getj(STATE_KEY) or {"keys": {}}
    keys = state.get("keys", {})

    # choose names to FMP-enrich: soonest earnings + highest importance
    def _prio(r):
        d2e = _days_between(r.get("date"), today)
        return ((d2e if d2e is not None else 999), -(r.get("importance") or 0))
    seed_rows = sorted(rows, key=_prio)[:FMP_SEED_CAP]
    fmp = {}
    with ThreadPoolExecutor(max_workers=10) as ex:
        futs = {ex.submit(fmp_estimate_profile, r["ticker"]): r["ticker"]
                for r in seed_rows if r.get("ticker")}
        for f in as_completed(futs):
            try:
                p = f.result()
            except Exception:
                p = None
            if p:
                fmp[futs[f]] = p
    print(f"[revisions] FMP-enriched {len(fmp)} names")

    signals = []
    strength_rows = []
    n_with_history = 0
    for r in rows:
        tk = r.get("ticker")
        fp, fy = r.get("fiscal_period"), r.get("fiscal_year")
        if not tk or not fp:
            continue
        # v3.0.0 — the calendar's estimated_eps is a SCHEDULED-EVENT field: it is
        # fixed when the earnings date is scheduled and does not move until the
        # company reports. Snapshotting it produced 363/363 keys with EXACTLY
        # zero drift over 20 days (ops 3723). It never measured revisions.
        # The moving consensus is FMP analyst-estimates epsAvg (fwd_eps_cur),
        # already fetched here and previously used only for the growth slope.
        _prof_early = fmp.get(tk) or {}
        sched_eps = _num(r.get("estimated_eps"))          # context only
        cur_eps = _num(_prof_early.get("fwd_eps_cur"))    # the revisable number
        cur_rev = _num(r.get("estimated_revenue"))
        key = f"{tk}|{fp}|{fy}"
        rec = keys.get(key) or {"t": tk, "fp": fp, "fy": fy, "obs": [], "sv": 3}
        # Pre-v3 observations hold the STATIC calendar estimate. Diffing the new
        # moving consensus against a frozen baseline would manufacture a fake
        # revision, so drop that history and re-seed the key from FMP. Real
        # directions therefore appear from the SECOND v3 run onward.
        if rec.get("sv") != 3:
            rec = {"t": tk, "fp": fp, "fy": fy, "obs": [], "sv": 3}
        obs = rec["obs"]

        eps_rev_pct = eps_rev_recent = rev_rev_pct = baseline_date = None
        if obs:
            n_with_history += 1
            base, last = obs[0], obs[-1]
            baseline_date = base[0]
            b_eps, l_eps, b_rev = base[1], last[1], base[2]
            if cur_eps is not None and isinstance(b_eps, (int, float)) and b_eps:
                eps_rev_pct = round((cur_eps - b_eps) / abs(b_eps) * 100, 2)
            if cur_eps is not None and isinstance(l_eps, (int, float)) and l_eps:
                eps_rev_recent = round((cur_eps - l_eps) / abs(l_eps) * 100, 2)
            if cur_rev is not None and isinstance(b_rev, (int, float)) and b_rev:
                rev_rev_pct = round((cur_rev - b_rev) / abs(b_rev) * 100, 2)
        if not obs or obs[-1][0] != today:
            obs.append([today, cur_eps, cur_rev])
            rec["obs"] = obs[-MAX_OBS:]
        keys[key] = rec

        prof = fmp.get(tk) or {}
        growth = prof.get("fwd_eps_growth_pct")
        n_an = prof.get("n_analysts")
        strength = _strength(growth, eps_rev_pct, n_an)
        d2e = _days_between(r.get("date"), today)
        same_dir = (rev_rev_pct is not None and eps_rev_pct is not None
                    and (eps_rev_pct > 0) == (rev_rev_pct > 0))
        row = {
            "ticker": tk, "company": r.get("company"), "earnings_date": r.get("date"),
            "session": r.get("session"), "days_to_earnings": d2e,
            "fiscal_period": fp, "fiscal_year": fy, "importance": r.get("importance"),
            "current_eps_est": cur_eps, "baseline_eps_est": obs[0][1] if obs else None,
            "scheduled_eps_est": sched_eps,
            "consensus_source": "fmp_analyst_estimates_epsAvg",
            "eps_rev_pct": eps_rev_pct, "eps_rev_recent_pct": eps_rev_recent,
            "rev_rev_pct": rev_rev_pct, "revenue_confirms": same_dir,
            "baseline_date": baseline_date, "n_obs": len(obs),
            "fwd_eps_growth_pct": growth, "n_analysts": n_an,
            "dispersion_pct": prof.get("dispersion_pct"),
            "estimate_strength": strength,
            "direction": ("UP" if (eps_rev_pct or 0) > 0 else "DOWN" if (eps_rev_pct or 0) < 0 else None),
        }
        if growth is not None or eps_rev_pct is not None:
            strength_rows.append(row)
        if eps_rev_pct is not None and abs(eps_rev_pct) >= REV_THRESHOLD_PCT:
            signals.append(row)

    # prune / bound state
    live = {k: v for k, v in keys.items()
            if not v["obs"] or (_days_between(today, v["obs"][-1][0]) or 0) <= 5}
    if len(live) > MAX_KEYS:
        live = dict(sorted(live.items(), key=lambda kv: kv[1]["obs"][-1][0], reverse=True)[:MAX_KEYS])
    S3.put_object(Bucket=BUCKET, Key=STATE_KEY,
                  Body=json.dumps({"updated": datetime.now(timezone.utc).isoformat(), "keys": live}).encode(),
                  ContentType="application/json")

    up = sorted([s for s in signals if s["direction"] == "UP"], key=lambda s: s["eps_rev_pct"], reverse=True)
    down = sorted([s for s in signals if s["direction"] == "DOWN"], key=lambda s: s["eps_rev_pct"])
    # dedup strength rows by ticker (a name can have multiple fiscal periods); keep strongest
    best_by_tk = {}
    for s in sorted(strength_rows, key=lambda s: s["estimate_strength"], reverse=True):
        best_by_tk.setdefault(s["ticker"], s)
    dedup = list(best_by_tk.values())
    strength_leaders = sorted(dedup, key=lambda s: s["estimate_strength"], reverse=True)[:40]

    # picks: strong estimates within ~2mo of earnings (immediate via FMP), revision-confirmed when warmed
    picks = []
    for s in strength_leaders:
        if s["estimate_strength"] < 62:
            break
        if (s.get("importance") or 0) >= 2 and (s.get("days_to_earnings") or 999) <= 60:
            picks.append(s)
        if len(picks) >= 15:
            break
    top_picks = [{"ticker": s["ticker"], "score": s["estimate_strength"],
                  "eps_rev_pct": s["eps_rev_pct"], "fwd_eps_growth_pct": s["fwd_eps_growth_pct"],
                  "earnings_date": s["earnings_date"], "days_to_earnings": s["days_to_earnings"],
                  "revenue_confirms": s["revenue_confirms"]} for s in picks]

    status = "LIVE" if (len(fmp) > 0 or n_with_history >= 30) else "WARMING"
    # direction_map over ALL enriched rows (strength_rows), not the raw calendar:
    # prefer recent revision, then baseline revision, then strength-derived tilt.
    direction_map = {}
    for _r in strength_rows:
        _t = _r.get("ticker")
        if not _t: continue
        _v = _r.get("eps_rev_recent_pct")
        if _v is None: _v = _r.get("eps_rev_pct")
        if _v is None:
            _st = _r.get("estimate_strength")
            _v = (_st - 50) / 5.0 if isinstance(_st, (int, float)) else None
        if _v is None: continue
        direction_map[_t] = "UP" if _v > 0.5 else "DOWN" if _v < -0.5 else "FLAT"

    out = {
        "engine": "justhodl-estimate-revisions", "version": "3.1.0",
        "generated_at": datetime.now(timezone.utc).isoformat(), "status": status,
        "thesis": "FMP depth (forward-EPS growth, analyst coverage, dispersion — day 1) "
                  "fused with Benzinga freshness (timely current estimate) and self-built "
                  "daily snapshots (true revision deltas that accrue). estimate_strength "
                  "works immediately; revision deltas refine it over time.",
        "horizon_days": HORIZON_DAYS, "n_tracked": len(rows),
        "direction_map": direction_map,
        "n_fmp_enriched": len(fmp), "n_with_history": n_with_history, "n_state_keys": len(live),
        "estimate_strength_leaders": strength_leaders,
        "upward_revisions": up[:40], "downward_revisions": down[:30],
        "top_picks": top_picks,
        "by_ticker": {tk: dict(row, revision_kind=("same_fiscal_snapshot" if row.get("eps_rev_pct") is not None else None),
                               growth_kind=("fy2_vs_fy1" if row.get("fwd_eps_growth_pct") is not None else None))
                      for tk, row in best_by_tk.items()},
        "data_source": "FMP analyst-estimates (depth) + Benzinga consensus (freshness, via Massive)",
        "caveats": [
            "estimate_strength available day 1 from FMP forward consensus; revision deltas accrue from daily snapshots.",
            "fwd_eps_growth_pct = next-FY vs current-FY consensus EPS slope — NOT a revision.",
            "eps_rev_pct = same-fiscal estimate vs our prior snapshot. Joiners must not mix the two.",
            "by_ticker carries every FMP-enriched name (not only the 40-leader lists).",
            "Tiny-estimate names can show large swings; importance + analyst-coverage filter.",
            "Picks logged to the harvester and graded vs SPY before any engine trusts them.",
        ],
        "elapsed_s": round(time.time() - t0, 1),
    }
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json", CacheControl="public, max-age=900")
    return {"statusCode": 200, "body": json.dumps({
        "status": status, "n_tracked": len(rows), "n_fmp_enriched": len(fmp),
        "n_with_history": n_with_history, "n_up": len(up), "n_down": len(down),
        "n_strength_leaders": len(strength_leaders), "n_picks": len(top_picks),
        "elapsed_s": out["elapsed_s"]})}

# Same existing provider scope; full target identities replace heuristic rankings.
import hashlib
from pathlib import Path
import urllib.parse
from estimate_observations import CONTRACT, strict, number, day, clock, envelope, dossier, calendar_capture, calendar_projection, fmp_calendar_capture, fmp_calendar_windows, FMP_CALENDAR_ENDPOINT
from benzinga import _key as _calendar_key
# Bank rung (2026-10-26; Khalid: the reviewed-contract engines each as a separate reviewed change).  The SAME FMP URL is
# first asked of the warehouse bank (aws/shared/bank_originals -> fmp_bankfirst.answer: FMP's own shape, only when the
# bank's table is fresh for that family).  A bank original is retained exactly like a live one and labelled as what it is:
# the bank's copy of the provider response at the bank's pull time (`bank.pulled_at`), received by this engine at
# `received_at`.  It is admitted only when that vintage is later than the previous publication's retained original for the
# same symbol (older content would read as a reversal); otherwise, and whenever the bank has no answer, the live rung runs
# exactly as before.  The forward calendar (Polygon/Benzinga) is never banked.  The live transport bounds declared in
# `estimate_transport` are unchanged; the bank rung is a non-network acquisition declared separately in `bank_rung`.
try:
    import bank_originals
except Exception:  # noqa: BLE001 - packaged from aws/shared with every engine; absent means no bank rung
    bank_originals = None


def _estimate_source_identity():
    directory=Path(__file__).resolve().parent
    return {name:{'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}
            for name in ('lambda_function.py','estimate_observations.py','benzinga.py','managed_secret.py')
            for raw in [(directory/name).read_bytes()]}


def _estimate_set_prior_receipts(previous_rows):
    """The vintage rule's baseline: receipt clock of the previous publication's unique retained original per symbol
    (the same unique-prior rule `dossier` compares against; no unique received prior -> no baseline -> any vintage)."""
    by_symbol={}
    for row in previous_rows or []:
        if isinstance(row,dict):by_symbol.setdefault(row.get('ticker'),[]).append(row)
    receipts={}
    for symbol,rows in by_symbol.items():
        a=rows[0].get('acquisition') if len(rows)==1 and isinstance(rows[0].get('acquisition'),dict) else None
        if a and a.get('status')=='received' and isinstance(a.get('received_at'),str):receipts[symbol]=a['received_at']
    globals()['_ESTIMATE_PRIOR_RECEIPTS']=receipts
    return receipts


def _estimate_prior_receipt(symbol):
    return (globals().get('_ESTIMATE_PRIOR_RECEIPTS') or {}).get(symbol)


def _estimate_bank_original(url,symbol):
    """Bank rung: (acquisition record, None) when the warehouse bank answers the SAME URL with a vintage newer than the
    previous retained original for this symbol; otherwise (None, bank_attempt) and the live rung runs unchanged.
    A bank record is the live record's shape (envelope) plus typed provenance: transport='warehouse_bank',
    network_attempted=False, bank={object, pulled_at, as_of} - pulled_at is the provider vintage, received_at the engine's receipt."""
    rung=globals().get('bank_originals')
    if rung is None:
        try:import bank_originals as rung
        except Exception:return None,{'status':'bank_rung_unavailable'}
    try:answer=rung.bank_original(url)
    except Exception as exc:return None,{'status':'bank_rung_error','error_type':type(exc).__name__}
    if not answer:return None,{'status':'no_bank_answer'}
    prior=_estimate_prior_receipt(symbol)
    if not rung.newer_than(answer['bank'],prior):
        return None,{'status':'bank_vintage_not_newer','bank':answer['bank'],'previous_received_at':prior}
    # received_at is THIS engine's receipt clock (bounded by the run), exactly as the live rung stamps its own receipt.
    try:record=envelope(answer['raw'],datetime.now(timezone.utc).isoformat())
    except Exception as exc:return None,{'status':'bank_answer_unshaped','error_type':type(exc).__name__,'bank':answer['bank']}
    record.update(transport='warehouse_bank',network_attempted=False,bank=answer['bank'])
    return record,None


def _estimate_bank_rung_identity():
    """bank_originals is packaged from aws/shared; it is not one of the four compiler files the transport acceptance
    pins, so its identity is declared here (None when the package does not carry it)."""
    from pathlib import Path as _Path
    here=globals().get('__file__')
    path=_Path(here).resolve().parent/'bank_originals.py' if here else None
    if path is None or not path.exists():return None
    raw=path.read_bytes();return {'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}


def _estimate_fetch(symbol):
    import re
    if not isinstance(symbol,str) or not re.fullmatch(r'[A-Z0-9][A-Z0-9.\-]{0,19}',symbol):
        return {'status':'invalid_symbol_not_requested'}
    url='https://financialmodelingprep.com/stable/analyst-estimates?symbol='+urllib.parse.quote_plus(symbol)+'&period=annual&limit=6'
    record,bank_attempt=_estimate_bank_original(url,symbol)
    if record is not None:return record
    if not FMP_KEY:return {'status':'credential_unavailable','bank_attempt':bank_attempt}
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self,req,fp,code,msg,headers,newurl):return None
    try:
        request=urllib.request.Request(url,headers={'User-Agent':'jh-rev/1','apikey':FMP_KEY})
        with urllib.request.build_opener(NoRedirect()).open(request,timeout=12) as response:raw=response.read(1024*1024+1)
        if len(raw)>1024*1024:raise ValueError('Complete response exceeds acquisition bound')
        # Never publish an echoed credential, including an error masquerading as data.
        if FMP_KEY.encode() in raw:raise ValueError('Credential echo')
        record=envelope(raw,datetime.now(timezone.utc).isoformat())
        record.update(transport='provider',network_attempted=True,bank_attempt=bank_attempt)
        return record
    except Exception as exc:
        code=getattr(exc,'code',None)
        return {'status':'rate_limited' if code==429 else 'authorization_unavailable' if code in (401,403) else 'unavailable',
                'http_status':code,'error_type':type(exc).__name__,'bank_attempt':bank_attempt}


def _estimate_calendar_fetch():
    """FMP earnings-calendar requests over the horizon, one per 7-day window (the Benzinga calendar behind Massive answers 403 since the
    plan ended); events are admitted by the declared universe document, whose whole bytes are identified."""
    from datetime import timedelta
    if not FMP_KEY:return {'status':'credential_unavailable'}
    today=datetime.now(timezone.utc).date();end=today+timedelta(days=HORIZON_DAYS)
    try:
        obj=S3.get_object(Bucket=BUCKET,Key=UNIVERSE_KEY)
        try:universe_raw=obj['Body'].read(64*1024*1024+1)
        finally:obj['Body'].close()
        if len(universe_raw)>64*1024*1024 or obj.get('ContentLength')!=len(universe_raw):raise ValueError('Whole universe document required')
    except Exception as exc:
        return {'status':'universe_unavailable','error_type':type(exc).__name__}
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self,req,fp,code,msg,headers,newurl):return None
    try:
        # FMP keeps only the latest dates when a response reaches its row cap, so the horizon is read in short windows.
        pages=[]
        for window_start,window_end in fmp_calendar_windows(today,end):
            url=FMP_CALENDAR_ENDPOINT+'?'+urllib.parse.urlencode({'from':window_start,'to':window_end})
            request=urllib.request.Request(url,headers={'User-Agent':'jh-rev/1','apikey':FMP_KEY})
            with urllib.request.build_opener(NoRedirect()).open(request,timeout=15) as response:raw=response.read(8*1024*1024+1)
            if len(raw)>8*1024*1024:raise ValueError('Complete calendar response exceeds acquisition bound')
            if FMP_KEY.encode() in raw:raise ValueError('Credential echo')
            pages.append((window_start,window_end,raw))
        return fmp_calendar_capture(pages,datetime.now(timezone.utc).isoformat(),today.isoformat(),end.isoformat(),universe_raw,UNIVERSE_KEY)
    except Exception as exc:
        code=getattr(exc,'code',None)
        return {'status':'rate_limited' if code==429 else 'authorization_unavailable' if code in (401,403) else 'unavailable',
                'http_status':code,'error_type':type(exc).__name__}


def _estimate_previous():
    try:obj=S3.get_object(Bucket=BUCKET,Key=OUT_KEY)
    except Exception as exc:
        if str(getattr(exc,'response',{}).get('Error',{}).get('Code')) in ('404','NoSuchKey'):return None,None,None
        raise
    try:raw=obj['Body'].read(32*1024*1024+1)
    finally:obj['Body'].close()
    if len(raw)>32*1024*1024 or obj.get('ContentLength')!=len(raw) or not obj.get('ETag'):raise ValueError('Whole previous publication required')
    parsed=strict(raw)
    if not isinstance(parsed,dict):raise ValueError('Previous publication is malformed')
    return parsed,raw,obj['ETag']


def _estimate_archive(raw):
    key='data/estimate-revisions/history/'+hashlib.sha256(raw).hexdigest()+'.json'
    try:S3.put_object(Bucket=BUCKET,Key=key,Body=raw,IfNoneMatch='*',ContentType='application/json',CacheControl='public, max-age=31536000, immutable')
    except Exception as exc:
        if str(getattr(exc,'response',{}).get('Error',{}).get('Code')) not in ('409','412','ConditionalRequestConflict','PreconditionFailed'):raise
    obj=S3.get_object(Bucket=BUCKET,Key=key)
    try:back=obj['Body'].read(len(raw)+1)
    finally:obj['Body'].close()
    if obj.get('ContentLength')!=len(raw) or back!=raw:raise ValueError('Immutable publication readback differs')
    return {'key':key,'sha256':hashlib.sha256(raw).hexdigest(),'bytes':len(raw)}


def lambda_handler(event=None,context=None):
    started=time.monotonic();checked=datetime.now(timezone.utc);today=checked.date().isoformat()
    previous,previous_raw,etag=_estimate_previous()
    if previous and previous.get('measurement_contract')==CONTRACT:
        stamp=clock(previous.get('generated_at'))
        if stamp is None or stamp>=checked:raise ValueError('Previous publication clock is invalid')
    calendar_acquisition=_estimate_calendar_fetch();calendar_evidence=calendar_projection(calendar_acquisition);calendar=calendar_evidence['rows']
    if not isinstance(calendar,list) or not calendar:raise ValueError('No complete received calendar; preserve previous output')
    def priority(pair):
        _,row=pair;row=row if isinstance(row,dict) else {};target=day(row.get('date'));importance=number(row.get('importance'));cap=number(row.get('market_cap'))
        return ((target-checked.date()).days if target else 999,-(importance if importance is not None else 0),-(cap if cap is not None else 0))
    selected=sorted(enumerate(calendar),key=priority)[:FMP_SEED_CAP]
    prior_by_symbol={}
    if previous and previous.get('measurement_contract')==CONTRACT:
        old_rows=previous.get('request_records')
        if not isinstance(old_rows,list):raise ValueError('Complete prior observation population required')
        for row in old_rows:
            if not isinstance(row,dict):raise ValueError('Invalid prior observation')
            prior_by_symbol.setdefault(row.get('ticker'),[]).append(row)
    # The bank rung's vintage baseline is the previous publication's unique retained original per symbol.
    _estimate_set_prior_receipts([row for rows in prior_by_symbol.values() for row in rows])
    acquisitions=[{'status':'not_attempted_runtime_rate_or_size_limit'} for _ in selected]
    def remaining():
        value=(context.get_remaining_time_in_millis()/1000 if context and hasattr(context,'get_remaining_time_in_millis') else 120-(time.monotonic()-started))
        return min(value,120-(time.monotonic()-started))
    # Bounded windows preserve the 10-thread maximum and declare every unattempted occurrence.
    with ThreadPoolExecutor(max_workers=10) as pool:
        for offset in range(0,len(selected),10):
            if remaining()<22:break
            jobs=[]
            for index in range(offset,min(offset+10,len(selected))):
                row=selected[index][1];symbol=row.get('ticker') if isinstance(row,dict) else None
                jobs.append((index,pool.submit(_estimate_fetch,symbol)))
            for index,future in jobs:acquisitions[index]=future.result()
            if any(acquisitions[index].get('status') in ('rate_limited','authorization_unavailable') for index,_ in jobs):break
            if sum(a.get('original_bytes',0) for a in acquisitions)>=4*1024*1024:break
    if not any(a.get('status')=='received' for a in acquisitions):raise ValueError('All estimate acquisitions failed; preserve previous output')
    n_bank=sum(a.get('status')=='received' and a.get('transport')=='warehouse_bank' for a in acquisitions)
    n_live=sum(a.get('status')=='received' and a.get('transport')!='warehouse_bank' for a in acquisitions)
    n_refused=sum((a.get('bank_attempt') or {}).get('status')=='bank_vintage_not_newer' for a in acquisitions)
    records=[]
    for request_index,((calendar_index,row),acquisition) in enumerate(zip(selected,acquisitions)):
        symbol=row.get('ticker') if isinstance(row,dict) else None
        old=prior_by_symbol.get(symbol,[])
        prior=old[0].get('acquisition') if len(old)==1 else None
        record=dossier(symbol,acquisition,today,prior)
        record.update(request_index=request_index,calendar_index=calendar_index)
        records.append(record)
    selected_indices={index for index,_ in selected}
    prior_ref=_estimate_archive(previous_raw) if previous_raw is not None else None
    out={'engine':'justhodl-estimate-revisions','version':'3.5.1','measurement_contract':CONTRACT,'source_files':_estimate_source_identity(),
         'generated_at':datetime.now(timezone.utc).isoformat(),'acquisition_started_at':checked.isoformat(),'checked_as_of':today,'status':'RESEARCH_ONLY',
         'estimate_transport':{'credential_location':'header','follow_redirects':False,'automatic_retries':False,'timeout_seconds':12,'max_response_bytes':1024*1024},
         'bank_rung':{'module':'bank_originals','module_identity':_estimate_bank_rung_identity(),
                      'rule':'warehouse original admitted only when its pulled_at is later than the previous retained original for the same request; the forward calendar is live',
                      'network_attempted':False,'n_bank_originals':n_bank,'n_live_originals':n_live,'n_vintage_refused':n_refused},
         'calendar_rows':calendar,'calendar_original_http_retained':True,'calendar_acquisition':calendar_acquisition,
         'calendar_evidence':{k:v for k,v in calendar_evidence.items() if k!='rows'},
         'calendar_transport':{'credential_location':'header','follow_redirects':False,'automatic_retries':False,'timeout_seconds':15,'max_response_bytes':8*1024*1024},
         'calendar_lineage':('Whole FMP earnings-calendar responses, one per 7-day window, admitted by declared universe membership and cap bucket; event date is not estimate target period'
                             if calendar_acquisition.get('endpoint')==FMP_CALENDAR_ENDPOINT else
                             'Whole single Benzinga response, explicit occurrence filtering and literal reported clocks; event date is not estimate target period'),
         'request_records':records,'not_selected_calendar_indices':[i for i in range(len(calendar)) if i not in selected_indices],
         'horizon_days':HORIZON_DAYS,'min_importance':MIN_IMPORTANCE,'request_limit':FMP_SEED_CAP,'n_tracked':len(calendar),
         'n_requested_occurrences':len(records),'n_fmp_enriched':sum(a.get('status')=='received' for a in acquisitions),
         'n_estimate_observations':sum(len(r['observations']) for r in records),'n_with_history':None,'n_state_keys':None,
         'previous_publication':prior_ref,'direction_map':{},'estimate_strength_leaders':[],
         'upward_revisions':[],'downward_revisions':[],'top_picks':[],'by_ticker':{},
         'call':None,'calls_eligible':False,'forecast_qualified':False,'sizing_eligible':False,'execution_eligible':False,
         'signals_logged':0,'notifications_sent':0,'private_state_read_or_written':False,
         'source_documentation':['https://site.financialmodelingprep.com/developer/docs/cycle-times'],
         'caveats':['Annual target dates remain separate from scheduled earnings events. Historical targets are retained, never relabelled forward.',
                    'Consensus changes require one matching target, reported issuer, currency and EPS basis across ordered received snapshots.',
                    'A consensus-average change does not verify a fixed analyst panel, corporate actions, first publication time or forecast edge.',
                    'Provider analyst estimates update weekly according to documentation; fetching daily does not make them daily observations.',
                    'Only one calendar response is requested. Every returned occurrence is retained; continuation pages, provider universe completeness and first-release availability remain unverified.',
                    'Reported calendar clocks are not market-session labels. Provider importance is subjective event importance, not forecast confidence.',
                    'From 3.5.0 the forward calendar is FMP\'s earnings calendar: FMP reports no event importance or session clock, so events are admitted by membership of data/universe.json in the mid, large or mega cap bucket and ranked by date, then market cap.',
                    'A warehouse-bank original (transport warehouse_bank) is the bank\'s copy of the provider response at the bank\'s pull time (bank.pulled_at), received by this engine at received_at; it is not a first release and is admitted only when newer than the previous retained original.'],
         'elapsed_s':round(time.monotonic()-started,2)}
    raw=json.dumps(out,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode('utf-8')
    if len(raw)>32*1024*1024:raise ValueError('Whole publication exceeds bound; preserve previous output')
    archived=_estimate_archive(raw)
    precondition={'IfMatch':etag} if etag else {'IfNoneMatch':'*'}
    S3.put_object(Bucket=BUCKET,Key=OUT_KEY,Body=raw,ContentType='application/json',CacheControl='public, max-age=900',**precondition)
    return {'statusCode':200,'body':json.dumps({'measurement_contract':CONTRACT,'n_tracked':len(calendar),'n_estimate_observations':out['n_estimate_observations'],'archive':archived})}
