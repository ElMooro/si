"""justhodl-brain-sync — mirrors the user's "brain" (investing philosophy, rules,
theses, reminders) from the Cloudflare KV store to S3 data/brain.json, so the
platform's engines (morning intelligence, AI brief, ask) can read what's on
Khalid's mind and weight the system toward what matters to him.

The brain is authored on /brain.html → stored in KV via the worker /brain route.
This Lambda fetches the public GET /brain and writes a clean S3 copy + a
pre-formatted text block the AI engines can drop straight into a prompt.

SCHEDULE: every 15 min.
"""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
import json, time
import urllib.request, os
from datetime import datetime, timezone
import boto3
from private_artifact import publish_private
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

REGION = "us-east-1"; BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/brain.json"
BRAIN_URL = "https://justhodl-data-proxy.raafouis.workers.dev/brain"
# audit 2026-09-08 INST-01: the Brain is private; this mirror reads it with the
# SERVICE role (X-JH-Service-Token = SSM /justhodl/api-admin/token), not by uid.
SERVICE_TOKEN_SSM = os.environ.get("SERVICE_TOKEN_SSM", "/justhodl/api-admin/token")
BRAIN_STORE = os.environ.get("BRAIN_STORE", "brain-930ffa48-60a1-4b11-8726-8848d1b827f9")
_svc_tok = None
def _service_token():
    global _svc_tok
    if _svc_tok:
        return _svc_tok
    v = os.environ.get("JH_SERVICE_TOKEN", "")
    if not v:
        try:
            v = boto3.client("ssm", region_name="us-east-1").get_parameter(Name=SERVICE_TOKEN_SSM, WithDecryption=True)["Parameter"]["Value"]
        except Exception as e:
            print("[brain-sync] service token unavailable: %s" % str(e)[:80]); v = ""
    _svc_tok = v
    return v
MODEL = "claude-haiku-4-5-20251001"
ANTHROPIC_KEY = os.environ.get("ANTHROPIC_KEY", "") or os.environ.get("ANTHROPIC_API_KEY", "")
s3 = boto3.client("s3", region_name=REGION)

CAT_LABEL = {"philosophy": "Philosophy", "rule": "Rule", "thesis": "Thesis",
             "macro": "Macro View", "watchlist": "Watchlist", "lesson": "Lesson",
             "reminder": "Reminder"}


def _llm(prompt, system, max_tokens):
    """Resilient completion for the brain's distillation. Routes via the shared
    llm_router (GLM-5.1 on Z.ai primary, Claude Sonnet fallback) so the directive
    and regime-read survive an Anthropic credit/outage (the historical failure
    mode: Anthropic 400 'credit balance too low' left the directive empty for the
    30+ engines that consume it). Falls back to a direct Anthropic call only if
    the router itself is unavailable. NOTE: the reason-tier sends the worldview to
    Z.ai, consistent with the existing reason-tier engines (e.g. cycle-clock)."""
    return None  # No-paid policy: no direct fallback or provider credential access.
    try:
        from llm_router import complete
        txt = complete(prompt, tier="reason", max_tokens=max_tokens, system=system)
        if txt and txt.strip():
            return txt
    except Exception as e:
        print(f"[brain-sync] router unavailable: {str(e)[:80]}")
    if not ANTHROPIC_KEY:
        return None
    try:
        body = {"model": MODEL, "max_tokens": max_tokens, "system": system,
                "messages": [{"role": "user", "content": prompt}]}
        req = urllib.request.Request("https://api.anthropic.com/v1/messages",
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json", "x-api-key": ANTHROPIC_KEY,
                     "anthropic-version": "2023-06-01"})
        r = json.loads(urllib.request.urlopen(req, timeout=30).read().decode())
        return "".join(b.get("text", "") for b in r.get("content", []) if b.get("type") == "text")
    except Exception as e:
        print(f"[brain-sync] direct anthropic err: {str(e)[:80]}")
        return None


def _ai_extract(notes_text):
    """Have the LLM READ the brain and produce a structured directive layer the
    engines can act on — real understanding, not keyword matching. Returns a dict
    with sector tilts, themes, hard rules, avoid-list, watched tickers, risk
    posture, and a one-paragraph 'investor profile'. Cached; only re-runs when
    the brain content hash changes (handled by caller)."""
    if not notes_text.strip():
        return None
    system = (
        "You are distilling an investor's personal notes into a STRUCTURED PROFILE that "
        "automated trading-signal engines will use to bias toward what this investor cares "
        "about. Read their notes and extract their actual investing worldview. "
        "Return STRICT JSON only, no prose: {"
        "\"investor_profile\": \"<2-3 sentence summary of how they think about markets>\", "
        "\"hard_rules\": [\"<imperative rules they live by, e.g. 'Do not treat QT ending as bullish'>\"], "
        "\"sector_tilts\": {\"<sector>\": \"<overweight|underweight|avoid> — <why>\"}, "
        "\"themes\": [\"<themes they're focused on, e.g. 'AI capex buildout', 'energy scarcity'>\"], "
        "\"watched_tickers\": [\"<tickers they explicitly track>\"], "
        "\"avoid\": [\"<things/sectors/setups they want to avoid>\"], "
        "\"risk_posture\": \"<aggressive|balanced|defensive> — <one line>\", "
        "\"signal_emphasis\": [\"<which signal types matter most to them: e.g. insider, buyback, capex, dislocation, macro>\"]}"
    )
    txt = _llm("INVESTOR NOTES:\n" + notes_text[:9000], system, 1800)
    if not txt:
        return None
    try:
        import re as _re
        txt = _re.sub(r"^```(?:json)?\s*|\s*```$", "", txt.strip())
        return json.loads(txt)
    except Exception:
        try:
            import re as _re
            m = _re.search(r"\{.*\}", txt, _re.DOTALL)
            if m:
                return json.loads(m.group(0))
        except Exception as e:
            print(f"[brain-sync] AI extract parse err: {str(e)[:80]}")
        return None


def read_prev():
    """Previous brain.json output (for hash-gating the AI extraction)."""
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=OUT_KEY)["Body"].read())
    except Exception:
        return {}


def read_json(key, default=None):
    """Read any S3 JSON file (used by the regime-read to pull live macro engines)."""
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception:
        return default or {}


def read_history():
    try:
        return (json.loads(s3.get_object(Bucket=BUCKET, Key="data/brain-history.json")["Body"].read()) or {}).get("history", [])
    except Exception:
        return []


def _regime_read(notes_text, regimes):
    """Top AI read: given the user's notes + the live regime, say where we are
    relative to THEIR thinking, and flag which of their notes to double-check
    (because conditions may have changed or a thesis may be playing out/breaking)."""
    if not notes_text.strip():
        return None
    system = (
        "You are the user's personal macro strategist & CIO. You've studied THEIR investing notes "
        "(their philosophy, frameworks, heroes, hard rules) and you see the LIVE market regime data. "
        "Speak in THEIR voice and framework. Return STRICT JSON only: {"
        "\"regime\": \"<2-4 word name of the current regime, e.g. 'Liquidity-drain / late-cycle' or 'Stagflationary risk-off'>\", "
        "\"headline\": \"<one punchy sentence: what regime we're in right now and the single biggest thing it means>\", "
        "\"assessment\": \"<3-5 sentences: connect the live data (rates, dollar, liquidity/plumbing, credit, crypto, bond-vol MOVE, the ECB dump-radar signals, and the conviction-basket VaR) to "
        "THEIR specific frameworks and notes. Reference their own thinking by name where it applies.>\", "
        "\"risk_assets\": \"<2-3 sentences: what should happen to risk assets (equities, crypto, credit) in THIS regime, "
        "per their playbook — up/down/chop, and why>\", "
        "\"invest_in\": [\"<4-8 specific, actionable ideas: assets/sectors/themes/tickers to favor NOW given the regime + "
        "their philosophy — e.g. 'Gold & gold miners (currency-debasement hedge)', 'Long-duration Treasuries if growth rolls over', "
        "'Quality compounders with pricing power', 'BTC on dips — post-halving + debasement'. Be concrete.>\"], "
        "\"avoid\": [\"<2-4 things to avoid/reduce in this regime per their rules>\"], "
        "\"alignment\": \"<aligned|mixed|at-odds — is the current tape with or against how they're positioned/thinking?>\", "
        "\"recheck_notes\": [\"<verbatim-ish snippets of THEIR notes to revisit NOW because a thesis is triggering "
        "or conditions changed — max 4>\"]}"
        " Ground everything in their actual notes + the live data. Be decisive, not hedged. This is research, not advice."
    )
    prompt = (f"LIVE MARKET REGIME DATA:\n{json.dumps(regimes, default=str)}\n\n"
              f"THEIR INVESTING NOTES (their worldview):\n{notes_text[:14000]}")
    txt = _llm(prompt, system, 2500)
    if not txt:
        return {"_error": "no LLM provider available (Anthropic credit-exhausted + Z.ai unreachable)"}
    import re as _re
    cleaned = _re.sub(r"^```(?:json)?\s*|\s*```$", "", txt.strip())
    try:
        return json.loads(cleaned)
    except Exception:
        m = _re.search(r"\{.*\}", cleaned, _re.DOTALL)
        if m:
            try:
                return json.loads(m.group(0))
            except Exception:
                pass
        return {"_parse_failed": True, "raw": cleaned[:200]}


def lambda_handler(event=None, context=None):
    t0 = time.time()
    try:
        req = urllib.request.Request(BRAIN_URL + "?sync=1&uid=" + BRAIN_STORE,
                                     headers={"User-Agent": "JustHodl-BrainSync/1.0", "X-JH-Service-Token": _service_token()})
        d = json.loads(urllib.request.urlopen(req, timeout=15).read().decode())
    except Exception as e:
        print(f"[brain-sync] fetch err: {str(e)[:80]}")
        return {"statusCode": 502, "body": "fetch failed"}

    notes = d.get("notes") or []
    # A written-out YouTube video is somebody else's talk (2026-12-27): it is tested as an idea, but it is never his view, rule or theme.
    notes = [n for n in notes if not (isinstance(n, dict) and n.get("kind") == "video")]
    # newest first; pinned float to top
    notes = sorted(notes, key=lambda n: (0 if n.get("pinned") else 1, -(n.get("created") or 0)))
    # Strip broken surrogate/un-encodable chars (from emojis/OCR) that crash .encode()
    def _clean(s):
        try:
            return str(s or "").encode("utf-8", "ignore").decode("utf-8", "ignore")
        except Exception:
            return ""
    for _n in notes:
        if isinstance(_n, dict) and "text" in _n:
            _n["text"] = _clean(_n["text"])

    # Pre-format a compact prompt block the AI engines can inject directly.
    pinned = [n for n in notes if n.get("pinned")]
    lines = []
    if pinned:
        lines.append("PINNED PRINCIPLES (highest priority — always honor these):")
        for n in pinned:
            lines.append(f"  • [{CAT_LABEL.get(n.get('cat'), n.get('cat'))}] {n.get('text','').strip()}")
        lines.append("")
    by_cat = {}
    for n in notes:
        if n.get("pinned"):
            continue
        by_cat.setdefault(n.get("cat", "reminder"), []).append(n)
    for cat in ["philosophy", "rule", "thesis", "macro", "watchlist", "lesson", "reminder"]:
        items = by_cat.get(cat)
        if items:
            lines.append(f"{CAT_LABEL.get(cat, cat).upper()}:")
            for n in items[:12]:
                lines.append(f"  • {n.get('text','').strip()}")
            lines.append("")
    prompt_block = "\n".join(lines).strip()

    # The brain is a KNOWLEDGE layer, not a watchlist. It deliberately does NOT
    # emit a ticker list: engines must never suggest or bias toward a name just
    # because it appears in the notes. The brain fuses the user's frameworks,
    # rules, methodology and risk lens (directive + prompt_block); engines apply
    # that knowledge to names they surface through their own analysis. (Removed
    # the old UPPERCASE-token regex, which also mis-read words like ADD/ACT/ABOVE
    # as tickers.)

    # ── SMART layer: AI-extracted structured directive (hash-gated so we only
    # spend a Claude call when the brain actually changes) ──
    import hashlib
    # 16k notes is far more than the AI needs (and too big to process). Use pinned
    # notes (always) + the most recent ~400 for the worldview/regime distillation.
    _pinned_notes = [n for n in notes if n.get("pinned")]
    _recent_notes = [n for n in notes if not n.get("pinned")][:400]
    _ai_notes = _pinned_notes + _recent_notes
    all_text = "\n".join(f"[{'PINNED ' if n.get('pinned') else ''}{n.get('cat')}] {n.get('text','')}" for n in _ai_notes)
    content_hash = hashlib.sha256(all_text.encode()).hexdigest()[:16]
    directive = None
    prev = read_prev()
    directive_changed = False
    # ── MONTHLY enhancement cadence ──────────────────────────────────────
    # The brain's expensive AI distillation (directive + regime-read) is what
    # actually enhances the 30+ downstream engines. By design it runs ONCE A
    # MONTH — not on every note change — so engines get a stable monthly
    # worldview instead of churning. The cheap note/prompt_block sync still
    # refreshes each run. Override on demand with invoke payload {"force": true}.
    force = bool((event or {}).get("force"))
    def _days_since(iso):
        try:
            return (datetime.now(timezone.utc) - datetime.fromisoformat(iso)).days
        except Exception:
            return 9999
    last_distill_at = prev.get("last_distill_at")
    distill_due = (
        force
        or not prev.get("directive")            # never distilled yet
        or not last_distill_at
        or _days_since(last_distill_at) >= 28    # ~monthly
    )
    if notes and distill_due:
        directive = _ai_extract(all_text)
        directive_changed = bool(directive)
    else:
        directive = prev.get("directive")  # reuse — not due for monthly refresh

    # Top AI regime read vs the user's notes (refresh when notes change OR every
    # run if absent — regimes shift even when notes don't, but cap cost by only
    # recomputing on content change or if missing). We refresh it each run since
    # the live regime moves; it's one cheap call.
    regime_read = prev.get("regime_read")
    if notes and distill_due:
        # Pull live macro series so the regime-read reasons from real data, not vibes.
        def _fred_latest(series):
            try:
                u = f"https://api.stlouisfed.org/fred/series/observations?series_id={series}&api_key={managed_secret(('FRED_API_KEY', 'FRED_KEY'), ('/justhodl/fred/api-key',))}&file_type=json&sort_order=desc&limit=1"
                d = json.loads(urllib.request.urlopen(u, timeout=8).read().decode())
                return float(d["observations"][0]["value"])
            except Exception:
                return None
        regimes = {
            "bond_vol": (read_json("data/bond-vol.json") or {}).get("regime"),
            "funding_plumbing": {k: (read_json("data/funding-plumbing.json") or {}).get(k) for k in ["regime", "balance_sheet_direction", "qt_ended_not_qe"]},
            "crypto_dump_risk": {k: (read_json("data/crypto-cycle-risk.json") or {}).get(k) for k in ["risk_level", "dump_risk_score"]},
            "us10y_yield": _fred_latest("DGS10"),
            "us2y_yield": _fred_latest("DGS2"),
            "real_10y_yield_TIPS": _fred_latest("DFII10"),
            "10y_breakeven_inflation": _fred_latest("T10YIE"),
            "dollar_index_DTWEXBGS": _fred_latest("DTWEXBGS"),
            "hy_credit_spread_OAS": _fred_latest("BAMLH0A0HYM2"),
            "fed_funds_rate": _fred_latest("DFF"),
            # ── NEW institutional signals (so the regime-read reasons from them) ──
            "move_index_bond_vol": {k: (read_json("data/move-index.json") or {}).get(k) for k in ["level", "regime", "percentile"]},
            "ecb_dump_radar": {
                "headline": (read_json("data/ecb-derived.json") or {}).get("headline"),
                "n_flashing": (read_json("data/ecb-derived.json") or {}).get("n_flashing"),
                "signals": {k: (v or {}).get("signal") for k, v in ((read_json("data/ecb-derived.json") or {}).get("indicators") or {}).items()},
            },
            "conviction_basket_var": {k: (read_json("data/basket-var.json") or {}).get(k) for k in ["var_1d_95_pct", "cvar_1d_95_pct", "basket_beta_spy", "vol_annual_pct"]},
            "as_of": datetime.now(timezone.utc).date().isoformat(),
        }
        regime_read = _regime_read(all_text, regimes)

    # ── TRACK: keep a history of how the brain/worldview evolves over time, so
    # the system can show what changed and when, and prove it's applying the
    # latest thinking. Only appends a snapshot when the content actually changes. ──
    if directive_changed:
        try:
            hist = read_history()
            hist.append({
                "at": datetime.now(timezone.utc).isoformat(),
                "content_hash": content_hash,
                "n_notes": len(notes), "n_pinned": len(pinned),
                "investor_profile": (directive or {}).get("investor_profile"),
                "hard_rules": (directive or {}).get("hard_rules"),
                "themes": (directive or {}).get("themes"),
                "sector_tilts": (directive or {}).get("sector_tilts"),
                "risk_posture": (directive or {}).get("risk_posture"),
            })
            hist = hist[-200:]
            s3.put_object(Bucket=BUCKET, Key="data/brain-history.json",
                          Body=json.dumps({"history": hist}, default=str).encode(),
                          ContentType="application/json", CacheControl="private, no-store")
        except Exception as e:
            print(f"[brain-sync] history write err: {str(e)[:60]}")

    # ops 4264: heartbeat -- history appends only on directive change, but
    # the doc itself must stay fresh ("checked, nothing new" is real info).
    try:
        _h = read_history()
        s3.put_object(Bucket=BUCKET, Key="data/brain-history.json",
                      Body=json.dumps({"history": _h,
                                       "last_checked": datetime.now(timezone.utc).isoformat(),
                                       "directive_changed_this_run": directive_changed,
                                       "note": "entries append only when the directive changes"},
                                      default=str).encode(),
                      ContentType="application/json", CacheControl="private, no-store")
    except Exception as _e:
        print(f"[brain-sync] heartbeat err: {str(_e)[:60]}")

    out = {
        "engine": "brain-sync", "version": "2.1",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source_updated_at": d.get("updated_at"),
        "content_hash": content_hash,
        "n_notes": len(notes), "n_pinned": len(pinned),
        "notes": notes,
        "prompt_block": prompt_block,
        "directive": directive,                # ← the smart, structured worldview
        "regime_read": regime_read,            # ← the actionable regime + buy-list (was missing from output!)
        "directive_changed_this_run": directive_changed,
        "last_distill_at": (datetime.now(timezone.utc).isoformat()
                            if (notes and distill_due) else last_distill_at),
        "distill_cadence": "monthly (force=true to override)",
        "applied_by": ["morning-intelligence", "ask", "best-setups (brain-aligned)",
                       "devils-advocate (rule checks)", "my-brief", "position-sizer (risk posture)"],
        "categories": {CAT_LABEL.get(k, k): len(v) for k, v in by_cat.items()},
    }
    s3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json", CacheControl="private, no-store")
    # audit-20260909-private-artifacts-v1: owner UI uses an authenticated mirror.
    publish_private("brain", out)
    publish_private("brain-history", {"history": read_history(), "last_checked": out["generated_at"]})
    direc = directive if isinstance(directive, dict) else {}
    constitution = {
        "engine": "brain-sync",
        "schema_version": "1.0",
        "version": "2.1",
        "generated_at": out["generated_at"],
        "content_hash": content_hash,
        "n_notes": len(notes),
        "n_pinned": len(pinned),
        "investor_profile": direc.get("investor_profile"),
        "hard_rules": direc.get("hard_rules") or [],
        "themes": direc.get("themes") or [],
        "sector_tilts": direc.get("sector_tilts") or {},
        "risk_posture": direc.get("risk_posture"),
        "signal_emphasis": direc.get("signal_emphasis") or [],
        "avoid": direc.get("avoid") or [],
        "regime_read": regime_read if isinstance(regime_read, dict) else None,
        "distill_cadence": out.get("distill_cadence"),
        "note": "Fleet constitution — PRIVATE artifact. Engines read it via IAM; the owner reads it "
                "signed-in via /private-artifact?kind=brain-constitution. Never served anonymously.",
    }
    # audit 2026-09-08 Brain boundary: the constitution is model prose distilled from private
    # notes (hard rules, tilts, posture, avoid list). It stays IAM-readable on S3 and is denied
    # anonymously at the edge — consumers (position-sizer, ask, ai) already read it with boto3.
    s3.put_object(Bucket=BUCKET, Key="data/brain-constitution.json",
                  Body=json.dumps(constitution, default=str).encode(),
                  ContentType="application/json",
                  CacheControl="private, no-store")
    publish_private("brain-constitution", constitution)
    print(f"[brain-sync] DONE {round(time.time()-t0,1)}s — {len(notes)} notes ({len(pinned)} pinned), "
          f"directive={'fresh' if (directive and prev.get('content_hash') != content_hash) else 'cached' if directive else 'none'}")
    return {"statusCode": 200, "body": json.dumps({"n_notes": len(notes), "n_pinned": len(pinned)})}
