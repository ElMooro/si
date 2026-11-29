"""CFTC positioning - the COT desk - read from the warehouse.

justhodl-cot-extremes-scanner 3.0.0 (2026-11-28).

Two publications from one read of the warehouse's CFTC bank (data/warm/cftc/history/, kept by
justhodl-cftc-full-datasets):

  cot/extremes/current.json, cot/history/<contract>.json
        the v2 publication, to the figure: the same universe, the same arithmetic (cot_data.py, untouched), the same
        schema. Its readers (the alert router, the signal logger) and the first page read it as before.
  data/cot-desk.json, data/cot-desk/<id>.json
        the desk (cot_desk.py): every market in the newest report, every trader group, five windows, flows, flips,
        crowding, open interest, concentration, the price beside it, dollars, what followed past extremes.

What 3.0.0 changed, and why:
  * Until now this engine asked the CFTC itself. It reads the warehouse only; no request leaves it.
  * It ran once a week, 19:00 UTC on Friday - before the CFTC publishes (3:30 pm New York, 19:30 or 20:30 UTC). So
    every run read the report of the week before, already 10 days old, and the publication's own 10-day rule then
    withheld every rank from Saturday on. It now runs once a day after the bank, so a report is read the evening it
    is published (and on whichever day a holiday moves it to).
  * A category cluster is sent to Telegram once per report, not once per run.

The audit_refresh mode publishes public research only and cannot notify.
All observations are current provider vintage, not point-in-time releases.

Events: {} a normal run | {"mode": "audit_refresh"} no notification | {"contract": "ES"} one contract of the v2
universe, nothing written | {"dry_run": true} everything computed, nothing written, nothing sent | {"desk": false}
the v2 publication only.
"""
import hashlib
import json
import re
import time
import urllib.request
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone, timedelta

import boto3
from botocore.config import Config
from cot_data import parse_rows, summarize, FIELDS, POSITIONING_BASIS
import cot_calendar
import cot_desk
import cot_warehouse

REGION = "us-east-1"
BUCKET = "justhodl-dashboard-live"
ENGINE = "justhodl-cot-extremes-scanner"
VERSION = "3.1.0"
SCHEMA = "cot-extremes.v2"
HISTORY_SCHEMA = "cot-history.v2"
DESK_KEY = "data/cot-desk.json"
MARKET_PREFIX = "data/cot-desk/"
STATE_KEY = MARKET_PREFIX + "state.json"
HISTORY_WEEKS = 264
HISTORY_LIMIT = 280
TG_TOKEN_PARAM = "/justhodl/telegram/bot_token"
TG_CHAT_ID_PARAM = "/justhodl/telegram/chat_id"
CLIENT_CONFIG = Config(connect_timeout=5, read_timeout=20, retries={"max_attempts": 2}, max_pool_connections=24)
s3 = boto3.client("s3", region_name=REGION, config=CLIENT_CONFIG)
ssm = boto3.client("ssm", region_name=REGION, config=CLIENT_CONFIG)
FINANCIAL_CATS = {"equity_index", "treasury", "currency", "volatility"}
_BANK = {"panel": None, "status": "NOT_LOADED"}

COT_CONTRACTS = {
    "ES": {"name": "S&P 500 E-Mini",     "cftc_code": "13874A", "category": "equity_index"},
    "NQ": {"name": "NASDAQ 100 E-Mini",  "cftc_code": "209742", "category": "equity_index"},
    "YM": {"name": "Dow Jones E-Mini",   "cftc_code": "124603", "category": "equity_index"},
    "RTY":{"name": "Russell 2000 E-Mini","cftc_code": "239742", "category": "equity_index"},
    "VX": {"name": "VIX Futures",        "cftc_code": "1170E1", "category": "volatility"},
    "ZB": {"name": "30-Year T-Bond",     "cftc_code": "020601", "category": "treasury"},
    "ZN": {"name": "10-Year T-Note",     "cftc_code": "043602", "category": "treasury"},
    "ZF": {"name": "5-Year T-Note",      "cftc_code": "044601", "category": "treasury"},
    "ZT": {"name": "2-Year T-Note",      "cftc_code": "042601", "category": "treasury"},
    "6E": {"name": "Euro FX",            "cftc_code": "099741", "category": "currency"},
    "6J": {"name": "Japanese Yen",       "cftc_code": "097741", "category": "currency"},
    "6B": {"name": "British Pound",      "cftc_code": "096742", "category": "currency"},
    "6C": {"name": "Canadian Dollar",    "cftc_code": "090741", "category": "currency"},
    "6S": {"name": "Swiss Franc",        "cftc_code": "092741", "category": "currency"},
    "DX": {"name": "US Dollar Index",    "cftc_code": "098662", "category": "currency"},
    "CL": {"name": "Crude Oil WTI",      "cftc_code": "067651", "category": "energy"},
    "NG": {"name": "Natural Gas",        "cftc_code": "023651", "category": "energy"},
    "RB": {"name": "RBOB Gasoline",      "cftc_code": "111659", "category": "energy"},
    "HO": {"name": "Heating Oil",        "cftc_code": "022651", "category": "energy"},
    "GC": {"name": "Gold",               "cftc_code": "088691", "category": "metals"},
    "SI": {"name": "Silver",             "cftc_code": "084691", "category": "metals"},
    "HG": {"name": "Copper",             "cftc_code": "085692", "category": "metals"},
    "PL": {"name": "Platinum",           "cftc_code": "076651", "category": "metals"},
    "ZC": {"name": "Corn",               "cftc_code": "002602", "category": "agriculture"},
    "ZS": {"name": "Soybeans",           "cftc_code": "005602", "category": "agriculture"},
    "ZW": {"name": "Wheat",              "cftc_code": "001602", "category": "agriculture"},
    "CT": {"name": "Cotton",             "cftc_code": "033661", "category": "agriculture"},
    "KC": {"name": "Coffee",             "cftc_code": "083731", "category": "agriculture"},
    "SB": {"name": "Sugar",              "cftc_code": "080732", "category": "agriculture"},
}


def strict_json(raw):
    def invalid(_):
        raise ValueError("NONFINITE_JSON")
    return json.loads(raw, parse_constant=invalid)


def load_bank(universe):
    """The warehouse's CFTC bank as a panel, with the v2 universe's contracts kept whatever week they last reported.

    -> (panel or None, status). A status other than LOADED means every contract reports BANK_UNAVAILABLE."""
    codes = {info["cftc_code"] for info in universe.values()}
    try:
        return cot_warehouse.load_panel(s3, BUCKET, extra={report: codes for report in cot_warehouse.REPORTS}), "LOADED"
    except cot_warehouse.Unavailable as exc:
        return None, str(exc)
    except Exception as exc:                         # noqa: BLE001 - the kind only; text can carry a key name
        return None, "BANK_READ_FAILED_" + type(exc).__name__


def load_universe():
    contracts = {name: dict(info) for name, info in COT_CONTRACTS.items()}
    status = "BASE_ONLY_EXTENSION_UNAVAILABLE"
    try:
        response = s3.get_object(Bucket=BUCKET, Key="cot/universe-ext.json")
        raw = response["Body"].read(262145)
        if len(raw) > 262144:
            raise ValueError("UNIVERSE_LIMIT")
        ext = strict_json(raw).get("contracts")
        if not isinstance(ext, dict) or len(ext) > 100:
            raise ValueError("UNIVERSE_SCHEMA")
        codes = {item["cftc_code"] for item in contracts.values()}
        rejected = 0
        for root, spec in ext.items():
            if not isinstance(root, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,16}", root) or not isinstance(spec, dict):
                rejected += 1
                continue
            code = spec.get("cftc_code")
            if not isinstance(code, str) or not re.fullmatch(r"[A-Za-z0-9]{6}", code):
                rejected += 1
                continue
            if code in codes or root in contracts:
                continue
            category = spec.get("category", "watchlist")
            name = spec.get("name", root)
            if not isinstance(name, str) or not isinstance(category, str) or not re.fullmatch(r"[a-z_]{1,32}", category):
                rejected += 1
                continue
            contracts[root] = {"name": name[:80], "cftc_code": code, "category": category}
            codes.add(code)
        status = "LOADED" if not rejected else "PARTIAL_INVALID_EXTENSION_ROWS"
    except Exception:
        pass
    return contracts, status


def fetch_history(info, deadline):
    """A contract's whole current-vintage sample from the warehouse; never splice different report types.

    v1 history can contain synthesized zeros from incorrect API field names. It is not reused: the sample is built
    from the CFTC bank's own rows every run, which also prevents a fallback report from being merged into another
    trader classification's percentile distribution. Statuses are v2's; FETCHED means read whole from the bank.
    """
    code = info["cftc_code"]
    if not re.fullmatch(r"[A-Za-z0-9]{6}", code):
        return [], None, "INVALID_CONTRACT_CODE"
    panel = _BANK["panel"]
    if panel is None:
        return [], None, "BANK_UNAVAILABLE"
    now = datetime.now(timezone.utc)
    since = (now - timedelta(weeks=HISTORY_WEEKS)).strftime("%Y-%m-%d")
    preferred = "tff" if info["category"] in FINANCIAL_CATS else "disagg"
    for report_type in (preferred, "legacy"):
        if time.monotonic() >= deadline:
            return [], None, "RUN_DEADLINE_REACHED"
        records = cot_warehouse.records(panel, report_type, code, FIELDS[report_type], since)[:HISTORY_LIMIT]
        if not records:
            continue
        try:
            history = parse_rows(records, report_type, code, now.date())
        except ValueError:
            continue
        # Retain invalid observations explicitly; they withhold the rank.
        # A successful preferred response is never silently substituted.
        return history, report_type, "FETCHED"
    return [], None, "PROVIDER_UNAVAILABLE"


def put_s3_json(key, body, cache="public, max-age=3600"):
    s3.put_object(Bucket=BUCKET, Key=key,
                  Body=json.dumps(body, allow_nan=False, separators=(",", ":")).encode(),
                  ContentType="application/json", CacheControl=cache)


def maintain_history(contract, info, deadline):
    history, report_type, status = fetch_history(info, deadline)
    document = {"schema_version": HISTORY_SCHEMA, "engine": ENGINE, "contract": contract,
                "name": info["name"], "category": info["category"], "cftc_code": info["cftc_code"],
                "report_type": report_type, "positioning_basis": POSITIONING_BASIS.get(report_type),
                "history": history, "refresh_status": status,
                "last_updated": datetime.now(timezone.utc).isoformat(),
                "vintage_basis": "CURRENT_PROVIDER_VINTAGE", "point_in_time_certified": False,
                "execution_eligible": False, "archive_status": "NOT_WRITTEN"}
    if history and _BANK.get("dry"):
        document["archive_status"] = "NOT_WRITTEN_DRY_RUN"
    elif history:
        document["archive_status"] = "PUBLISHED"
        try:
            put_s3_json("cot/history/" + contract + ".json", document)
        except Exception:
            document["archive_status"] = "UNAVAILABLE"
    return document


def send_telegram(message):
    try:
        token = ssm.get_parameter(Name=TG_TOKEN_PARAM, WithDecryption=True)["Parameter"]["Value"]
        chat_id = ssm.get_parameter(Name=TG_CHAT_ID_PARAM)["Parameter"]["Value"]
        data = urllib.parse.urlencode({"chat_id": chat_id, "text": message}).encode()
        request = urllib.request.Request("https://api.telegram.org/bot" + token + "/sendMessage", data=data)
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status == 200
    except Exception:
        return False


def read_state():
    """The desk's small state: when each report was first read, each market document's hash, the last report a
    cluster was sent for. A missing or unreadable state is an empty one."""
    try:
        doc = strict_json(s3.get_object(Bucket=BUCKET, Key=STATE_KEY)["Body"].read(4_000_000))
    except Exception:                                # noqa: BLE001
        doc = None
    doc = doc if isinstance(doc, dict) else {}
    for key in ("first_seen", "hashes"):
        if not isinstance(doc.get(key), dict):
            doc[key] = {}
    return doc


def desk_stage(panel, now, state, dry):
    """Build and publish the desk. -> a short summary. Market documents are written only when their content changed."""
    started = time.monotonic()
    prices = cot_warehouse.load_prices(s3, BUCKET)
    desk, docs = cot_desk.build(panel, prices, now.date())
    report = desk["report_date"]
    state["first_seen"].setdefault(report, now.isoformat(timespec="seconds"))
    state["first_seen"] = dict(sorted(state["first_seen"].items())[-60:])
    desk.update(engine=ENGINE, version=VERSION, generated_at=now.isoformat(), first_read_at=state["first_seen"][report],
                execution_eligible=False, calibration_status="DESCRIPTIVE_UNCALIBRATED", market_prefix=MARKET_PREFIX)
    bodies = {mid: json.dumps(doc, allow_nan=False, separators=(",", ":")).encode() for mid, doc in docs.items()}
    hashes = {mid: hashlib.sha256(body).hexdigest()[:20] for mid, body in bodies.items()}
    changed = [mid for mid in bodies if state["hashes"].get(mid) != hashes[mid]]
    if not dry:
        def put(mid):
            s3.put_object(Bucket=BUCKET, Key=MARKET_PREFIX + mid + ".json", Body=bodies[mid], ContentType="application/json", CacheControl="public, max-age=900")
        with ThreadPoolExecutor(max_workers=16) as pool:
            list(pool.map(put, changed))
        put_s3_json(DESK_KEY, desk, cache="public, max-age=300")
    state["hashes"] = hashes
    out = {"report_date": report, "markets": len(desk["markets"]), "leaders": desk["summary"]["leaders"], "priced": sum(1 for m in desk["markets"] if m["px"]),
           "high": desk["summary"]["high"], "low": desk["summary"]["low"],
           "market_documents_written": 0 if dry else len(changed), "market_documents_changed": len(changed),
           "desk_bytes": len(json.dumps(desk, allow_nan=False, separators=(",", ":"))), "seconds": round(time.monotonic() - started, 1)}
    print("[cot] desk " + json.dumps(out, separators=(",", ":")))
    return out, desk


def lambda_handler(event=None, context=None):
    event = event if isinstance(event, dict) else {}
    now = datetime.now(timezone.utc)
    dry = bool(event.get("dry_run"))
    universe, universe_status = load_universe()
    selection = event.get("contract")
    if selection is not None and (not isinstance(selection, str) or selection not in universe):
        return {"statusCode": 400, "body": json.dumps({"error": "UNKNOWN_CONTRACT"})}
    contracts = {selection: universe[selection]} if selection else universe
    remaining = context.get_remaining_time_in_millis() / 1000 if context else 300
    deadline = time.monotonic() + max(0, remaining - 50)
    _BANK["panel"], _BANK["status"] = load_bank(universe)
    def process(item):
        contract, info = item
        try:
            document = maintain_history(contract, info, deadline)
            return contract, document, summarize(contract, info, document, now.date())
        except Exception:
            document = {"schema_version": HISTORY_SCHEMA, "engine": ENGINE, "contract": contract,
                        "history": [], "refresh_status": "CONTRACT_PROCESSING_FAILED",
                        "archive_status": "NOT_WRITTEN", "execution_eligible": False,
                        "point_in_time_certified": False}
            return contract, document, summarize(contract, info, {}, now.date())
    if dry:
        _BANK["dry"] = True
    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(process, contracts.items()))
    finally:
        _BANK.pop("dry", None)
    histories = {contract: doc for contract, doc, row in results}
    snapshots = [row for contract, doc, row in results]
    snapshots.sort(key=lambda row: (row["status"] != "ok", -abs((row.get("percentile") or 0) - 50), row["contract"]))
    clusters = {}
    for row in snapshots:
        if row["status"] == "ok" and row.get("extreme"):
            # Different dated observations cannot form one synchronized cluster.
            key = (row["category"], row["extreme"], row["report_date"], row["report_type"])
            clusters.setdefault(key, []).append(row["contract"])
    alerts = [{"category": cat, "direction": direction, "report_date": stamp, "report_type": report_type,
               "contracts": names, "n": len(names)} for (cat, direction, stamp, report_type), names in clusters.items() if len(names) >= 3]
    quiet = event.get("mode") == "audit_refresh"
    state = read_state() if not selection else {"first_seen": {}, "hashes": {}}
    # A cluster is news once: the report that carries it is sent for once, however many days the engine reads it.
    # ... and only while the report is new (ten days from its positions date, the window the alert always had): a
    # report that stays the current one through a holiday week is not sent for again, or for the first time, late.
    unsent = [a for a in alerts if a["report_date"] > str(state.get("alerted_report") or "")]
    fresh = [a for a in unsent if 0 <= (now.date() - date.fromisoformat(a["report_date"])).days <= cot_calendar.ORDINARY_LIMIT_DAYS]
    snapshot = {"schema_version": SCHEMA, "engine": ENGINE, "generated_at": now.isoformat(), "as_of": now.isoformat(), "v": "2.0",
                "execution_eligible": False, "calibration_status": "DESCRIPTIVE_UNCALIBRATED",
                "universe_status": universe_status, "scope": "SELECTED_CONTRACT" if selection else "CURRENT_CONFIGURED_UNIVERSE",
                "summary": {"n_contracts_total": len(universe), "n_requested": len(contracts), "n_returned": len(snapshots),
                            "n_processed": sum(row["status"] == "ok" for row in snapshots),
                            "n_errors": sum(doc.get("refresh_status") != "FETCHED" for doc in histories.values()),
                            "n_unranked": sum(row["status"] != "ok" for row in snapshots),
                            "n_extreme": sum(bool(row.get("extreme")) for row in snapshots), "n_cluster_alerts": len(alerts)},
                "contracts": snapshots, "histories": histories, "cluster_alerts": alerts,
                "thresholds": {"extreme_high_pct": 95, "extreme_low_pct": 5, "min_category_cluster": 3, "min_prior_observations": 26},
                "history_coverage": "All observations returned and used in this run; removed contracts and prior mutable object versions are not enumerated",
                "vintage_basis": "CURRENT_PROVIDER_VINTAGE", "point_in_time_certified": False,
                "source": "The warehouse's CFTC bank (data/warm/cftc/history/); status " + _BANK["status"],
                "engine_version": VERSION, "desk_key": DESK_KEY,
                "publication_note": "Report dates describe positions, not first publication or data availability. No turning-point probability is asserted.",
                "currency_rule": "A rank is published while its report is the current one: until the next report is due - ten days after the positions date in an ordinary week, "
                                 "up to fourteen when a US federal holiday moves the next publication. Each row carries next_report_due.",
                "notification_status": "SUPPRESSED_AUDIT_REFRESH" if quiet else "SELECTED_REQUEST_NO_NOTIFICATION" if selection else "NO_CLUSTER" if not alerts
                                       else "ALREADY_SENT_FOR_THIS_REPORT" if not unsent else "NOT_SENT_REPORT_NO_LONGER_NEW" if not fresh else "PENDING_NORMAL_DELIVERY"}
    if dry:
        snapshot["notification_status"] = "DRY_RUN_NOTHING_SENT"
    # A one-contract request never overwrites the complete dashboard universe.
    if not selection and not dry:
        put_s3_json("cot/extremes/current.json", snapshot, cache="public, max-age=900")
    if fresh and not quiet and not selection and not dry:
        lines = ["CFTC COT positioning cluster (descriptive, uncalibrated)"]
        lines.extend(a["category"] + ": " + a["direction"] + " percentile, " + ", ".join(a["contracts"]) + " (" + a["report_date"] + ")" for a in fresh)
        sent = send_telegram("\n".join(lines))
        snapshot["notification_status"] = "SENT" if sent else "FAILED"
        put_s3_json("cot/extremes/current.json", snapshot, cache="public, max-age=900")
        if sent:
            state["alerted_report"] = max(a["report_date"] for a in fresh)
            put_s3_json(STATE_KEY, state, cache="no-cache")
    desk_out, desk_status = None, "NOT_RUN_SELECTED_CONTRACT" if selection else "NOT_RUN_ASKED_NOT_TO" if event.get("desk") is False else "BANK_UNAVAILABLE"
    if not selection and event.get("desk") is not False and _BANK["panel"] is not None:
        try:
            desk_out, _ = desk_stage(_BANK["panel"], now, state, dry)
            desk_status = "DRY_RUN_NOTHING_WRITTEN" if dry else "PUBLISHED"
            if not dry:
                put_s3_json(STATE_KEY, state, cache="no-cache")
        except Exception as exc:                     # noqa: BLE001 - the v2 publication stands; the kind is logged, never the text
            desk_status = "FAILED_" + type(exc).__name__
            print("[cot] desk not published: " + desk_status)
    _BANK["panel"] = None
    body = snapshot if selection else {"schema_version": SCHEMA, "engine_version": VERSION, "summary": snapshot["summary"], "bank": _BANK["status"],
                                       "notification_status": snapshot["notification_status"], "desk_status": desk_status, "desk": desk_out}
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"}, "body": json.dumps(body, allow_nan=False)}
