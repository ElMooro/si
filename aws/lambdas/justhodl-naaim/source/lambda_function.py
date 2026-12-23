"""justhodl-naaim — NAAIM Exposure Index (weekly active-manager equity exposure).

The NAAIM number (~-200..+200, typically 10..110) is the average reported equity
exposure of active managers. Institutional read is CONTRARIAN at extremes:
washed-out (<=30) has preceded strong forward returns; euphoric/levered (>=97)
marks crowding. Signal convention here: +2 max-bullish (washed out) .. -2
max-bearish (levered euphoria).

SOURCE naaim.org exposure-index page (latest print) + best-effort discovery of
their published history file (.xlsx/.csv parsed with stdlib only). We ALWAYS
accumulate our own S3 history so stats harden even if the file link changes.
OUTPUT data/naaim.json -> consumed by put-call-extreme sentiment composite
(6th component, weekly, flipped) and signal-board ("NAAIM Positioning").
PROVISIONAL until history_n >= 52. Weekly cron THU+FRI (upsert-idempotent).
"""
import io, json, re, time, zipfile, statistics, urllib.request
from datetime import datetime, timezone, timedelta
import boto3

BUCKET, KEY = "justhodl-dashboard-live", "data/naaim.json"
s3 = boto3.client("s3", region_name="us-east-1")
UA = {"User-Agent": "Mozilla/5.0 (compatible; justhodl/1.0)"}
PAGE = "https://naaim.org/programs/naaim-exposure-index/"


def _get(url, timeout=25, binary=False):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        b = r.read()
    return b if binary else b.decode("utf-8", "ignore")


def _parse_date(txt):
    for fmt in ("%m/%d/%Y", "%m/%d/%y", "%Y-%m-%d", "%B %d, %Y", "%b %d, %Y"):
        try:
            return datetime.strptime(txt.strip(), fmt).date().isoformat()
        except Exception:
            pass
    return None


def _xlsx_rows(blob):
    """Coordinate-aware stdlib .xlsx reader -> rectangular list[list]. v1 read
    cells in document order, so omitted (empty) cells SHIFTED rows left and the
    t="s" attribute often escaped the regex — headers never resolved and tail
    rows misaligned (the 4.0 bug). Cells are now placed by their r="B7" address."""
    z = zipfile.ZipFile(io.BytesIO(blob))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        sx = z.read("xl/sharedStrings.xml").decode("utf-8", "ignore")
        shared = [re.sub(r"<[^>]+>", "", m) for m in re.findall(r"<si>(.*?)</si>", sx, re.S)]
    sheet = next((n for n in z.namelist() if re.match(r"xl/worksheets/sheet1\.xml", n)), None)
    if not sheet:
        return []
    xml = z.read(sheet).decode("utf-8", "ignore")
    grid = {}
    for attrs, val in re.findall(r'<c\b([^>]*)>(?:(?:(?!</c>).)*?<v>(.*?)</v>)?.*?</c>', xml, re.S):
        rm = re.search(r'r="([A-Z]+)(\d+)"', attrs)
        if not rm or val is None or val == "":
            continue
        col = 0
        for ch in rm.group(1):
            col = col * 26 + (ord(ch) - 64)
        col -= 1
        rowno = int(rm.group(2))
        if re.search(r't="s"', attrs):
            try:
                val = shared[int(val)]
            except Exception:
                pass
        grid.setdefault(rowno, {})[col] = val
    rows = []
    for rn in sorted(grid):
        cells = grid[rn]
        width = max(cells) + 1
        rows.append([cells.get(j, "") for j in range(width)])
    return rows


def _excel_serial_date(v):
    try:
        n = float(v)
        if 20000 < n < 60000:
            return (datetime(1899, 12, 30) + timedelta(days=n)).date().isoformat()
    except Exception:
        pass
    return None


def _pick_cols(rows):
    """Locate the DATE and NAAIM-MEAN columns. The published file carries many
    series per week (Mean, Most Bearish/Bullish Response, Quartiles, S&P) —
    v1 grabbed column 1 blindly and ingested the MOST-BEARISH column (0.2 on
    2026-06-24 vs true mean 98.59). Header match first; statistical profile
    fit as fallback (mean column: median 30..95, min>=-30, max<=140)."""
    for i, row in enumerate(rows[:12]):
        low = [str(c).strip().lower() for c in row]
        if not any("date" in c for c in low):
            continue
        dcol = next(j for j, c in enumerate(low) if "date" in c)
        for pat in ("naaim number", "mean/average", "naaim exposure", "mean", "average", "naaim"):
            for j, c in enumerate(low):
                if pat in c and j != dcol and "bear" not in c and "bull" not in c and "quart" not in c:
                    return i + 1, dcol, j, "header:" + str(row[j])[:28]
    # profile fit
    width = max((len(r) for r in rows), default=0)
    best = None
    for j in range(width):
        vals = []
        for r in rows:
            if j < len(r):
                try:
                    vals.append(float(str(r[j]).replace("%", "").strip()))
                except Exception:
                    pass
        if len(vals) < 200:
            continue
        sv = sorted(vals)
        med = sv[len(sv) // 2]
        if -30 <= sv[0] and sv[-1] <= 140 and 30 <= med <= 95:
            if best is None or len(vals) > best[1]:
                best = (j, len(vals), med)
    if best:
        return 0, 0, best[0], "profile-fit:col%d(med=%.1f)" % (best[0], best[2])
    return None


def _history_from_file(page_html):
    """Discover + parse NAAIM's published data file. Returns ({date: value}, note)."""
    out, note = {}, "none"
    links = re.findall(r'href="([^"]+\.(?:xlsx|xls|csv)[^"]*)"', page_html, re.I)
    links = [l for l in links if re.search(r"exposure|naaim|use", l, re.I)] or links[:2]
    for link in links[:3]:
        url = link if link.startswith("http") else "https://naaim.org" + link
        try:
            blob = _get(url, binary=True, timeout=30)
        except Exception as e:
            print("  file fetch fail %s %s" % (url[:70], str(e)[:60]))
            continue
        rows = []
        if url.lower().endswith(".csv"):
            rows = [ln.split(",") for ln in blob.decode("utf-8", "ignore").splitlines() if ln.strip()]
        elif url.lower().endswith(".xlsx"):
            try:
                rows = _xlsx_rows(blob)
            except Exception as e:
                print("  xlsx parse fail:", str(e)[:70])
        picked = _pick_cols(rows)
        if not picked:
            continue
        start, dcol, vcol, note = picked
        for row in rows[start:]:
            if max(dcol, vcol) >= len(row):
                continue
            d = _parse_date(str(row[dcol])) or _excel_serial_date(row[dcol])
            try:
                v = float(str(row[vcol]).replace("%", "").strip())
            except Exception:
                continue
            if d and -30 <= v <= 200:
                out[d] = round(v, 2)
        if out:
            print("  history file parsed: %d rows via %s from %s" % (len(out), note, url[:80]))
            break
    return out, note


MAX_SURVEY_AGE_DAYS = 21        # weekly survey: three missed weeks and the last number says nothing about today


def verdict(cur, z, cur_date, today):
    """(signal, state, age in days).  A survey that stopped is "no reading": the file named July 29 for five months
    while the engine kept calling the managers neutral as if it were this week's answer."""
    try:
        age = (today - datetime.fromisoformat(cur_date).date()).days
    except ValueError:
        return None, "NO_READING", None
    if age > MAX_SURVEY_AGE_DAYS:
        return None, "NO_READING", age
    if cur <= 25 or (z is not None and z <= -2.0):
        return 2, "WASHED_OUT", age
    if cur <= 40:
        return 1, "DEFENSIVE", age
    if cur >= 105 or (z is not None and z >= 2.2):
        return -2, "LEVERED_EUPHORIA", age
    if cur >= 95:
        return -1, "EUPHORIC", age
    return 0, "NEUTRAL", age


def lambda_handler(event=None, context=None):
    html = _get(PAGE)
    today = datetime.now(timezone.utc).date()
    # Page scrape is a FALLBACK only, hard-gated: the raw page carries stray
    # numbers and event-calendar dates (v1 grabbed "1.0 @ 2026-08-01"). Require
    # the "number is" phrase, a plausible value, and a date within the last
    # two weeks (never the future). The published history FILE is primary.
    latest_val = latest_date = None
    for _pat in (r"number\s+is[^0-9\-]{0,60}?(-?\d{1,3}(?:\.\d{1,2})?)",
                 r"Exposure\s+Index[^<]{0,90}?(?:is|:)[^0-9\-]{0,40}?(-?\d{1,3}(?:\.\d{1,2})?)"):
        m = re.search(_pat, html, re.I | re.S)
        if m and 0 <= float(m.group(1)) <= 200:
            latest_val = float(m.group(1))
            print("  page match: %r -> %s" % (html[m.start():m.end()][:70], latest_val))
            break
    for dtxt in re.findall(r"([A-Z][a-z]+ \d{1,2}, \d{4})", html)[:6]:
        _d = _parse_date(dtxt)
        if _d and timedelta(days=-14) <= (datetime.fromisoformat(_d).date() - today) <= timedelta(days=1):
            latest_date = _d
            break
    print("  page latest (gated): %s = %s" % (latest_date, latest_val))

    prior_doc = {}
    try:
        prior_doc = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
    except Exception:
        pass
    file_hist, col_note = _history_from_file(html)
    if len(file_hist) >= 500:
        # comprehensive published file = CANONICAL; discard accumulated rows
        # entirely (purges v1's wrong-column contamination in one shot)
        hist = dict(file_hist)
        print("  file canonical (%d rows, %s) — prior accumulation discarded" % (len(hist), col_note))
    else:
        hist = {h["date"]: h["value"] for h in prior_doc.get("history", []) if h.get("date")}
        hist.update(file_hist)
    cutoff = (today + timedelta(days=2)).isoformat()
    hist = {d: v for d, v in hist.items() if d <= cutoff and -30 <= v <= 200}
    latest_source = "file"
    file_max = max(hist) if hist else None
    file_tail = hist.get(file_max) if file_max else None
    # page print may only EXTEND the audited file timeline, and only when it is
    # level-consistent (±40) with the file tail — stray page numbers (the 4.0
    # incident) are rejected, never overriding the file.
    if (latest_val is not None and latest_date
            and (file_max is None or latest_date > file_max)
            and (file_tail is None or abs(latest_val - file_tail) <= 40)):
        hist[latest_date] = latest_val
        latest_source = "page"
    elif latest_val is not None and file_tail is not None and abs(latest_val - file_tail) > 40:
        print("  page print REJECTED as junk: %s vs file tail %s=%s" % (latest_val, file_max, file_tail))
    # trim any remaining aberrant tail rows (footer junk) AFTER all upserts
    _trim = 0
    while len(hist) > 20 and _trim < 4:
        ds = sorted(hist)
        tail = hist[ds[-1]]
        ref = sorted(hist[d] for d in ds[-13:-1])[len(ds[-13:-1]) // 2]
        if abs(tail - ref) > 50:
            print("  trimmed junk tail row %s=%s (local median %s)" % (ds[-1], tail, ref))
            del hist[ds[-1]]; _trim += 1
            if ds[-1] == (latest_date or ""):
                latest_source = "file"
        else:
            break
    series = sorted(hist.items())
    if not series:
        raise RuntimeError("no NAAIM data parsed at all")
    dates = [d for d, _ in series]
    vals = [v for _, v in series]
    cur_date, cur = dates[-1], vals[-1]
    prev = vals[-2] if len(vals) > 1 else None
    look = vals[-260:]
    mean = statistics.fmean(look)
    sd = statistics.pstdev(look) if len(look) > 5 else 0
    z = round((cur - mean) / sd, 2) if sd else None
    pct = round(100.0 * sum(1 for v in look if v <= cur) / len(look), 1)
    n = len(vals)
    provisional = n < 52
    sig, state, age_days = verdict(cur, z, cur_date, today)
    last_z, last_pct = z, pct
    if state == "NO_READING":
        z = pct = None          # readers of z and pctile take them as today's
        print("  newest survey is %s days old: no reading" % age_days)
    doc = {"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "source": "naaim.org exposure index (page + published history file)",
           "latest": {"date": cur_date, "value": cur}, "prior": prev,
           "change_w": round(cur - prev, 2) if prev is not None else None,
           "avg_4w": round(statistics.fmean(vals[-4:]), 2),
           "pctile": pct, "z": z, "signal": sig, "state": state,
           "survey_age_days": age_days, "z_at_last_survey": last_z, "pctile_at_last_survey": last_pct,
           "provisional": provisional, "history_n": n, "column_mode": col_note,
           "latest_source": latest_source,
           "history": [{"date": d, "value": v} for d, v in series[-520:]]}
    s3.put_object(Bucket=BUCKET, Key=KEY, Body=json.dumps(doc, separators=(",", ":")).encode(),
                  ContentType="application/json", CacheControl="public, max-age=3600")
    print("  wrote %s n=%d cur=%.1f z=%s pct=%s state=%s%s"
          % (KEY, n, cur, z, pct, state, " PROVISIONAL" if provisional else ""))
    return {"ok": True, "value": cur, "n": n, "state": state, "provisional": provisional}
