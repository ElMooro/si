"""ec_build - pure logic for justhodl-earnings-calls (no network, no AWS).

Reads a company's own earnings release (the exhibit filed with its 8-K at the SEC) and pulls out when the conference
call starts and where its live webcast is.  A release filed on the report day gives the exact time; before that, the
time and the webcast page come from last quarter's release and are marked as expected.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import html
import re

VERSION = "1.0.1"
LIVE_MIN = 75  # a call counts as live for this many minutes after its start
STALE_D = 200  # an earnings release older than this is not last quarter's

ZONES = {  # standard offset from UTC in hours, and whether the zone keeps US daylight time
    "ET": (-5, True), "CT": (-6, True), "MT": (-7, True), "PT": (-8, True),
    "UTC": (0, False), "GMT": (0, False), "AZ": (-7, False),
}
ZONE_WORDS = [
    (r"eastern|new\s+york|e\.?s?d?\.?t\.?\b|\bet\b", "ET"),
    (r"central|c\.?s?d?\.?t\.?\b|\bct\b", "CT"),
    (r"arizona", "AZ"),
    (r"mountain|m\.?s?d?\.?t\.?\b|\bmt\b", "MT"),
    (r"pacific|p\.?s?d?\.?t\.?\b|\bpt\b", "PT"),
    (r"\butc\b|\bgmt\b|greenwich", "UTC"),
]
MONTHS = {m: i + 1 for i, m in enumerate(
    "january february march april may june july august september october november december".split())}

CALL_WORDS = re.compile(r"conference call|earnings call|webcast|investor call|call to discuss|question[- ]and[- ]answer",
                        re.I)
TIME_RE = re.compile(
    r"(?<![\d$.,])(\d{1,2})(?:\s*[:.]\s*(\d{2}))?\s*(a\.?\s?m\.?|p\.?\s?m\.?|noon)(?![a-z])"
    r"(\s*\(?\s*(?:u\.s\.\s*)?[a-z. ]{0,22}?(?:time|t\b|\))?)?", re.I)
DATE_RE = re.compile(r"\b(january|february|march|april|may|june|july|august|september|october|november|december)"
                     r"\s+(\d{1,2})(?:st|nd|rd|th)?,?\s+(\d{4})", re.I)
URL_RE = re.compile(r"https?://[^\s<>\"'()\]]+", re.I)
BARE_RE = re.compile(r"(?<![@\w/.])((?:www|investors?|ir|investor-relations|stockholders|shareholders|events?)\."
                     r"[a-z0-9-]+(?:\.[a-z0-9-]+)*\.(?:com|net|org|io|co|us|ca|uk|de|ai)(?:/[^\s<>\"'()]*)?)", re.I)
HREF_RE = re.compile(r"href\s*=\s*[\"']([^\"']+)[\"']", re.I)
WEBCAST_HOSTS = ("media-server.com", "q4inc.com", "q4cdn.com", "choruscall.com", "onlinexperiences.com",
                 "webcaster", "webcast", "viavid", "mzgroup", "notified.com", "gcs-web.com", "brightcove",
                 "zoom.us", "on24.com", "event.", "events.", "streamit", "netroadshow", "openexc", "issuerdirect",
                 "registration.", "veracast", "edge.", "webcasts.", "kaltura", "vimeo.com/event")
SKIP_HOSTS = ("sec.gov", "twitter.com", "x.com", "linkedin.com", "facebook.com", "instagram.com", "youtube.com",
              "tiktok.com", "w3.org", "fasb.org", "businesswire.com", "prnewswire.com", "globenewswire.com",
              "xbrl.org", "threads.net", "bsky.app")


def strip_html(raw: str) -> str:
    s = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", raw or "")
    s = re.sub(r"(?s)<[^>]+>", " ", s)
    s = html.unescape(html.unescape(s))
    s = s.replace(" ", " ").replace(" ", " ").replace(" ", " ")
    return re.sub(r"\s+", " ", s).strip()


def us_dst(d: date) -> bool:
    """US daylight time: from the second Sunday of March to the first Sunday of November."""
    def nth_sunday(y, m, n):
        first = date(y, m, 1)
        return first + timedelta(days=(6 - first.weekday()) % 7 + 7 * (n - 1))
    return nth_sunday(d.year, 3, 2) <= d < nth_sunday(d.year, 11, 1)


def to_utc(d: date, hh: int, mm: int, zone: str) -> datetime:
    off, dst = ZONES.get(zone, ZONES["ET"])
    if dst and us_dst(d):
        off += 1
    return datetime(d.year, d.month, d.day, hh, mm, tzinfo=timezone.utc) - timedelta(hours=off)


def et_date(dt_utc: datetime) -> date:
    off = -4 if us_dst(dt_utc.date()) else -5
    return (dt_utc + timedelta(hours=off)).date()


def zone_of(tail: str, sentence: str) -> str | None:
    for text in (tail or "", sentence or ""):
        low = text.lower()
        for pat, z in ZONE_WORDS:
            if re.search(pat, low):
                return z
    return None


def sentences(text: str) -> list[str]:
    # split on full stops that end a sentence, keep "p.m." / "a.m." / "Inc." / web addresses together
    t = re.sub(r"\b([ap])\.\s?m\.", r"\1m", text, flags=re.I)
    parts = re.split(r"(?<=[a-z0-9)\]])[.!?]\s+(?=[A-Z(\"])", t)
    return [p.strip() for p in parts if p.strip()]


def call_window(text: str) -> list[str]:
    """Sentences about the conference call (and the one after each, which often holds the web address)."""
    ss = sentences(text)
    keep = []
    for i, s in enumerate(ss):
        if CALL_WORDS.search(s) and not re.search(r"forward[- ]looking (?:statement|information)|safe harbor", s, re.I):
            for j in (i, i + 1):
                if j < len(ss) and ss[j] not in keep:
                    keep.append(ss[j])
    return keep


def parse_time(window: list[str]):
    """-> (hh, mm, zone, sentence) for the call's start, or None.  Prefers a sentence that says the call is live."""
    best = None
    for s in window:
        if not CALL_WORDS.search(s) and not re.search(r"\blive\b|\bbegin", s, re.I):
            continue
        for m in TIME_RE.finditer(s):
            h = int(m.group(1))
            mi = int(m.group(2) or 0)
            ap = m.group(3).lower().replace(".", "").replace(" ", "")
            if ap == "noon":
                h, mi = 12, 0
            elif h > 12 or mi > 59:
                continue
            elif ap.startswith("p") and h != 12:
                h += 12
            elif ap.startswith("a") and h == 12:
                h = 0
            zone = zone_of(m.group(4) or "", s[m.end():m.end() + 60]) or zone_of("", s) or "ET"
            pre = s[max(0, m.start() - 90):m.start()].lower()
            score = 0
            if re.search(r"\blive\b|question|begin|host|held|start|conference call|webcast|earnings call", pre):
                score += 2
            if re.search(r"pre-?recorded|posted|available|replay|until|through", pre):
                score -= 3
            cand = (score, -len(window) + window.index(s), h, mi, zone, s)
            if best is None or cand[0] > best[0]:
                best = cand
    if not best:
        return None
    return best[2], best[3], best[4], best[5]


def stated_date(sentence: str):
    m = DATE_RE.search(sentence or "")
    if not m:
        return None
    try:
        return date(int(m.group(3)), MONTHS[m.group(1).lower()], int(m.group(2)))
    except ValueError:
        return None


def _clean_url(u: str) -> str:
    u = u.strip().rstrip(".,;:)]}'\"")
    if not re.match(r"https?://", u, re.I):
        u = "https://" + u
    return u


def _host(u: str) -> str:
    m = re.match(r"https?://([^/]+)", u, re.I)
    return (m.group(1) if m else "").lower()


def url_score(u: str) -> int:
    h = _host(u)
    low = u.lower()
    if not h or any(h == x or h.endswith("." + x) for x in SKIP_HOSTS) or "xbrl" in low:
        return -99
    s = 0
    if any(x in h for x in WEBCAST_HOSTS) or "webcast" in low:
        s += 6
    if re.search(r"^(investors?|ir|investor-relations|stockholders|shareholders)\.", h) or "/investor" in low:
        s += 4
    if re.search(r"event|webcast|presentation|earnings|quarterly|financial-info", low):
        s += 2
    return s


def pick_url(window: list[str], raw: str) -> str | None:
    """The live webcast's address: a webcast host first, then the company's investor site, from the call paragraph."""
    text = " ".join(window)
    cands = []
    for m in URL_RE.finditer(text):
        cands.append(_clean_url(m.group(0)))
    for m in BARE_RE.finditer(text):
        cands.append(_clean_url(m.group(1)))
    # links behind words in the release (href), only when their visible host also shows up near the call words
    for m in HREF_RE.finditer(raw or ""):
        u = html.unescape(m.group(1))
        if u.lower().startswith("http") and (_host(u) and (_host(u).replace("www.", "") in text.lower()
                                                           or url_score(u) >= 6)):
            cands.append(_clean_url(u))
    best, seen = None, set()
    for i, u in enumerate(cands):
        if u.lower() in seen:
            continue
        seen.add(u.lower())
        sc = url_score(u)
        if sc < 0:
            continue
        if best is None or sc > best[0]:
            best = (sc, u)
    return best[1] if best else None


def read_release(raw: str, filed_utc: datetime | None = None) -> dict | None:
    """One release -> {"hh","mm","zone","date"(stated or None),"today"(bool),"url","quote"} or None."""
    text = strip_html(raw)
    win = call_window(text)
    if not win:
        return None
    t = parse_time(win)
    url = pick_url(win, raw)
    if not t and not url:
        return None
    out = {"url": url, "hh": None, "mm": None, "zone": None, "date": None, "today": False, "quote": None}
    if t:
        hh, mm, zone, s = t
        out.update(hh=hh, mm=mm, zone=zone, quote=s[:300])
        sd = stated_date(s)
        if sd:
            out["date"] = sd.isoformat()
        elif re.search(r"\btoday\b|\bthis (morning|afternoon|evening)\b", s, re.I) and filed_utc:
            out["date"] = et_date(filed_utc).isoformat()
            out["today"] = True
        elif re.search(r"\btomorrow\b", s, re.I) and filed_utc:
            out["date"] = (et_date(filed_utc) + timedelta(days=1)).isoformat()
    return out


def session_fits(session: str | None, hh_et: int) -> bool:
    """A before-the-open call starts by early afternoon ET; an after-the-close call from 4 PM ET on."""
    if session == "bmo":
        return hh_et < 14
    if session == "amc":
        return hh_et >= 15
    return True


def et_hour(dt_utc: datetime) -> float:
    off = -4 if us_dst(dt_utc.date()) else -5
    x = dt_utc + timedelta(hours=off)
    return x.hour + x.minute / 60


def plan_call(report_date: str, session: str | None, latest: dict | None, latest_filed: datetime | None,
              announce: dict | None) -> dict:
    """Decide the call's start and webcast for one upcoming report.

    latest  = read_release() of the company's newest earnings release (Item 2.02), filed at latest_filed
    announce = read_release() of a newer filing that announces the call (Item 7.01 / 8.01), if any
    """
    rd = date.fromisoformat(report_date)
    res = {"start_utc": None, "basis": "unknown", "webcast_url": None, "quote": None, "zone": None}
    # 1. this quarter's release is out (filed the day before through the day after the report date)
    if latest and latest_filed and abs((et_date(latest_filed) - rd).days) <= 1 and latest.get("hh") is not None:
        d = date.fromisoformat(latest["date"]) if latest.get("date") else et_date(latest_filed)
        if abs((d - rd).days) <= 2:
            st = to_utc(d, latest["hh"], latest["mm"], latest["zone"])
            res.update(start_utc=st.isoformat().replace("+00:00", "Z"), basis="release",
                       webcast_url=latest.get("url"), quote=latest.get("quote"), zone=latest["zone"])
            return res
    # 2. an announcement names the date
    if announce and announce.get("date") and announce.get("hh") is not None:
        d = date.fromisoformat(announce["date"])
        if abs((d - rd).days) <= 1:
            st = to_utc(d, announce["hh"], announce["mm"], announce["zone"])
            res.update(start_utc=st.isoformat().replace("+00:00", "Z"), basis="announced",
                       webcast_url=announce.get("url") or (latest or {}).get("url"),
                       quote=announce.get("quote"), zone=announce["zone"])
            return res
    # 3. last quarter's time on this quarter's date, if it fits the session.
    #    A release older than STALE_D days is not last quarter's (the company files results another way now).
    if latest and latest_filed and (rd - et_date(latest_filed)).days > STALE_D:
        res["stale"] = True
        return res
    if latest:
        res["webcast_url"] = latest.get("url")
        res["basis"] = "page_only" if latest.get("url") else "unknown"
        if latest.get("hh") is not None:
            # keep last quarter's gap between the release and the call (e.g. results after the close, call next morning)
            lag = 0
            if latest.get("date") and latest_filed:
                lag = (date.fromisoformat(latest["date"]) - et_date(latest_filed)).days
                lag = lag if 0 <= lag <= 3 else 0
            st = to_utc(rd + timedelta(days=lag), latest["hh"], latest["mm"], latest["zone"])
            if lag or session_fits(session, et_hour(st)):
                res.update(start_utc=st.isoformat().replace("+00:00", "Z"), basis="last_quarter",
                           quote=latest.get("quote"), zone=latest["zone"])
    return res


def status_at(start_utc: str | None, now: datetime) -> str:
    if not start_utc:
        return "unknown"
    st = datetime.fromisoformat(start_utc.replace("Z", "+00:00"))
    if now < st:
        return "upcoming"
    if now < st + timedelta(minutes=LIVE_MIN):
        return "live"
    return "ended"


def order_rows(rows: list[dict]) -> list[dict]:
    """S&P 500 first, then the rest; within each, soonest call first, then largest company."""
    def key(r):
        return (not r.get("sp500"), r.get("date") or "", r.get("start_utc") or "9999", -(r.get("mcap_b") or 0), r["t"])
    return sorted(rows, key=key)


def transcript_for(ticker: str, call_date: str, fool: dict) -> str | None:
    """fool = {TICKER: [(date, url), ...]} -> the transcript published within 4 days after the call."""
    cd = date.fromisoformat(call_date)
    for d, u in fool.get(ticker.upper(), []):
        try:
            dd = date.fromisoformat(d)
        except ValueError:
            continue
        if 0 <= (dd - cd).days <= 4:
            return u
    return None


def fool_index(sitemap_xml: str) -> dict:
    out: dict = {}
    for u in set(re.findall(r"https://www\.fool\.com/earnings/call-transcripts/(\d{4})/(\d{2})/(\d{2})/"
                            r"([a-z0-9\-]+-earnings-call-transcript)/?", sitemap_xml or "", re.I)):
        y, m, d, slug = u
        parts = slug.lower().split("-")
        t = None
        for i, p in enumerate(parts):
            if re.fullmatch(r"q[1-4]", p) and i > 0:
                t = parts[i - 1].upper()
                break
        if not t:
            continue
        url = "https://www.fool.com/earnings/call-transcripts/%s/%s/%s/%s/" % (y, m, d, slug)
        out.setdefault(t, []).append(("%s-%s-%s" % (y, m, d), url))
    for t in out:
        out[t].sort(reverse=True)
    return out
