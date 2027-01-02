"""The SEC's Fails-to-Deliver archive, whole: what it advertises, how a file reads, and the counts of one date.

Pure arithmetic and parsing; no network and no storage here (lambda_function.py does both).

The SEC publishes the balance of shares that failed to be delivered at the clearing house (NSCC's CNS system), per
security and settlement date, from 22 March 2004: twenty-two quarterly archives of monthly files to June 2009, then
one archive per half month. Until 16 September 2008 a file lists only balances of 10,000 shares or more; from that
date every balance. So the count that means the same thing over the whole record is "securities failing 10,000
shares or more"; "all securities" starts in September 2008.

What is counted for a settlement date:
  n        securities with a balance (as listed)
  n10k     ... of 10,000 shares or more          n100k / n1m: of 100,000 / 1,000,000 shares or more
  new      of those at 10,000 or more, the ones that were not there on the settlement date before
  n5, n13  of those at 10,000 or more, the ones there on each of the last 5 / 13 settlement dates
  sh, sh10k        shares failing (all listed / those of 10,000 or more)
  usd, usd10k      the same in dollars at the SEC's reported price (the close of the day before), where one is given
  priced, aside    rows with a usable price / rows whose price was set aside as a misprint
A security is told apart by the identifier in the SEC's row; that identifier is used in memory and in the engine's
own private carry file only, and is never written into anything published.
"""
from html.parser import HTMLParser
from urllib.parse import urljoin
import hashlib
import io
import re
import zipfile

VERSION = "1.0.0"
INDEX = "https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data"
FILES = "https://www.sec.gov/files/"
FIELDS = ("SETTLEMENT DATE", "CUSIP", "SYMBOL", "QUANTITY (FAILS)", "DESCRIPTION", "PRICE")
HALF = re.compile(r"cnsfails(20[0-9]{2})(0[1-9]|1[0-2])([ab])(?:_([0-9]+))?\.zip")
QUARTER = re.compile(r"cnsp_sec_fails_(20[0-9]{2})q([1-4])(?:_([0-9]+))?\.zip")
FIRST_DATE = "2004-03-22"
ALL_FROM = "2008-09-16"            # from this settlement date a file lists every balance, not only 10,000 shares or more
MAX_ZIP, MAX_TEXT = 24 * 1024 * 1024, 64 * 1024 * 1024
BIG, BIGGER, BIGGEST = 10000, 100000, 1000000
RUN_SHORT, RUN_LONG = 5, 13        # settlement dates in a row; 13 is Regulation SHO's close-out horizon for a threshold security
CAP = 99
FAR = 10.0                         # a price over ten times, or under a tenth of, the security's usual price in the file is a misprint
COLS = ("n", "n10k", "n100k", "n1m", "new", "n5", "n13", "sh", "sh10k", "usd", "usd10k", "priced", "aside")
SUMMARY_CONTRACT = "sec-ftd-file-summary.v1"
JOINED_CONTRACT = "sec-ftd-history.v1"
_DATE = re.compile(r"[0-9]{8}")
_COUNT = re.compile(r"Trailer record count ([0-9]+)")
_QUANTITY = re.compile(r"Trailer total quantity of shares ([0-9]+)")
_PRICE = re.compile(r"[0-9]*\.?[0-9]+")


def period(name):
    """Where a file stands in time: (year, first month, part, issue). A quarter is part 0 of its first month."""
    m = HALF.fullmatch(name)
    if m:
        return (int(m.group(1)), int(m.group(2)), 1 if m.group(3) == "a" else 2, int(m.group(4)) if m.group(4) else -1)
    m = QUARTER.fullmatch(name)
    if m:
        return (int(m.group(1)), (int(m.group(2)) - 1) * 3 + 1, 0, int(m.group(3)) if m.group(3) else -1)
    raise ValueError("not one of the SEC's fails archives: %s" % str(name)[:60])


class _Links(HTMLParser):
    def __init__(self, base):
        super().__init__(convert_charrefs=True)
        self.base, self.found = base, []

    def handle_starttag(self, tag, attrs):
        if tag.lower() != "a":
            return
        for key, value in attrs:
            if key.lower() == "href" and value and value.lower().endswith(".zip"):
                self.found.append(urljoin(self.base, value))


def advertised(page, base=INDEX):
    """Every archive the SEC's page links, oldest first; a re-issued file (name_0.zip) stands for its period."""
    parser = _Links(base)
    parser.feed(page)
    best = {}
    for url in parser.found:
        name = url.rsplit("/", 1)[-1]
        if not url.startswith(FILES):
            continue
        try:
            key = period(name)
        except ValueError:
            continue
        if key[:3] not in best or key[3] > best[key[:3]]["issue"]:
            best[key[:3]] = {"name": name, "url": url, "period": list(key[:3]), "issue": key[3]}
    listing = [best[k] for k in sorted(best)]
    quarters = [x for x in listing if x["period"][2] == 0]
    halves = [x for x in listing if x["period"][2] != 0]
    if quarters and halves and quarters[-1]["period"][:2] >= halves[0]["period"][:2]:
        raise ValueError("the quarterly and the half-month archives overlap")
    return listing


def gaps(listing):
    """Half-month periods missing between the first and the last advertised."""
    marks = sorted(x["period"][0] * 24 + (x["period"][1] - 1) * 2 + (x["period"][2] - 1) for x in listing if x["period"][2] != 0)
    return ["%d-%02d%s" % (m // 24, m % 24 // 2 + 1, "ab"[m % 2]) for a, b in zip(marks, marks[1:]) for m in range(a + 1, b)]


def _price(text):
    if text in ("", "."):
        return None
    if not _PRICE.fullmatch(text):
        return None
    value = float(text)
    return value if value > 0 else None


def read_member(body):
    """One text file of the archive: {date: [(security, shares, price or None)]} and what was checked."""
    try:
        text, encoding = body.decode("utf-8-sig"), "utf-8"
    except UnicodeDecodeError:
        text, encoding = body.decode("latin-1"), "latin-1"
    lines = text.splitlines()
    if not lines or tuple(x.strip() for x in lines[0].split("|")) != FIELDS:
        raise ValueError("the columns are not the six the SEC documents")
    by_date, seen = {}, set()
    rows = odd = repeated = zero = total = 0
    said_rows = said_total = None
    for line in lines[1:]:
        if not line.strip():
            continue
        fields = line.split("|")
        # a name can hold the separator itself ("BAM| ENTMT INC", 2004): the price is the last field, whatever the count
        if len(fields) < 6 or not _DATE.fullmatch(fields[0].strip()):
            hit = _COUNT.fullmatch(line.strip())
            if hit:
                said_rows = int(hit.group(1))
                continue
            hit = _QUANTITY.fullmatch(line.strip())
            if hit:
                said_total = int(hit.group(1))
                continue
            odd += 1
            continue
        stamp, security, quantity, price = fields[0].strip(), fields[1].strip(), fields[3].strip(), fields[-1].strip()
        if not quantity.isdigit() or not security:
            odd += 1
            continue
        rows += 1
        shares = int(quantity)
        total += shares
        if (stamp, security) in seen:
            repeated += 1
            continue
        seen.add((stamp, security))
        if shares == 0:
            zero += 1
            continue
        by_date.setdefault("%s-%s-%s" % (stamp[:4], stamp[4:6], stamp[6:]), []).append((security, shares, _price(price)))
    if not by_date:
        raise ValueError("no row in the file")
    if odd > max(3, rows // 1000):
        raise ValueError("%d lines are neither rows nor the control lines" % odd)
    control = "absent"
    if said_rows is not None or said_total is not None:
        if said_rows != rows or said_total != total:
            raise ValueError("the file's own control lines do not match its rows (%s rows said, %s read)" % (said_rows, rows))
        control = "matches"
    return by_date, {"encoding": encoding, "rows": rows, "odd_lines": odd, "repeated": repeated, "zero_balances": zero, "control": control}


def read_archive(raw):
    """Every member of one archive, joined by date. Raises on anything that is not the reviewed shape."""
    if not isinstance(raw, (bytes, bytearray)) or not 0 < len(raw) <= MAX_ZIP:
        raise ValueError("a whole archive within the size bound is required")
    members, by_date = [], {}
    try:
        opened = zipfile.ZipFile(io.BytesIO(bytes(raw)))
    except zipfile.BadZipFile:
        raise ValueError("not an archive (the download may have been cut)") from None
    with opened as archive:
        infos = [m for m in archive.infolist() if not m.is_dir()]
        if not 1 <= len(infos) <= 4:
            raise ValueError("an archive of one to four text files is required (%d found)" % len(infos))
        for info in infos:
            if info.flag_bits & 1 or not 0 < info.file_size <= MAX_TEXT:
                raise ValueError("a plain text member within the size bound is required")
            body = archive.read(info)
            if len(body) != info.file_size:
                raise ValueError("an incomplete member")
            rows, checked = read_member(body)
            for day in rows:
                if day in by_date:
                    raise ValueError("the settlement date %s is in two members" % day)
            by_date.update(rows)
            members.append({"name": info.filename.rsplit("/", 1)[-1][:80], "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(),
                            "first": min(rows), "last": max(rows), "dates": len(rows), **checked})
    members.sort(key=lambda m: m["first"])
    return members, by_date


def _middle(values):
    ordered = sorted(values)
    half = len(ordered) // 2
    return ordered[half] if len(ordered) % 2 else (ordered[half - 1] + ordered[half]) / 2.0


def summarise(by_date, carry, before=0):
    """The counts of every date of one archive, in date order.

    carry: {security: settlement dates in a row at 10,000 shares or more, up to the date before}; None at the very
    start of the record. before: how many settlement dates the record holds ahead of this archive (a run of five
    cannot be told on the record's first four dates). Returns (dates, cols, carry after the last date).
    """
    dates = sorted(by_date)
    prices = {}
    for day in dates:
        for security, _, price in by_date[day]:
            if price is not None:
                prices.setdefault(security, []).append(price)
    usual = {s: _middle(v) for s, v in prices.items() if len(v) >= 3}
    carry = dict(carry or {})
    cols = {k: [] for k in COLS}
    for at, day in enumerate(dates):
        n = n10 = n100 = n1m = new = n5 = n13 = sh = sh10 = priced = aside = 0
        usd = usd10 = 0.0
        following = {}
        for security, shares, price in by_date[day]:
            n += 1
            sh += shares
            big = shares >= BIG
            if big:
                n10 += 1
                sh10 += shares
                if shares >= BIGGER:
                    n100 += 1
                if shares >= BIGGEST:
                    n1m += 1
                run = min(carry.get(security, 0) + 1, CAP)
                following[security] = run
                if run == 1:
                    new += 1
                if run >= RUN_SHORT:
                    n5 += 1
                if run >= RUN_LONG:
                    n13 += 1
            if price is not None:
                middle = usual.get(security)
                if middle and (price > FAR * middle or price < middle / FAR):
                    aside += 1
                else:
                    priced += 1
                    value = shares * price
                    usd += value
                    if big:
                        usd10 += value
        carry = following
        known = before + at
        cols["n"].append(n)
        cols["n10k"].append(n10)
        cols["n100k"].append(n100)
        cols["n1m"].append(n1m)
        cols["new"].append(new if known >= 1 else None)
        cols["n5"].append(n5 if known >= RUN_SHORT - 1 else None)
        cols["n13"].append(n13 if known >= RUN_LONG - 1 else None)
        cols["sh"].append(sh)
        cols["sh10k"].append(sh10)
        cols["usd"].append(round(usd) if priced else None)
        cols["usd10k"].append(round(usd10) if priced else None)
        cols["priced"].append(priced)
        cols["aside"].append(aside)
    return dates, cols, carry


def repeated(by_date, earlier):
    """Dates an archive repeats from the one before it (the March 2004 file ends on 1 April, where the April file starts).

    A date belongs to the archive that lists it first. earlier: that archive's summary, or None. Returns the
    archive's own dates and, for each repeated one, both readings, so a difference is on record and never silent.
    """
    if not earlier:
        return by_date, []
    last = earlier["last"]
    own = {day: rows for day, rows in by_date.items() if day > last}
    notes = []
    for day in sorted(set(by_date) - set(own)):
        rows = by_date[day]
        note = {"date": day, "rows": len(rows), "shares": sum(r[1] for r in rows)}
        if day in earlier["dates"]:
            at = earlier["dates"].index(day)
            note.update(earlier_rows=earlier["cols"]["n"][at], earlier_shares=earlier["cols"]["sh"][at])
            note["same"] = note["rows"] == note["earlier_rows"] and note["shares"] == note["earlier_shares"]
        else:
            note["same"] = False
        notes.append(note)
    if not own:
        raise ValueError("every date of the archive is already in the one before it")
    return own, notes


def file_summary(item, raw, members, dates, cols, banked_at, carry_from, repeats=()):
    return {"contract": SUMMARY_CONTRACT, "version": VERSION, "file": item["name"], "url": item["url"], "period": item["period"],
            "bytes": len(raw), "sha256": hashlib.sha256(bytes(raw)).hexdigest(), "banked_at": banked_at, "carry_from": carry_from,
            "members": members, "repeats": list(repeats), "first": dates[0], "last": dates[-1], "dates": dates, "cols": cols}


def ledger_row(summary):
    rows = sum(m["rows"] for m in summary["members"])
    controls = sorted({m["control"] for m in summary["members"]})
    return {"url": summary["url"], "period": summary["period"], "bytes": summary["bytes"], "sha256": summary["sha256"],
            "banked_at": summary["banked_at"], "first": summary["first"], "last": summary["last"], "dates": len(summary["dates"]),
            "rows": rows, "control": controls[0] if len(controls) == 1 else "mixed", "carry_from": summary["carry_from"],
            "repeats": summary.get("repeats") or []}


def join(summaries):
    """One table of every date from the files' summaries, which must follow one another without a shared date."""
    dates, cols, files = [], {k: [] for k in COLS}, []
    for summary in sorted(summaries, key=lambda s: tuple(s["period"])):
        if summary.get("contract") != SUMMARY_CONTRACT:
            raise ValueError("not a file summary: %s" % summary.get("file"))
        if dates and summary["first"] <= dates[-1]:
            raise ValueError("%s starts on %s, not after %s" % (summary["file"], summary["first"], dates[-1]))
        if summary["dates"] != sorted(set(summary["dates"])):
            raise ValueError("%s: its dates are not in order" % summary["file"])
        for key in COLS:
            column = summary["cols"][key]
            if len(column) != len(summary["dates"]):
                raise ValueError("%s: column %s is not as long as its dates" % (summary["file"], key))
            cols[key].extend(column)
        dates.extend(summary["dates"])
        files.append(summary["file"])
    return dates, cols, files


def carry_text(carry):
    """The private carry file: one 'security,run' line each, sorted."""
    return "\n".join("%s,%d" % (s, carry[s]) for s in sorted(carry)) + ("\n" if carry else "")


def carry_read(text):
    out = {}
    for line in text.splitlines():
        if line.strip():
            security, run = line.rsplit(",", 1)
            out[security] = int(run)
    return out
