"""Text out of the three shapes Korea's trade ministry publishes a press release in, with the standard library only.

A release is an article page on the ministry's press board. Some months the page carries the release's body; every
month it carries attachments: a Hangul document (.hwpx, a zip of XML, or the older binary .hwp) and a PDF. This module
turns each of the first three into the same thing - a list of lines, one per paragraph or table cell, in reading
order - so one reader of figures serves them all. PDFs are not opened.

Nothing here asks the network; nothing here knows what a release says.
"""
from xml.etree import ElementTree
import html
import io
import re
import struct
import zipfile
import zlib

OLE = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
MOST_BYTES = 40_000_000
BREAKS = re.compile(r"(?i)</(?:td|th|p|tr|div|li|h[1-6]|dt|dd|caption)\s*>|<br\s*/?>")
FREE, END_OF_CHAIN = 0xFFFFFFFF, 0xFFFFFFFE
PARA_TEXT = 0x10 + 51
WIDE = frozenset((1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23))   # control characters that take eight code units


class Unreadable(ValueError):
    """The bytes are not the document they were taken for."""


def tidy(line):
    return re.sub(r"\s+", " ", line.replace(" ", " ").replace("　", " ")).strip()


def kind(raw):
    """'hwpx', 'hwp', 'pdf' or None, by the bytes themselves (an attachment's name is not trusted)."""
    if raw[:8] == OLE:
        return "hwp"
    if raw[:5] == b"%PDF-":
        return "pdf"
    if raw[:4] == b"PK\x03\x04":
        try:
            with zipfile.ZipFile(io.BytesIO(raw)) as z:
                names = z.namelist()
            return "hwpx" if any(n.lower().startswith("contents/section") for n in names) else None
        except zipfile.BadZipFile:
            return None
    return None


def page_lines(raw):
    """An article page as lines: a table cell or a paragraph each, scripts and styles left out."""
    page = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
    page = re.sub(r"(?is)<(script|style|noscript)[^>]*>.*?</\1>", " ", page)
    page = BREAKS.sub("\n", page)
    page = html.unescape(re.sub(r"(?s)<[^>]+>", " ", page))
    return [line for line in (tidy(x) for x in page.split("\n")) if line]


def attachments(raw):
    """(name, address) of each file attached to an article page, in page order; the name may be empty."""
    page = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
    out, seen = [], set()
    for m in re.finditer(r"(?is)<a\b([^>]*?)href=[\"']([^\"']*?/attach/down/[^\"']+)[\"']([^>]*)>(.*?)</a>", page):
        href = html.unescape(m.group(2))
        if href in seen:
            continue
        seen.add(href)
        words = tidy(html.unescape(re.sub(r"(?s)<[^>]+>", " ", m.group(4))))
        title = re.search(r"title=[\"']([^\"']+)[\"']", m.group(1) + " " + m.group(3))
        name = words or (tidy(html.unescape(title.group(1))) if title else "")
        if not re.search(r"\.(hwpx|hwp|pdf|xlsx|xls|zip|odt)\b", name, re.I) and title:
            name = (name + " " + tidy(html.unescape(title.group(1)))).strip()
        out.append((name, href))
    return out


def hwpx_lines(raw):
    """A .hwpx document as lines: each paragraph's own text, a table's cells after the paragraph that holds it."""
    if len(raw) > MOST_BYTES:
        raise Unreadable("the document is larger than any release")
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as z:
            names = sorted((n for n in z.namelist() if re.fullmatch(r"(?i)contents/section\d+\.xml", n)),
                           key=lambda n: int(re.search(r"\d+", n.rsplit("/", 1)[-1]).group(0)))
            if not names:
                raise Unreadable("no section in the document")
            parts = []
            for n in names:
                if z.getinfo(n).file_size > MOST_BYTES:
                    raise Unreadable("a section larger than any release")
                parts.append(z.read(n))
    except zipfile.BadZipFile as exc:
        raise Unreadable("not a zip") from exc
    out = []

    def local(tag):
        return tag.rsplit("}", 1)[-1]

    def paragraph(node):
        own, nested = [], []

        def scan(x):
            for child in x:
                name = local(child.tag)
                if name == "p":
                    nested.append(child)
                elif name == "t":
                    own.append("".join(child.itertext()))
                elif name in ("tab", "fwSpace", "nbSpace", "lineBreak"):
                    own.append(" ")
                else:
                    scan(child)
        scan(node)
        line = tidy("".join(own))
        if line:
            out.append(line)
        for inner in nested:
            paragraph(inner)

    for part in parts:
        try:
            root = ElementTree.fromstring(part)
        except ElementTree.ParseError as exc:
            raise Unreadable("a section that is not XML") from exc
        tops = []

        def find(x):
            for child in x:
                if local(child.tag) == "p":
                    tops.append(child)
                else:
                    find(child)
        find(root)
        for node in tops:
            paragraph(node)
    return out


def _streams(raw):
    """{path: bytes} of every stream in a compound file (the container of a binary .hwp)."""
    if raw[:8] != OLE or len(raw) < 512:
        raise Unreadable("not a compound file")
    if len(raw) > MOST_BYTES:
        raise Unreadable("the document is larger than any release")
    shift, mini_shift = struct.unpack_from("<HH", raw, 30)
    if shift not in (9, 12) or mini_shift != 6:
        raise Unreadable("a sector size no Hangul document uses")
    size = 1 << shift
    n_fat, first_dir, _, cutoff, first_mini, n_mini, first_difat, n_difat = struct.unpack_from("<IIIIIIII", raw, 44)

    def sector(i):
        start = (i + 1) * size
        if i >= FREE - 4 or start + size > len(raw) + size:
            raise Unreadable("a sector outside the file")
        return raw[start:start + size]

    fat_sectors = [x for x in struct.unpack_from("<109I", raw, 76) if x < FREE - 4]
    nxt, guard = first_difat, 0
    while nxt < FREE - 4 and guard < n_difat + 2:
        block = sector(nxt)
        entries = struct.unpack_from("<%dI" % (size // 4), block)
        fat_sectors.extend(x for x in entries[:-1] if x < FREE - 4)
        nxt, guard = entries[-1], guard + 1
    fat = []
    for s in fat_sectors[:max(n_fat, 0) or len(fat_sectors)]:
        fat.extend(struct.unpack_from("<%dI" % (size // 4), sector(s)))

    def chain(start, table, read, most):
        out, i, steps = [], start, 0
        while i < FREE - 4:
            if i >= len(table) or steps > most:
                raise Unreadable("a broken chain of sectors")
            out.append(read(i))
            i, steps = table[i], steps + 1
        return b"".join(out)

    directory = chain(first_dir, fat, sector, len(fat) + 1)
    entries = []
    for at in range(0, len(directory) - 127, 128):
        name_len = struct.unpack_from("<H", directory, at + 64)[0]
        name = directory[at:at + max(0, min(name_len, 64) - 2)].decode("utf-16-le", "replace")
        typ = directory[at + 66]
        left, right, child = struct.unpack_from("<III", directory, at + 68)
        start, length = struct.unpack_from("<IQ", directory, at + 116)
        entries.append((name, typ, left, right, child, start, length if shift == 12 else length & 0xFFFFFFFF))
    if not entries or entries[0][1] != 5:
        raise Unreadable("no root entry")
    mini_stream = chain(entries[0][5], fat, sector, len(fat) + 1) if entries[0][5] < FREE - 4 else b""
    mini_fat = []
    if first_mini < FREE - 4:
        blob = chain(first_mini, fat, sector, len(fat) + 1)
        mini_fat = list(struct.unpack_from("<%dI" % (len(blob) // 4), blob))
    out = {}

    def walk(i, path, depth=0):
        if i >= len(entries) or depth > 200:
            return
        name, typ, left, right, child, start, length = entries[i]
        if left < FREE - 4:
            walk(left, path, depth + 1)
        here = path + name
        if typ == 2:
            if length < cutoff:
                data = chain(start, mini_fat, lambda k: mini_stream[k * 64:(k + 1) * 64], len(mini_fat) + 1) if length else b""
            else:
                data = chain(start, fat, sector, len(fat) + 1)
            out[here] = data[:length]
        elif typ in (1, 5) and child < FREE - 4:
            walk(child, (here + "/") if typ == 1 else "", depth + 1)
        if right < FREE - 4:
            walk(right, path, depth + 1)

    walk(0, "")
    return out


def _records(data):
    at = 0
    while at + 4 <= len(data):
        head = struct.unpack_from("<I", data, at)[0]
        tag, size = head & 0x3FF, head >> 20
        at += 4
        if size == 0xFFF:
            if at + 4 > len(data):
                return
            size = struct.unpack_from("<I", data, at)[0]
            at += 4
        yield tag, data[at:at + size]
        at += size


def _paragraph(payload):
    units = struct.unpack_from("<%dH" % (len(payload) // 2), payload)
    out, i = [], 0
    while i < len(units):
        c = units[i]
        if c >= 32:
            out.append(chr(c))
            i += 1
        elif c in WIDE:
            out.append(" ")
            i += 8
        else:
            out.append(" ")
            i += 1
    text = "".join(out)
    return tidy(text.encode("utf-16", "surrogatepass").decode("utf-16", "replace"))


def hwp_lines(raw):
    """A binary .hwp document as lines: every paragraph of its body, table cells included, in the file's order."""
    streams = _streams(raw)
    names = sorted((n for n in streams if re.fullmatch(r"BodyText/Section\d+", n)), key=lambda n: int(n.rsplit("Section", 1)[-1]))
    if not names:
        raise Unreadable("no body text in the document (a document made for distribution keeps it sealed)")
    header = streams.get("FileHeader", b"")
    packed = bool(header[36] & 1) if len(header) > 36 else True
    if len(header) > 36 and header[36] & 2:
        raise Unreadable("the document is locked with a password")
    out = []
    for n in names:
        data = streams[n]
        if packed:
            try:
                data = zlib.decompressobj(-15).decompress(data, MOST_BYTES)
            except zlib.error as exc:
                raise Unreadable("a section that does not unpack") from exc
        for tag, payload in _records(data):
            if tag == PARA_TEXT:
                line = _paragraph(payload)
                if line:
                    out.append(line)
    return out


def lines(raw):
    """Lines of an attachment, by what its bytes are; None for a kind this module does not open."""
    what = kind(raw)
    if what == "hwpx":
        return hwpx_lines(raw)
    if what == "hwp":
        return hwp_lines(raw)
    return None
