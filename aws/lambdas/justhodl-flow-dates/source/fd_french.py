"""fd_french -- reads Kenneth French's daily portfolio files (stocks as they were listed at the time, so nothing is left out
because it later failed). Pure, no I/O."""
import re


def read(text):
    """(column names, {iso date: [percent]}) of the first block, the one weighted by company size"""
    head, out = None, {}
    for ln in text.splitlines():
        p = [q.strip() for q in ln.split(",")]
        if re.fullmatch(r"\d{8}", p[0]):
            d = "%s-%s-%s" % (p[0][:4], p[0][4:6], p[0][6:])
            if d in out or (out and d < last):
                break
            out[d], last = [float(q) if q and float(q) > -99 else None for q in p[1:]], d
        elif len(p) > 3 and not out:
            head = p[1:]
    return head, out


def level(rows, col):
    """an index that starts at 100 from one column of daily percent returns"""
    p, out = 100.0, []
    for d in sorted(rows):
        v = rows[d][col]
        if v is not None:
            p *= 1 + v / 100
            out.append((d, p))
    return out
