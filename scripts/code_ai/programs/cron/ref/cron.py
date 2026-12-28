import argparse
import json
import re
import sys
from datetime import datetime, timedelta

SHORT = {"@hourly": "0 * * * *", "@daily": "0 0 * * *", "@weekly": "0 0 * * 0", "@monthly": "0 0 1 * *", "@yearly": "0 0 1 1 *"}
MON = {m: i for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split(), 1)}
DOW = {d: i for i, d in enumerate("SUN MON TUE WED THU FRI SAT".split())}
F = "%Y-%m-%d %H:%M"


class Bad(Exception):
    pass


def field(s, lo, hi, names):
    out = set()

    def num(x):
        if x.upper() in names:
            return names[x.upper()]
        if not re.fullmatch(r"\d+", x) or not lo <= int(x) <= hi:
            raise Bad("out of range: " + x)
        return int(x)
    for part in s.split(","):
        body, _, step = part.partition("/")
        if "/" in part and (not re.fullmatch(r"\d+", step) or int(step) == 0):
            raise Bad("wrong step: " + part)
        if body == "*":
            a, b = lo, hi
        elif "-" in body:
            a, b = map(num, body.split("-", 1))
            if a > b:
                raise Bad("runs backwards: " + part)
        else:
            a = num(body)
            b = hi if step else a
        out |= set(range(a, b + 1, int(step or 1)))
    return out


class Rule:
    def __init__(self, s):
        p = SHORT.get(s.strip().lower(), s).split()
        if len(p) != 5:
            raise Bad("five fields are needed: " + s)
        self.mi, self.h, self.d, self.mo = field(p[0], 0, 59, {}), field(p[1], 0, 23, {}), field(p[2], 1, 31, {}), field(p[3], 1, 12, MON)
        self.w = {x % 7 for x in field(p[4], 0, 7, DOW)}
        self.any = p[2] == "*" or p[4] == "*"

    def day(self, t):
        a, b = t.day in self.d, t.isoweekday() % 7 in self.w
        return t.month in self.mo and (a and b if self.any else a or b)

    def after(self, t):
        """times strictly after t"""
        day, n = t.replace(hour=0, minute=0), 0
        while n < 366 * 9:
            if self.day(day):
                for h in sorted(self.h):
                    for m in sorted(self.mi):
                        x = day.replace(hour=h, minute=m)
                        if x > t:
                            n = 0
                            yield x
            day += timedelta(1)
            n += 1


def main():
    p = argparse.ArgumentParser()
    s = p.add_subparsers(dest="cmd", required=True)
    q = s.add_parser("next")
    q.add_argument("rule")
    q.add_argument("--from", dest="a", required=True)
    q.add_argument("--count", type=int, default=1)
    q = s.add_parser("plan")
    q.add_argument("file")
    q.add_argument("--from", dest="a", required=True)
    q.add_argument("--to", dest="b", required=True)
    a = p.parse_args()
    t = datetime.strptime(a.a, F)
    if a.cmd == "next":
        g, out = Rule(a.rule).after(t), []
        for x in g:
            out.append(x.strftime(F))
            if len(out) >= a.count:
                break
        if not out:
            raise Bad("this never happens")
        print("\n".join(out))
        return
    J, end = json.load(open(a.file)), datetime.strptime(a.b, F)
    names = [j["name"] for j in J]
    order, state = [], {}

    def visit(j):
        if state.get(j["name"]) == 1:
            raise Bad("jobs wait for each other")
        if state.get(j["name"]) == 2:
            return
        state[j["name"]] = 1
        for n in j.get("after", []):
            if n not in names:
                raise Bad("unknown job " + n)
            visit(J[names.index(n)])
        state[j["name"]] = 2
        order.append(j["name"])
    for j in J:
        visit(j)
    runs = []
    for j in J:
        for x in Rule(j["when"]).after(t - timedelta(minutes=1)):
            if x >= end:
                break
            runs.append((x, order.index(j["name"]), j["name"]))
    print(json.dumps([[x.strftime(F), n] for x, _, n in sorted(runs)]))


try:
    main()
except Bad as e:
    print(e, file=sys.stderr)
    sys.exit(2)
