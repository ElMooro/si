def nx(rule, frm, want, n=None):
    o = run("cron.py", "next", rule, "--from", frm, *(["--count", n] if n else []))
    ok(o.code == 0, "%s from %s stopped with code %d: %s" % (rule, frm, o.code, o.err.strip()[-200:]))
    ok(o.out.split("\n")[:-1] == want, "%s from %s should give %s, it gives %s" % (rule, frm, want, o.out.split("\n")[:-1][:6]))


def no(rule):
    o = run("cron.py", "next", rule, "--from", "2026-01-01 00:00")
    ok(o.code == 2 and o.err.strip(), "%r should stop with exit code 2 and a message; the code was %d" % (rule, o.code))


@shown()
def working_hours():
    nx("*/15 9-17 * * MON-FRI", "2026-12-24 17:46", ["2026-12-25 09:00", "2026-12-25 09:15", "2026-12-25 09:30"], 3)
    nx("0 0 1 jan *", "2026-01-01 00:00", ["2027-01-01 00:00"])


@shown()
def wrong_rules():
    no("* * * *"), no("60 * * * *"), no("0 0 30 2 *")


J = [{"name": "report", "when": "0 6 * * *", "after": ["export"]}, {"name": "export", "when": "0 */6 * * *"}]


def plan(jobs, a, b):
    return run("cron.py", "plan", "j.json", "--from", a, "--to", b, files={"j.json": json.dumps(jobs)})


@shown()
def a_plan():
    eq(js(plan(J, "2026-12-24 00:00", "2026-12-24 12:00")), [["2026-12-24 00:00", "export"], ["2026-12-24 06:00", "export"], ["2026-12-24 06:00", "report"]], "the plan")


@hidden()
def days_and_weekdays():
    nx("0 12 13 * 5", "2026-11-13 12:00", ["2026-11-20 12:00", "2026-11-27 12:00", "2026-12-04 12:00", "2026-12-11 12:00", "2026-12-13 12:00"], 5)
    nx("5 4 * * 7", "2026-12-26 00:00", ["2026-12-27 04:05"]), nx("0 0 29 2 *", "2026-01-01 00:00", ["2028-02-29 00:00", "2032-02-29 00:00"], 2)


@hidden()
def lists_steps_words():
    nx("7/20,0 0,23 * * *", "2026-03-01 23:26", ["2026-03-01 23:27", "2026-03-01 23:47", "2026-03-02 00:00", "2026-03-02 00:07"], 4)
    nx("@weekly", "2026-12-28 10:00", ["2027-01-03 00:00"]), nx("0 0 31 * *", "2026-01-31 00:00", ["2026-03-31 00:00"]), nx("10-20/5 8 * feb-MAR sun", "2026-02-27 00:00", ["2026-03-01 08:10", "2026-03-01 08:15", "2026-03-01 08:20", "2026-03-08 08:10"], 4)


@hidden()
def more_wrong_rules():
    for r in ("5-1 * * * *", "*/0 * * * *", "a * * * *", "0 24 * * *", "0 0 0 * *", "@often"):
        no(r)


@hidden()
def plans():
    j = [{"name": "c", "when": "0 0 * * *", "after": ["b"]}, {"name": "x", "when": "0 0 * * *"}, {"name": "b", "when": "0 0 * * *", "after": ["a"]}, {"name": "a", "when": "0 0 * * *"}, {"name": "late", "when": "30 0 * * *", "after": ["never"]}, {"name": "never", "when": "0 5 1 1 *"}]
    d = [n for _, n in js(plan(j, "2026-12-24 00:00", "2026-12-24 01:00"))]
    ok(sorted(d) == ["a", "b", "c", "late", "x"] and d.index("a") < d.index("b") < d.index("c") and d[-1] == "late", "a before b before c, late at the end; it gave %s" % d)
    ok(plan([{"name": "a", "when": "@daily", "after": ["b"]}, {"name": "b", "when": "@daily", "after": ["a"]}], "2026-01-01 00:00", "2026-01-02 00:00").code == 2, "a circle should give exit code 2")
    ok(plan([{"name": "a", "when": "@daily", "after": ["zz"]}], "2026-01-01 00:00", "2026-01-02 00:00").code == 2, "an unknown job in after should give exit code 2")
