def mini(src):
    return run("mini.py", "p.mini", files={"p.mini": src})


def prints(src, want):
    o = mini(src)
    ok(o.code == 0, "this program should run:\n%s\nit stopped: %s" % (src[:400], o.err.strip()[-300:]))
    ok(o.out.split("\n")[:-1] == want.split("\n"), "this program:\n%s\nshould print\n%s\nit printed\n%s" % (src[:400], want[:200], o.out[:200]))


def fails(src, line, before=""):
    o = mini(src)
    ok(o.code == 1 and o.err.strip().startswith("line %d:" % line), "this program:\n%s\nshould stop with exit code 1 and a message that starts with 'line %d:'; the code was %d and stderr %r" % (src[:300], line, o.code, o.err[-200:]))
    ok(o.out.strip() == before, "before the mistake it should print %r, it printed %r" % (before, o.out[:200]))


@shown()
def numbers_and_order():
    prints('let x = 1 + 2 * 3\nprint x, "ok"\nprint 6 / 2, 7 / 2, 7 % 4\nprint -2 * (3 - 5)\nprint 1 < 2 and not 3 == 4\n', "7 ok\n3 3.5 3\n4\ntrue")


@shown()
def loops_and_functions():
    prints('func fact(n)\n  if n < 2\n    return 1\n  end\n  return n * fact(n - 1)\nend\nlet i = 1\nwhile i <= 4\n  print "f" + i, fact(i)\n  i = i + 1\nend\n', "f1 1\nf2 2\nf3 6\nf4 24")


@shown()
def mistakes():
    fails('print 1\nprint 2 / 0\n', 2, "1")
    fails('let a = 1\n\nb = 2\n', 3)
    fails('let a = 1\nif a == 1\nprint a\n', 2)


@hidden()
def scopes():
    prints('let n = 0\nfunc bump()\n  n = n + 1\n  let n = 50\n  n = n + 1\n  return n\nend\nprint bump(), n\nfunc even(k)\n if k == 0\n  return true\n else\n  return odd(k - 1)\n end\nend\nfunc odd(k)\n if k == 0\n  return false\n end\n return even(k - 1)\nend\nprint even(10), odd(10)\n', "51 1\ntrue false")


@hidden()
def details():
    prints('func side()\n print "called"\n return true\nend\nif false and side()\n print "no"\nelse\n print "a # b" # end\nend\nprint true or side()\nlet s = "x"\nlet i = 3\nwhile i > 0\n if i % 2 == 1\n  s = s + i\n end\n i = i - 1\nend\nprint s, s == "x31", "a" != "b"\nfunc nothing()\n let q = 1\nend\nprint nothing()\nprint 2 - 3 - 4, 100 / 10 / 5, not true or true\n', "a # b\ntrue\nx31 true true\n0\n-5 2 true")


@hidden()
def more_mistakes():
    fails('func f(a)\n return a + true\nend\nprint "go"\nprint f(1)\n', 2, "go")
    fails('func f(a)\n return a\nend\nlet y = f(1, 2)\n', 4)
    fails('let x = (1 + 2\n', 1)
    fails('print 1\nprint nobody(3)\n', 2, "1")


@shown(2)
def lists():
    prints('let a = [1, 2, "x"]\nprint a, len(a), a[0], a[-1]\na[0] = 5\npush(a, [7, []])\nprint a\nlet s = 0\nfor v in [1, 2, 3]\n s = s + v\nend\nprint s, len("four"), len([])\n', "[1, 2, x] 3 1 x\n[5, 2, x, [7, []]]\n6 4 0")
    fails('let a = [1]\nprint a[1]\n', 2)


@hidden(2)
def lists_deeper():
    prints('func sort(a)\n let i = 0\n while i < len(a)\n  let j = i + 1\n  while j < len(a)\n   if a[j] < a[i]\n    let t = a[i]\n    a[i] = a[j]\n    a[j] = t\n   end\n   j = j + 1\n  end\n  i = i + 1\n end\n return a\nend\nlet b = [5, 3, 9, 1]\nsort(b)\nprint b\nlet m = [[1, 2], [3, 4]]\nm[1][0] = 7\nprint m[1][0] + m[0][1], m\nfor r in m\n for v in r\n  print v\n end\nend\n', "[1, 3, 5, 9]\n9 [[1, 2], [7, 4]]\n1\n2\n7\n4")
    fails('let a = []\npush(a, 1)\nfor v in a\n print v\n print a[v]\nend\n', 5, "1")
