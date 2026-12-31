# the live check from main, run here because its own queue is long; keeps pictures
import subprocess, sys, pathlib
out = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else __import__("os").environ.get("RUNNER_TEMP", "/tmp") + "/out")
d = pathlib.Path("/tmp/main")
subprocess.run(["git", "clone", "-q", "--depth", "1", "https://github.com/ElMooro/si", str(d)], check=True)
f = d / "aws/ops/STAGED/ops_19800_new_orders_live.py"
s = f.read_text()
s = s.replace('                r.log("%s: %s %s" % (label', '                page.screenshot(path="' + str(out) + '/%s-top.png" % label); page.screenshot(path="' + str(out) + '/%s-all.png" % label, full_page=True)\n                r.log("%s: %s %s" % (label', 1)
s = s.replace("            tiles = page.evaluate(", '            page.screenshot(path="' + str(out) + '/menu.png")\n            tiles = page.evaluate(', 1)
f.write_text(s)
p = subprocess.run([sys.executable, str(f)], cwd=d, capture_output=True, text=True)
print(p.stdout[-9000:], p.stderr[-2500:], "rc", p.returncode)
