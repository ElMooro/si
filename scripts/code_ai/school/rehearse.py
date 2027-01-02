"""The whole training, small: a tiny model of the same family learns a few public lessons on a plain machine, and the result has to load and to change its answers."""
import gzip
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lessons as L  # noqa: E402
import loop as O  # noqa: E402
import model as M  # noqa: E402
import tasks as T  # noqa: E402

if sys.argv[1] == "lessons":
    D, rows = T.load(os.environ["CODE_AI_DATA"]), []
    for n, r in sorted(D[("practice", "python")].items()):
        try:
            right = T.right_code(r)
        except (SyntaxError, ValueError, TypeError):
            continue
        if len(rows) == 160:
            break
        t = T.fn_task("practice", "python", r, "practice")
        rows.append({"id": t["id"], "kind": "python", "shelf": "practice", "ask": T.ask_of(t), "answer": "```python\n%s```" % right, "ok": True, "said": "", "again": False})
    open(sys.argv[2], "wb").write(O.lesson_file(L.take(L.fresh(), rows, "2026-12-28"), set(), M.SYSTEM))
else:
    from llama_cpp import Llama
    base, lay = sys.argv[2:4]
    rep = json.load(open(sys.argv[4]))
    print({k: v for k, v in rep.items() if k != "log"})
    assert rep["loss_after"] < rep["loss_before"] - .02, "it learned nothing"
    ask = M.render("chatml", [("system", M.SYSTEM), ("user", "Write this Python function.\n\n```python\ndef add_all(xs):\n    \"\"\"Give the sum of the numbers.\"\"\"\n```\nKeep its name and its parameters. Give the whole function in one Python code block, without examples or a main program.")])
    said = []
    for x in (None, lay):
        m = Llama(model_path=base, n_ctx=1024, verbose=False, seed=1, lora_path=x)
        said.append(m.create_completion(prompt=m.tokenize(ask.encode(), add_bos=False, special=True), max_tokens=160, temperature=0, stop=["<|im_end|>"])["choices"][0]["text"])
        del m
        print("----", "with the lessons" if x else "plain", "\n" + said[-1], flush=True)
    assert said[0] != said[1], "the file changes nothing"
