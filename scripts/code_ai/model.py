"""The language model that writes the code, on the machine's own processor. It is a public model with a free licence, pinned to one
exact file: the run stops when the file's fingerprint differs. It never learns by changing this file; what it learns is kept beside it
(memory.py), where it can be read, tested and thrown out."""
import hashlib
import os
import time
import urllib.request

HF = "https://huggingface.co/%s/resolve/%s/%s"
MODELS = {   # name: repository, version, file, sha256, licence, how it is spoken to
    "coder7b": ("Qwen/Qwen2.5-Coder-7B-Instruct-GGUF", "main", "qwen2.5-coder-7b-instruct-q4_k_m.gguf", "509287f78cb4d4cf6b3843734733b914b2c158e43e22a7f4bf5e963800894d3c", "Apache 2.0", "chatml"),
    "qwen35-9b": ("unsloth/Qwen3.5-9B-GGUF", "main", "Qwen3.5-9B-Q4_K_M.gguf", "03b74727a860a56338e042c4420bb3f04b2fec5734175f4cb9fa853daf52b7e8", "Apache 2.0", "chatml-nothink"),
    "gptoss20b": ("unsloth/gpt-oss-20b-GGUF", "main", "gpt-oss-20b-Q4_K_M.gguf", "c27536640e410032865dc68781d80a08b98f8db5e93575919af8ccc0568aeb4f", "Apache 2.0", "harmony"),
    "qwen36-35b": ("unsloth/Qwen3.6-35B-A3B-GGUF", "main", "Qwen3.6-35B-A3B-UD-IQ2_M.gguf", "2be7ef1ed7e1af8b10d3829102cf9a6c2bd5ddb64d675b4ece23a60799403d43", "Apache 2.0", "chatml-nothink"),
}
OWN, HELPER = "coder7b", "gptoss20b"                                          # his September model, in a compact file, and the free model that helps and teaches it
LABEL = {"coder7b": "your September model, Qwen2.5 Coder 7B", "gptoss20b": "gpt-oss 20B, a free open model from OpenAI", "qwen35-9b": "Qwen3.5 9B, a free open model", "qwen36-35b": "Qwen3.6 35B, a free open model"}
SYSTEM = "You are a careful programmer. Your code is run and checked at once, so it has to be complete and correct. Answer with code in one block and very few words."


def fetch(name, folder):
    repo, rev, f, want, _, _ = MODELS[name]
    path = os.path.join(folder, f.split("/")[-1])
    if not os.path.exists(path):
        os.makedirs(folder, exist_ok=True)
        req = urllib.request.Request(HF % (repo, rev, f), headers={"User-Agent": "code-ai"})
        with urllib.request.urlopen(req, timeout=60) as r, open(path + ".part", "wb") as w:
            while True:
                b = r.read(1 << 22)
                if not b:
                    break
                w.write(b)
        os.replace(path + ".part", path)
    x = hashlib.sha256()
    with open(path, "rb") as r:
        for b in iter(lambda: r.read(1 << 22), b""):
            x.update(b)
    if want and x.hexdigest() != want:
        os.remove(path)
        raise SystemExit("the model file is not the one that was chosen")
    return path, x.hexdigest(), os.path.getsize(path)


def render(style, turns):
    """turns: [(role, text)] with roles system, user, assistant"""
    if style == "harmony":
        s = "<|start|>system<|message|>You are ChatGPT, a large language model trained by OpenAI.\nKnowledge cutoff: 2024-06\n\nReasoning: low\n\n# Valid channels: analysis, commentary, final. Channel must be included for every message.<|end|>"
        for r, t in turns:
            s += {"system": "<|start|>developer<|message|># Instructions\n\n%s<|end|>", "user": "<|start|>user<|message|>%s<|end|>", "assistant": "<|start|>assistant<|channel|>final<|message|>%s<|end|>"}[r] % t
        return s + "<|start|>assistant"
    s = "".join("<|im_start|>%s\n%s<|im_end|>\n" % tuple(x) for x in turns)
    return s + "<|im_start|>assistant\n" + ("<think>\n\n</think>\n\n" if style == "chatml-nothink" else "")


class Model:
    def __init__(self, name, path, ctx=6144, threads=None):
        from llama_cpp import Llama
        self.style = MODELS[name][5]
        self.llm = Llama(model_path=path, n_ctx=ctx, n_threads=threads or os.cpu_count(), n_batch=512, use_mmap=True, verbose=False, seed=1)
        self.tokens_out = self.tokens_in = 0
        self.seconds = 0.0

    def say(self, turns, most=700, temperature=0.0, seed=1):
        t0 = time.time()
        toks = self.llm.tokenize(render(self.style, turns).encode(), add_bos=False, special=True)
        if len(toks) + most > self.llm.n_ctx():
            return ""
        r = self.llm.create_completion(prompt=toks, max_tokens=most * (3 if self.style == "harmony" else 1), temperature=temperature, top_p=0.95 if temperature else 1.0, seed=seed,
                                       stop=["<|im_end|>", "<|endoftext|>", "<|return|>"], repeat_penalty=1.0)
        self.seconds += time.time() - t0
        self.tokens_in += len(toks)
        self.tokens_out += r["usage"]["completion_tokens"]
        text = self.raw = r["choices"][0]["text"]                             # raw: also what it only thought
        if self.style == "harmony":
            text = text.split("<|message|>")[-1].replace("<|end|>", "") if "final<|message|>" in text else ""
        return text
