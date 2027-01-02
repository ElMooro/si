"""One round of training for his own coding AI: LoRA on Qwen2.5-Coder-7B-Instruct (Apache 2.0), from lessons that were run and passed.
Stands alone, so that it can run on any machine with a graphics card (made for Kaggle's free two T4 cards) and, with a tiny model, on a plain one
for the rehearsal. The model itself is never changed: the result is a small file laid on top of it, which can be taken off again.

  python3 train.py --lessons lessons.jsonl.gz --out out [--base Qwen/...] [--hours 10] [--epochs 2] [--steps N]
With more than one card start it with: torchrun --nproc_per_node 2 train.py ...
lessons.jsonl.gz: one {"id", "ask", "answer", "weight"} a line. The system words are the ones the model hears at work (first line: {"system": ...})."""
import argparse
import gzip
import hashlib
import json
import math
import os
import random
import time

import torch
import torch.distributed as dist
from peft import LoraConfig, get_peft_model
from transformers import AutoModelForCausalLM, AutoTokenizer

T0 = time.time()
BASE = "Qwen/Qwen2.5-Coder-7B-Instruct"
WHERE = ["q_proj", "k_proj", "v_proj", "o_proj", "up_proj", "down_proj", "gate_proj"]


def examples(tok, path, longest):
    """[(ids, first answer token)], and the words that open every talk"""
    rows = [json.loads(x) for x in gzip.open(path, "rt", encoding="utf-8")]
    system, out, long = rows[0]["system"], [], 0
    for r in rows[1:]:
        ask = "<|im_start|>system\n%s<|im_end|>\n<|im_start|>user\n%s<|im_end|>\n<|im_start|>assistant\n" % (system, r["ask"])
        a = tok(ask, add_special_tokens=False)["input_ids"]
        b = tok(r["answer"] + "<|im_end|>\n", add_special_tokens=False)["input_ids"]
        if len(a) + len(b) > longest:
            long += 1
            continue
        held = int(hashlib.sha256(("held" + r["id"]).encode()).hexdigest()[:8], 16) % 50 == 0   # one in fifty is only watched, never learned
        out.append((a + b, len(a), held, r.get("weight", 1)))
    return out, long


def batches(rows, budget, rng):
    """Groups of similar length, at most `budget` tokens with the filling."""
    rows = sorted(rows, key=lambda r: len(r[0]) + rng.random())
    out, now = [], []
    for r in rows:
        if now and max(len(r[0]), len(now[-1][0])) * (len(now) + 1) > budget:
            out.append(now)
            now = []
        now.append(r)
    if now:
        out.append(now)
    rng.shuffle(out)
    return out


def tensors(b, pad, dev):
    n = max(len(r[0]) for r in b)
    ids = torch.tensor([r[0] + [pad] * (n - len(r[0])) for r in b], device=dev)
    lab = torch.tensor([[-100] * r[1] + r[0][r[1]:] + [-100] * (n - len(r[0])) for r in b], device=dev)
    return ids, (torch.arange(n, device=dev)[None] < torch.tensor([len(r[0]) for r in b], device=dev)[:, None]).long(), lab


def loss_of(model, b, pad, dev, half):
    ids, mask, lab = tensors(b, pad, dev)
    with torch.autocast(dev.type, dtype=half, enabled=dev.type == "cuda"):
        logits = model(input_ids=ids, attention_mask=mask, use_cache=False).logits
    return torch.nn.functional.cross_entropy(logits[:, :-1].float().reshape(-1, logits.size(-1)), lab[:, 1:].reshape(-1), ignore_index=-100, reduction="sum"), int((lab[:, 1:] != -100).sum())


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--lessons", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--base", default=BASE)
    p.add_argument("--hours", type=float, default=10.5)
    p.add_argument("--epochs", type=float, default=2)
    p.add_argument("--steps", type=int, default=0)
    p.add_argument("--rate", type=float, default=1e-4)
    p.add_argument("--rank", type=int, default=16)
    p.add_argument("--longest", type=int, default=1536)
    p.add_argument("--tokens", type=int, default=2048, help="in one pass of one card")
    p.add_argument("--gather", type=int, default=4, help="passes before the model moves")
    a = p.parse_args()
    world, me, card = int(os.environ.get("WORLD_SIZE", 1)), int(os.environ.get("RANK", 0)), int(os.environ.get("LOCAL_RANK", 0))
    gpu = torch.cuda.is_available()
    dev = torch.device("cuda", card) if gpu else torch.device("cpu")
    if world > 1:
        dist.init_process_group("nccl" if gpu else "gloo")
    if gpu:
        torch.cuda.set_device(dev)
    say = (lambda *x: print(*x, flush=True)) if me == 0 else (lambda *x: None)
    random.seed(7)
    torch.manual_seed(7)
    tok = AutoTokenizer.from_pretrained(a.base)
    rows, long = examples(tok, a.lessons, a.longest)
    held = [r for r in rows if r[2]][:400]
    learn = [r for r in rows if not r[2] for _ in range(int(r[3]))]
    half = torch.float16
    if gpu:
        from transformers import BitsAndBytesConfig
        model = AutoModelForCausalLM.from_pretrained(a.base, device_map={"": card}, dtype=half, attn_implementation="sdpa",
                                                     quantization_config=BitsAndBytesConfig(load_in_4bit=True, bnb_4bit_quant_type="nf4", bnb_4bit_use_double_quant=True, bnb_4bit_compute_dtype=half))
    else:
        model = AutoModelForCausalLM.from_pretrained(a.base, dtype=torch.float32)
    model.config.use_cache = False
    model.gradient_checkpointing_enable(gradient_checkpointing_kwargs={"use_reentrant": False})
    model.enable_input_require_grads()
    model = get_peft_model(model, LoraConfig(r=a.rank, lora_alpha=a.rank, lora_dropout=.05, target_modules=WHERE, task_type="CAUSAL_LM", bias="none"))
    ours = [q for q in model.parameters() if q.requires_grad]
    for q in ours:
        q.data = q.data.float()
        if world > 1:
            dist.broadcast(q.data, 0)
    opt = torch.optim.AdamW(ours, lr=a.rate, weight_decay=.01, betas=(.9, .98))
    scaler = torch.amp.GradScaler("cuda", enabled=gpu, init_scale=2.0 ** 12)
    pad = tok.pad_token_id if tok.pad_token_id is not None else tok.eos_token_id
    plan = [b for e in range(math.ceil(a.epochs)) for b in batches(learn, a.tokens, random.Random(e))]
    plan = plan[: int(len(plan) * a.epochs / math.ceil(a.epochs))]
    group = a.gather * world
    steps = a.steps or max(1, len(plan) // group)
    say("lessons", len(rows), "left out as too long", long, "watched only", len(held), "tokens an epoch", sum(len(r[0]) for r in learn), "steps", steps, "cards", world)

    def watch():
        model.eval()
        s = torch.zeros(2, device=dev, dtype=torch.float64)
        with torch.no_grad():
            for b in batches(held, a.tokens, random.Random(0))[me::world]:
                x, n = loss_of(model, b, pad, dev, half)
                s += torch.tensor([float(x), n], device=dev, dtype=torch.float64)
        if world > 1:
            dist.all_reduce(s)
        model.train()
        return round(float(s[0] / max(1, s[1])), 4)

    first, log, seen, why, done = watch(), [], 0, "all lessons read", 0
    say("held-out loss before", first)
    model.train()
    for step in range(steps):
        late = torch.tensor([float(time.time() - T0 > a.hours * 3600)], device=dev)
        if world > 1:
            dist.all_reduce(late, op=dist.ReduceOp.MAX)
        if late.item():
            why = "time"
            break
        part = 1 - step / steps
        for g in opt.param_groups:
            g["lr"] = a.rate * min(1, (step + 1) / max(1, steps * .03)) * (.1 + .9 * part)
        mine = plan[step * group: (step + 1) * group][me::world] or plan[:1]
        total = torch.zeros(2, device=dev, dtype=torch.float64)
        for b in mine:
            x, n = loss_of(model, b, pad, dev, half)
            scaler.scale(x / 1000).backward()                                 # divided by the true number of words below
            total += torch.tensor([float(x.detach()), n], device=dev, dtype=torch.float64)
            seen += sum(len(r[0]) for r in b)
        if world > 1:
            dist.all_reduce(total)
        scaler.unscale_(opt)
        for q in ours:
            if q.grad is None:
                q.grad = torch.zeros_like(q)
            if world > 1:
                dist.all_reduce(q.grad)
            q.grad.mul_(1000 / max(1.0, float(total[1])))
        torch.nn.utils.clip_grad_norm_(ours, 1.0)
        scaler.step(opt)
        scaler.update()
        opt.zero_grad(set_to_none=True)
        done = step + 1
        if step % 20 == 0 or done == steps:
            log.append([done, round(float(total[0] / max(1.0, float(total[1]))), 4), round(time.time() - T0)])
            say("step", *log[-1], "of", steps, "tokens a second", round(seen * world / max(1, time.time() - T0)))
    last = watch()
    say("held-out loss after", last, why)
    if me == 0:
        model.save_pretrained(a.out)
        json.dump({"base": a.base, "lessons": len(rows), "learned": len(learn), "too_long": long, "watched": len(held), "loss_before": first, "loss_after": last, "steps": done, "planned": steps, "why": why, "rank": a.rank, "rate": a.rate, "epochs": a.epochs,
                   "minutes": round((time.time() - T0) / 60, 1), "cards": world, "log": log}, open(os.path.join(a.out, "report.json"), "w"))
    if world > 1:
        dist.barrier()
        dist.destroy_process_group()


if __name__ == "__main__":
    main()
