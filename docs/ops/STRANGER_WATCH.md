# Did a stranger get anything?

Khalid, 2026-12-25: "I wouldnt worry about it too much right now. Let's monitor to see if any more scrapping is successful first before we go
nuclear about it". The lock (`SIGN_IN_DOOR.md`) refuses strangers; this watch looks whether any of them got something all the same.

## Read the result (nothing to know beforehand, no key needed)

- `https://raw.githubusercontent.com/ElMooro/si/stranger-watch/README.md`: one sentence and a table by day.
- `https://raw.githubusercontent.com/ElMooro/si/stranger-watch/counts.json`: the same for a program. `gh api "repos/ElMooro/si/contents/counts.json?ref=stranger-watch" -H "Accept: application/vnd.github.raw"` gives it without GitHub's five minutes of delay.

| Field | Meaning |
|---|---|
| `total_since_the_lock.strangers_who_got_something` | the answer. 0 = nobody. It goes down only when something counted turns out to be open on purpose or another project's; `corrected` then says how many and when |
| `days.<date>.strangers_who_got_something`, `.by_place` | the same by day (UTC) and by place |
| `last_success_seen` | when a look last found one; missing = never |
| `last_look.why` | how many of each kind the last look found, by place |
| `refused` | requests by strangers that got nothing. Not an alarm |
| `old_pass_tried_by_strangers` | the lock's first pass, readable in old versions of this code, tried from outside after it was switched off. Somebody has it, and it opens nothing |
| `looked_at` | when it last looked. **Older than 12 hours = the watch itself has stopped: say that, not "nobody"** |
| `gap`, `cut_short` | true = something was not looked at (more than seven days without a look, or more rows than one question may answer) |
| `last_test` | the planted success and refusal: both must be true |

## What counts

A success is an answer with content (200, 206, 304) to a request that is not his app, his engine or our own check:

- it carried nothing at all, and what it got is not on the short list of things open on purpose (the installer and its update file, the phone's way back after a sign-in, `robots.txt`, the start-up files of a fresh app, two health lines);
- it carried the pass, the key or the bucket's word, the present or an earlier one, from a network that is not GitHub's runners, Amazon's Virginia region, Cloudflare or a small network where one of his own devices is;
- it carried an app's cookie from a device that is not one of his;
- an engine or gateway that is not behind the lock's guard answered, and gives something to nobody in particular as well.

Only JustHodl is watched (Khalid, 2026-12-30: "Only focus on jushodl"). Other projects live in the same Amazon account and may be public. None of them is left out by name: at every
look `aws/ops/checks/reach.py` asks of each gateway and engine that answered whether every right it holds stays inside its own project's things, and whether its settings hold anything
of JustHodl's. Only then neither its answers nor its refusals count. What can't be read, belongs to no project (the tag `project`, or its stack), or has one right beyond its own
things counts as before, so a new opening to our data still raises the alarm.

| Place | Read from | How far back |
|---|---|---|
| both sites, the data, AI and price proxies | Cloudflare's log of every request to our Workers | 7 days |
| the stored files | the bucket's access log, one sixteenth of it, two and a half hours late | as long as the log is kept |
| the engines' own addresses and the gateways | Amazon's counts of requests and refusals, every six hours | 15 months |

Before a request that carried nothing is called a success (three false alarms on 2026-12-26):

- what is open on purpose is read from the lock's own lists (the bucket's policy, the Workers' code), not kept beside them;
- it is asked once more, word for word, as nobody. Only if the answer is the same as then and gives nothing away (empty, or at most 64 characters without a single figure) it isn't
  counted; `last_look.answers_with_nothing_in_them` says how many. Data, another answer than then, or any doubt: it counts, also when the gap has been closed since;
- our own checks that ask as strangers carry a mark (`aws/ops/checks/own_check.py`): it opens nothing, lasts a day, and is believed only from a GitHub runner or our Amazon region.
  `last_look.our_own_checks` says how many were answered. **A new check that asks as a stranger must send `own_check.headers(url)`**, or it raises the alarm.

A request with a pass, a key or a cookie from a strange network is never asked again: it always counts.

## What it cannot see

- **The public code on GitHub.** Whoever copies the repository is not in any log of ours. GitHub shows visits and copies of the last 14 days to the owner only: repository, Insights, Traffic. Our own runners copy it on every run (`github.our_own_runs_today`), so only a jump beside that number means anything, and it never says who or what they read.
- Somebody with a present or earlier pass who asks from a GitHub runner, from Amazon in Virginia or from a Cloudflare Worker looks like us. The earlier pass opens nothing since it was replaced on 2026-12-25.
- The stored files are read as a sample: a single download can be missed, fifty are seen 96 times in 100.
- The pages themselves, without the data, are the same files as in the public code; whoever reads them there is not seen here.
- What a signed-in device of his does with the data afterwards.

## Run it

Workflow **Stranger watch**: hourly by itself (GitHub often leaves out runs, so a look can be some hours old; nothing is skipped, each look starts where the last ended).
By hand: `run`; `test` plants one harmless success and one refusal and reads them back from the real log; `survey` looks without counting; `detail` gives the findings with
paths and addresses, sealed to the certificate given in `seal_to` (never put a detail in a public place). Details lie in the private bucket under `stranger-watch/detail/`.
Costs about a dollar a month of log reads. Rules: `scripts/stranger_watch.py`; tests: `tests/deployment/test_stranger_watch.py`.
A new address that is open on purpose goes into `OPEN` there, or it raises the alarm.
The next look then takes it off the count by itself. What the data proxy's crawler gate answers with a fixed text of its own is read from the Worker's code.
