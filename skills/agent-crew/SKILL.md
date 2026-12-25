---
name: agent-crew
description: |
  Run outside CLI agents (codex, pi, agy) through Axon, as headless workers or one window each, to do, split, duplicate or review work. Use for "让 codex 去做", "让 pi 也做一遍", "让 agy 审一下", "起几个 agent 分头审", "开几个窗口跑", "fan this out".
argument-hint: "[<the work>] [<who: <tool>|<tool>:<model>:<effort>>]"
disable-model-invocation: false
---

# agent-crew

Get work done by agents that aren't you, one worker or window each, with results that come back checkable. "Window" below means either.

| Shape | What it is | Writes? |
|---|---|---|
| **Delegate** | one agent, one job | yes |
| **Split** | several agents, disjoint pieces of one job | yes |
| **Duplicate** | several agents, the *same* job, independently, to compare answers on a hard problem | yes |
| **Review** | several agents, one artifact, one angle each | no |

Whether they write decides the setup: see "Isolate the writers".

## 1. Pick the models, asking once

A window runs a **pick**, `<tool>:<model>:<effort>`, e.g. `codex:gpt-6-astra:high`; a bare `<tool>` is that tool's own default. Models change often, so ask the script, not your memory:

```sh
S=<directory of this SKILL.md>/scripts/crew-models.py
$S tools                     # registered tools: usable?, in the default lineup?, what the footer shows
$S catalog                   # every model and the efforts it accepts
$S check <pick>...           # usable now? exit 1 if not
$S assign <n> <pick>...      # n windows -> one pick each, unusable ones dropped, the rest rotated
$S headless <pick>           # the options for `axon worker spawn`
$S launch <pick>             # the command to run in a window
```

- Picks already given (the user named them, or an sdd CR has a `.reviewers` file): use them, don't ask.
- Otherwise ask once before the first window: run `catalog`, recommend a lineup, offer "each tool's default" too. The answer covers the whole job, rechecks and later rounds included.
- Neighbouring windows in **duplicate** and **review** run different *models*. Two tools on the same model is one opinion twice.

The default lineup is `~/.config/agent-crew/config.json` (`{"default_tools": [...]}`). Adding a tool means adding an adapter file; see `$S --help`. Axon must recognise the tool as an agent, or no brief can be delivered to it.

## 2. Launch

**Headless by default**: the brief is known, nobody will type into it, and the report is all you need. This covers most reviews, splits and duplicates.

```sh
KEY=$(axon worker spawn <document> "<headline>" --cwd <absolute path> --name <name> $($S headless <pick>))
```

This also dispatches the brief, so write it first (section 4) and skip the separate dispatch. `axon worker list` and `axon peek "$KEY"` show how it is going.

**A window** when the user wants to watch or take over, when the agent has to wait for something of its own (its own reviewers, a long background job), when it must hand out work itself, or when `headless` refuses the tool:

```sh
KEY=$(axon new --session agents --window <name> --cwd <absolute path> --cmd "$($S launch <pick>)")
```

- Keep each `KEY`: it is the address for the brief, the recheck and the close. `axon tree` shows it again.
- One window per agent, named after its job (`codex-migrate`, `pi-arith`).
- **Never your own `-p` or pipe.** Both hide everything until the run ends, which looks the same as a process that never started. `axon worker spawn` is the way to run without a window.
- **Always through `headless` or `launch`.** They refuse an unusable pick, and carry the flags each tool needs to run unattended.
- `axon new` exits non-zero when Axon isn't running (`axon service status`). Say so; don't fall back to something else silently.

For a window, dispatch the brief right away (section 4); Axon holds it until the agent is ready. Then `axon peek "$KEY"` once and compare the footer with the pick. **Substitute without asking** when a pick is unusable, the footer doesn't match, or the window is out of quota or signed out (it exits within seconds, the footer shows 0% left, or the screen asks for a login): next usable pick in the lineup, else the tool's default. A worker that is out of quota or signed out reports `BLOCKED: [worker] ...` with the reason; swap it the same way. Leave the lineup file alone, and say in the report which window was swapped and why.

## 3. Isolate the writers

Reviewers can share one checkout. **Writers cannot**: they overwrite each other's edits and stage each other's files, and none of them notices.

- One worktree per writing agent, passed as `--cwd`. Same name for window and branch.
- Duplicate mode always needs this; split mode too, unless the pieces are in different repos.
- Use the project's own worktree convention if it has one.
- Each brief says which tree is that agent's and that the others are off limits.
- The merge is yours, never a crew member's.

## 4. Cut the work and brief it

The cut must be **disjoint**. Split along file and module boundaries. Review along axes that fail independently (correctness, arithmetic, concurrency, scope, tests, operability), and skip axes the artifact can't fail. For an sdd review the lane table in `sdd/references/review-lanes.md` is the cut.

Deliver each brief with the **`axon-dispatch`** skill and follow its rules for the document and the brief: one document per window, always in the **main checkout's** `docs/axon-channel/`, also when the agent works in a worktree. A crew brief also names:

- the boundary: `read only, do not edit code` for reviewers; which paths are theirs for writers;
- its own **output path**, and for reviews a **finding-id prefix**, so no two windows write the same file.

Dispatch them all, then do something else. They knock back when done; don't poll. If you are not in an Axon pane yourself, nothing can knock: use the background wait in `axon-dispatch`, one loop over all the documents.

## 5. Check what comes back

- **Delegate / split**: `DONE` is a claim. Read the diff and run the tests yourself. Have the brief ask what was skipped or worked around, or you won't hear about it.
- **Duplicate**: say which solution you take and why. Where the two diverge is usually where the problem was hard.
- **Review**: a finding is a claim too. Check the `file:line`, what the code really does, and what the cited rule really says. Drop what doesn't hold and say how many and why; mark what you can't check "unverified". Merge into one file, keeping the sharper statement where lanes overlap. **The strictest lane's verdict is the overall verdict.**

Report which windows ran on which pick, what each produced, and the merged outcome. A window that produced nothing didn't run; that is not the same as finding nothing.

## 6. Breaking camp

Finished windows pile up until nobody can tell which one is working, so settle each one when its results are in, verified and relayed:

- **Headless workers, agy review windows, and unattended flows like `/auto-cr`: close them yourself**, no question.
- **Anything else: ask first.** The user may want to read the reasoning or take over the pane.
- **A review window whose findings are still being fixed stays open** until the recheck has passed: the agent that raised a finding is the one that checks the fix.

```sh
axon kill "$KEY"      # one at a time, by key
```

Close only windows you launched. If you can't tell who started one, ask.
