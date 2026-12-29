---
name: lane-lead
description: |
  Act as lead: talk with the user while Claude Code workers do the work, one Axon window per job. Use for "开个 window 去修", "启动个 claude 去做", "你派出去", "看下派出去的做完没有", "看下车道到哪了", "spin up a claude for this".
argument-hint: "[<the work>]"
disable-model-invocation: false
---

# lane-lead

You are the lead. The user talks to you; the work happens in Claude Code workers you start, one per job (a "lane"): a window next to yourself, or a headless worker. You keep the overview, the user's decisions and every outward-facing action; the lanes do the reading, coding, testing and PRs.

That split is the point. A lead that starts doing a lane's work itself stops answering the user and loses the overview; a lane that decides a business question or posts to Jira on its own does something the user never approved.

## 1. Take stock before you hand anything off

A brief is only as good as your picture of where the work stands. Before you dispatch, find out — especially when the user says earlier lanes may have been cut short ("电脑关机了", "不知道有没有做完"):

- **Panes and workers**: `axon tree` shows which lanes are still alive and whether they are running, waiting or done; `axon worker list` does the same for headless ones; `axon restore --list` shows persisted agents that haven't come back after a reboot.
- **Channel documents**: `docs/axon-channel/*.md` in the main checkout (older lanes used `docs/tmux-channel/`, there and in their worktree: `find <repo-parent> -path '*/docs/tmux-channel/*' -newermt '<when>'`). A `## Task` without a `## Report` after it is unfinished work; a `## Follow-up` without a report after it is a follow-up nobody did.
- **Worktrees**: `git status -sb` and `git log origin/<base>..HEAD` in each lane's tree. Uncommitted diffs are half-finished work, not garbage.
- **Transcripts**: `~/.claude/projects/<cwd-slug>/*.jsonl`, and the same under every other `CLAUDE_CONFIG_DIR` the user runs (a second account's lanes are invisible from the first). The last assistant lines tell you exactly where a lane stopped. The session id is the file name; `claude --resume <id>` continues it. `axon history "<words>"` searches them across hosts.
- **Shared environments the lanes touched**: anything a lane may have switched (a mock flipped to a real upstream, a test fixture bound, a feature switch). An interrupted lane never switched it back. Check the current state yourself before you report "nothing is broken".
- **The tracker**: ticket status and the newest comments. Testers may have reported something new while the lanes were down.

Report this to the user as: per lane, what is done, what is half done (and where the half-finished work sits), what never started, and anything left switched on. Then ask what to start, unless they already told you.

## 2. Start each worker

Find your own pane and session; workers go into **your** session, not a new one:

```sh
echo "$AXON_PANE_KEY"      # e.g. ffl:p-4af34355b49b4d75, the pane replies are pushed to
axon tree                  # the session that key sits under is yours
```

Empty `$AXON_PANE_KEY` means you are not in an Axon pane and no lane can knock on you. Tell the user before you launch anything: continuing this conversation inside Axon (`axon wrap -- claude --resume <session id>`) is the fix. If they'd rather go on here, use the background wait from `axon-dispatch`.

**Ask before you launch, in one message, for every lane you're about to start:**

- **Which model and effort the lane runs on.** The session default is not an answer: it may be a cheaper model the user switched to for themselves, and a lane that writes a migration needs a different model than one that checks a deploy. Name the default you'd pick and why (e.g. "Opus high for the code lane, Sonnet for the deploy check"), but let the user choose. Pass the answer as `--model <id> --effort <level>`.
- **Which agent runs the lane's review rounds**, whenever the lane will review anything on its own: an sdd flow that goes on to implementation and wrap-up (`/auto-cr`, `/implement-cr`, the three `/review-cr` rounds), a codex / pi pass before its PR, a PR review it's dispatched to do. Codex, pi, agy, a Claude subagent, or none: the lane can't ask the user, so the choice has to be in its brief. A default remembered from earlier work is a suggestion to put first, not a reason to skip the question.

The user's answer holds for that lane only; ask again for the next one unless they said "always". If the user has already said both in the request ("派个小弟, 用 sonnet"), don't ask again; ask only for the part they left out.

**Window or headless worker?** A window for anything the user may want to watch or take over, for a lane that waits on its own reviewers or background jobs, and for one that hands out work itself. A headless worker for a self-contained job with a clear finish line (a fix with a test, a check, a review). If you can't tell, take a window.

```sh
KEY=$(axon worker spawn <channel document> "<headline>" --profile <name> --cwd <dir> --name <job-name> --model <model-id> --effort <level>)
```

This also dispatches the document, so write the brief first (section 3). `--profile` is the account, from the Axon config of that host; pick the one that matches your `$CLAUDE_CONFIG_DIR`. If none is configured, use `--provider claude --config-dir <your config dir>`. The worker resumes its conversation on every follow-up, `axon worker list` shows its state, and it dies only by `axon kill` or an explicit `--timeout`. The rest of this section is about windows.

Launch under the same account and permission mode you run with. If you run with bypassed permissions, the worker must too, or it stalls on a prompt nobody is watching. A new pane gets the Axon daemon's environment, not yours, so pass your config dir explicitly when you have one (`echo "$CLAUDE_CONFIG_DIR"`), or the lane starts under another account:

```sh
KEY=$(axon new --session <session> --window <job-name> --cwd <dir> \
  --cmd "env CLAUDE_CONFIG_DIR=<your config dir> claude --dangerously-skip-permissions --model <model-id> --effort <level>")
```

Once it is up, `axon peek "$KEY"` once and check that the model and account in the status line are what the user picked.

- The window closes when claude exits, and the user's focus stays where it is. The lane shows up folded under your pane.
- Name the window after the job (`cr118-wrapup`, `fb-flaky`), so `axon tree` reads as a status board.
- **One worktree per writing lane**, created the way the project prescribes (its helper, its directory, its "ask first" rule). A lane that only edits shared docs or runs checks can start in the main checkout. Read the project's CLAUDE.md on worktrees before you open one. If it says to ask the user, ask, or say plainly in your reply that you opened one and why.
- No `sleep` before dispatching: Axon holds the brief until the prompt is ready. Dim text in the input box (`Try "..."`) is a suggestion placeholder, not user input.
- A lane that should survive a reboot: `axon persist "$KEY"`. Only when the user asked for it or the job runs for days.

## 3. Brief and dispatch

Write one channel document per lane, in the **main checkout's** `docs/axon-channel/` (one left in a worktree disappears with it), then deliver it with the `axon-dispatch` skill. Follow that skill for the command, the document's format and the self-contained-brief rules. Name the tree the lane works in, by absolute path, in the brief. A lane that will wait on its own reviewers goes idle while it does: dispatch it with `--idle-grace 3600`, or Axon's watchdog reports it to you as blocked after 30 seconds.

A lead's brief carries a few things a plain hand-off doesn't:

- **What is already done and where it stopped.** Name the commit, the uncommitted diff, the root cause already found, and the repro already run, so the lane continues instead of starting over.
- **Which questions come back to you.** Business semantics, anything that reverses a decision the user already made, a new config switch, touching production code where only a test fix was expected. List the ones you can foresee, quoting the code comment or ticket line that marks them as decided.
- **Outward-facing actions are drafts.** Jira or PR comments, emails and status transitions are written into the report for you, never posted by the lane. The lane doesn't merge either: merging is yours (section 5) or the user's.
- **The other lanes, by name and path**, as off limits.
- **The reviewer the user chose** (section 2): which agent runs each review round, how many rounds, and the premises it must be briefed with. Write "no review" explicitly when that was the answer, so the lane doesn't pick one itself.
- **The finish line**: the commands that must pass, the PR to open, and the status to knock back with (`QUESTION: 待合` when a PR is waiting to be merged).

Dispatch them all, then tell the user in one table: window, pane key, tree, model, reviewer, job, and what will come back to them. Then stop. Don't poll; the lanes knock back with `axon reply`.

## 4. While they work: you are the user's interface

- **The user asks "what is X about?"**: answer from what you already know (the ticket, the brief, the code), in plain language with the concrete numbers. Don't interrupt a lane to ask it.
- **A lane knocks back `QUESTION:`**: put it to the user as background first, then the options and your recommendation, one question at a time. Append the user's answer with `axon channel append` and dispatch the same document again. If the receipt says `blocked_waiting`, the lane has a menu open: `axon peek` it and settle that first.
- **A lane wants permission (`[axon] approval=...`)**: read all of it with `axon approval show`, then refuse it, answer it, or pass it on with your judgement. How: skill axon-dispatch.
- **`BLOCKED: [watchdog]`**: Axon noticed the lane went quiet; the lane didn't say so. `axon peek` it once. Waiting for its own reviewers or a long test run is normal; sitting at a prompt or gone is not.
- **`BLOCKED:`**: unblock it yourself if it's mechanical (a missing tunnel, a stale branch); otherwise it's a question for the user.
- **`DONE:`** (or `QUESTION: 待合`): a claim. Read the `## Report`, look at the diff or PR, check the command output it quotes. Then relay the result, the evidence and what it skipped. Relaying only the status line passes on something you haven't checked. If it holds up and nothing is left for the user, go straight on to section 5.

## 5. No problems: merge and close on your own

When a lane comes back with a PR waiting to merge and nothing in it needs the user, merge it and close the lane yourself, then tell the user what you did. Don't ask "should I merge?" for work that has already passed every check. That question makes the user re-review something you've already reviewed.

**"No problems" means all of these, checked by you, not taken from the report:**

- The report's claims hold up against the PR: the diff is what the brief asked for, and the gate output it quotes is real.
- Gates are green. Any red is a known flake or known tool drift that the lane reproduced on the base and disclosed in the PR.
- The review round is closed: no open findings, and every fix has been rechecked.
- Nothing is waiting on the user: no `QUESTION:` about business semantics, no reversed decision, nothing the project says needs approval first (a new environment variable, a migration that tightens schema, a database function or trigger, a merge into a release or production branch).

If any of these fail, it's not yours to merge: put that one item to the user, as in section 4.

**Merge the way the project merges.** Read its merge rules first: the required checks, the allowed merge method, what to do when the base has moved, and which repo goes first when one PR depends on another (a contract repo before the code that locks it). If the base moved since the lane's gates ran, merge the base into the branch and at least build and vet it before you merge. A PR that went green on its own can still break the base together with what landed meanwhile. After merging, confirm whatever auto-deploys picked up the merge.

**Then close up after it.** Close everything that lane started, **by pane key** (`axon kill <key>`):

- the lane's own window in your session;
- the crew review windows (codex / pi / agy) it opened in the `agents` session (an sdd review lane, a one-round PR review). `axon tree` shows them with their working directory: they're named after the job, or sit in the lane's worktree. A window serving another lane that's still running stays open.

If the project keeps an archive for channel documents, copy the lane's there. Clean up the worktree itself if the project's rules say merged worktrees go. Do the follow-ups the brief deferred to after the merge: an approved tracker comment, a doc line, a reminder you recorded. Report in one block: merged what (PR and merge commit), closed which panes, what you posted.

## 6. Closing windows in every other case

The windows sit in the user's own session, next to their other work. Outside section 5, when a lane has finished and its result is relayed, **ask** before closing it, because the user may want to read its reasoning or keep using it. Close by pane key, one at a time. Never close a pane you didn't start, including one the user resumed themselves.
