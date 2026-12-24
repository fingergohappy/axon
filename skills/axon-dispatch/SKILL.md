---
name: axon-dispatch
description: |
  Dispatch tasks to another Axon Agent pane (local or cross-machine on `ffl`/`mini`/`mbp`), spin up an agent pane and dispatch immediately without sleeping, and reply cleanly when receiving `[axon] dispatch=...`. Use for "用 axon 派给", "跨机派单", "让 mini/ffl 上的 agy/claude/codex 去做", "发消息给另一个 axon 窗口", "收到 [axon] dispatch=... 后回报".
---

# axon-dispatch

Hand off a task to another Axon Agent pane via a channel document, wait passively for the automatic reply, or reply cleanly when you receive a dispatched task.

## 1. Dispatching a task

### The document is the message

Write the task brief to `docs/tmux-channel/<YYYYMMDD-HHMM>-<slug>.md` inside a configured `allowed_workspaces` directory on the **dispatching** host (never stage or commit `docs/tmux-channel/`):

```markdown
# <Short task title>

- from: <sender-host>:<sender-pane-key>
- target: <target-host>:<target-pane-key>

## Task — <sender> → <target>

1. <Clear, self-contained instructions with absolute paths and host prefixes>
2. <Verification command / definition of done>
3. <Explicit boundaries: what NOT to touch>
```

### Zero-sleep start-and-dispatch

If you need a fresh Agent pane first, create it and dispatch **immediately** (no `sleep`, no polling):

```bash
KEY=$(axon new --host <host> --session <session> --window <win> --cwd <abs-dir> \
  --cmd "agy --dangerously-skip-permissions --settings '{\"trustedWorkspaces\":[\"<abs-dir>\"]}'")
axon dispatch "$KEY" /abs/path/to/docs/tmux-channel/<name>.md "<one-line headline>"
```

Axon's startup-readiness gate automatically queues while the agent boots (`status: "queued", targetGate: "running"`) and delivers once the agent reaches its idle input prompt.

### Deliver, then stop

- If `axon dispatch` returns `status: "delivered"` or `status: "queued"`: tell the user the target pane, dispatch ID, and document path, then **stop** — do not `sleep` or poll. When the worker finishes, Axon pushes its `DONE:`/`BLOCKED:`/`QUESTION:` reply directly into your prompt box.
- If `axon dispatch` returns `blocked_waiting`, `pane_not_found`, or `unknown`: inspect with `axon peek <target>` and `axon peers` before retrying (use `--dispatch-id <uuid>` to preserve idempotency on transport retries).

## 2. Replying when you receive `[axon] dispatch=...`

Incoming dispatches arrive in your prompt box with the exact read and reply commands already stamped:

```text
[axon] dispatch=<uuid> from=<host> | axon channel read <owner>/<channel-id> | axon reply <target> <owner>/<channel-id> "DONE: ..." --dispatch-id <uuid> | <headline>
```

Follow these rules:
1. Run `axon channel read <owner>/<channel-id>` first to read the full task brief.
2. Execute the task (respecting all boundaries in the brief).
3. Run the exact `axon reply` command stamped in the incoming message:
   - Status line **must** start with `DONE:`, `BLOCKED:`, or `QUESTION:`.
   - Keep the status line to one concise sentence; put verification evidence, file paths, or details in `--body "..."`.
4. **Never reply back to a `DONE:` notification** — `DONE:` closes the exchange (replying again causes an infinite ping-pong loop).

## Safety rules

- Never `axon kill` panes you did not spawn yourself.
- Always check `axon panes` / `axon tree` before dispatching to an existing pane; use `axon peek <target>` if unsure whether it is idle or running another program.
- Never commit `docs/tmux-channel/` or print secrets/tokens.
