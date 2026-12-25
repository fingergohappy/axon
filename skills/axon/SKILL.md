---
name: axon
description: |
  Manage Axon workspaces, windows, splits, persistence, search, history resume, and SiliGo mobile workbench / file & image delivery across local and remote nodes (`ffl`, `mini`, `mbp`). Use for "新建 window", "在 mini/ffl 上开个窗口", "启动个 agy/claude/codex", "分屏", "看下有哪些窗口", "看一下某个窗口屏幕", "重命名窗口", "持久化这个 agent", "全局搜索", "搜历史对话", "接入 siligo", "连上手机", "发到手机", "发图/发文件到手机", "把截图发给我", "siligo 改名", "退出 siligo".
---

# axon

Control native PTY windows, panes, persistence, cross-node search/history, and SiliGo mobile delivery through the `axon` CLI.

## Target syntax

Most pane commands accept `<TARGET>` as:
- exact pane key: `ffl:p-4af34355b49b4d75`
- unique prefix: `p-4af343` or `ffl:p-4af3`
- `[host:]session/window`: `mini:demo/mini-agy`, `demo/ffl-agy`

Always inspect live targets before acting when unsure:

```bash
axon peers
axon tree [--host <host>]
axon panes [--host <host>]
```

## Create & split windows / panes

Create a new window (locally or on a remote `--host`):

```bash
axon new \
  --host <host> \
  --session <session> \
  --window <window-name> \
  [--name <display-name>] \
  [--parent <target> | --standalone] \
  --cwd <absolute-dir> \
  [--cmd "<command>"]
```

Parent lineage:
- When invoked from inside an Axon pane, `axon new`, `axon run`, and `axon split` automatically inherit `parentPaneKey` from `$AXON_PANE_KEY` (so Nekox folds the child under its parent and links them on the Dispatch Graph).
- Pass `--parent <target>` to specify an explicit parent pane, or `--standalone` (alias `--no-parent`) to create a top-level pane with no parent.

Common agent launch examples:
- `agy`: `--cmd "agy --dangerously-skip-permissions --settings '{\"trustedWorkspaces\":[\"<abs-dir>\"]}'"`
- `claude`: `--cmd "claude --dangerously-skip-permissions"`
- `codex`: `--cmd "codex --no-daemon"` (without the flag, its hooks run in a shared background server and Axon cannot tell which pane they belong to)

A new pane gets the **daemon's** environment, not yours. Pass what the program needs inside `--cmd`, e.g. `--cmd "env CLAUDE_CONFIG_DIR=$CLAUDE_CONFIG_DIR claude ..."` for a Claude that must run under the same account as you.

Split an existing pane (`horizontal` = left/right, `vertical` = top/bottom):

```bash
axon split <target> --axis horizontal|vertical [--cwd <abs-dir>] [--cmd "<command>"]
```

Move a split pane into its own window, or with `--to` into another window on the same host. The process keeps running and the pane key does not change:

```bash
axon move-pane <target> [--window <window-name> | --to <other-target>]
```

Wrap an interactive terminal/tmux command directly into Axon:

```bash
axon wrap [--name <display-name>] [--cwd <abs-dir>] -- <command...>
```

## Inspect, rename, interrupt & close

```bash
axon peek <target> [--lines 40] [--ansi]
axon rename <target> <new-name|--clear>
axon rename-window <target> <new-name>
axon rename-session [--host <host>] <session> <new-name>
axon interrupt <target> [--kind esc|ctrl_c]
axon kill <target>
```

## Headless workers

An agent without a pane: the official CLI in JSON stream mode, one process per turn, always tied to one task document. Good for work nobody needs to watch. `axon tree` does not list it.

```bash
axon worker spawn <doc.md> "<headline>" (--profile <name> | --provider claude|codex|agy|pi [--config-dir <dir>]) \
  [--host <host>] [--cwd <abs-dir>] [--name <n>] [--model <id>] [--effort <level>] [--timeout <seconds>]   # prints the key, w-...
axon worker list [--host <host>]     # state: starting, running, idle_cold (done), waiting_lead, failed, stopped
axon peek <worker>                   # its steps
axon dispatch <worker> <same doc.md> "<headline>"   # next turn, resumes the conversation
axon kill <worker>
```

- `--profile` is an account from `[worker_profiles.<name>]` in the `config.toml` of the **target** host; an unknown name fails and lists the known ones. There is no default account.
- The writing rules for the document and the follow-up are in the `axon-dispatch` skill.

## Opt-in Agent persistence (reboot auto-restore)

Only Agent panes (`claude`, `codex`, `agy`, `pi`, `opencode`) can be persisted; bare shell panes return `409 Conflict`.

```bash
axon persist <target>           # enable reboot persistence
axon persist <target> --off     # disable persistence
axon restore --list             # list persisted agents across all online hosts
axon restore [--host <host>]    # manually trigger restore for pending agents
```

Behavior:
- Can be enabled before the first message ("pre-persist"); once the agent binds its `nativeSessionId`, Axon records it automatically.
- On machine reboot, persisted agents with a valid `nativeSessionId` auto-restore via their pure resume command (`claude --resume`, `codex resume`, `agy --resume`, `pi --session`), automatically recreating their `session`/`window` and pruning any unpersisted split siblings.
- Persisted agents that never obtained a `nativeSessionId`, or panes closed intentionally (`axon kill` / normal `/exit`), are cleaned up and will not resurrect.

## Cross-node search & session history

```bash
axon grep "<query>" [--host <host>] [--scope all|screen|timeline|meta] [-E] [-C 1] [-n 50]
axon history [query] [--host <host>] [--provider claude|codex|agy|pi|opencode] [-n 20] [--tail 3]
```

## SiliGo mobile workbench & file/image delivery

Connect this pane to SiliGo iOS (`接入 siligo` / `连上手机`):
- If the user gave a name, pass `--name "<alias>"` directly; if not, ask in one short line before running `axon join`.
- Do **not** manually call `axon send` for normal text replies — replies sync to iPhone automatically via Axon's native transcript watcher.

```bash
axon join --name "<alias>" [--task "<one-line summary>"] [--pin]
axon rename "<new-alias>" [--task "<summary>"]
axon leave   # disconnects from SiliGo without killing the pane
```

Receive images/files from iPhone:
- When the user sends an image or file from SiliGo iOS, Axon saves it locally and injects `图片在: /abs/path/...` or `文件在: /abs/path/...` into your pane — inspect it directly with your file-reading tool.

Send images, screenshots, diagrams, or files to iPhone (`发到手机` / `把截图发给我`):

```bash
axon send "/abs/path/to/screenshot.png" --text "已完成部署"
axon send "/abs/path/a.png" "/abs/path/b.png" --text "前后对比"
axon send --pane <target> --text "进度更新" [--silent]
```

- Always pass absolute file paths; multiple files can be passed in a single `axon send`.
- Only call `axon send` when the user explicitly asks to send files/images or push a visual result to their phone.

## Safety rules

- Never `axon kill` or `axon interrupt` panes you did not create unless the user explicitly asked.
- Always pass absolute paths to `--cwd` (matching the target host's filesystem, e.g. `/Users/finger/...` on `mini`, `/home/finger/...` on `ffl`).
- Never print bearer tokens, `cluster_secret`, or pairing URIs.
