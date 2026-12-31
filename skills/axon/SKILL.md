---
name: axon
description: |
  Show pictures to the user in Nekox, and manage Axon workspaces, windows, splits, persistence, search, history resume, and Nekox mobile workbench / file & image delivery across local and remote nodes (`ffl`, `mini`, `mbp`). Use whenever you hand over a screenshot, chart, mockup or comparison from an Axon pane, and for "给我看看截图", "发图看看", "show me the screenshot", "新建 window", "在 mini/ffl 上开个窗口", "启动个 agy/claude/codex", "分屏", "看下有哪些窗口", "看一下某个窗口屏幕", "重命名窗口", "用 XX 模板开一个", "启动模板", "start a template", "持久化这个 agent", "全局搜索", "搜历史对话", "接入 nekox", "接入 siligo", "连上手机", "发到手机", "发图/发文件到手机", "把截图发给我", "nekox 改名", "退出 nekox", "siligo 改名", "退出 siligo".
---

# axon

Control native PTY windows, panes, persistence, cross-node search/history, and Nekox mobile delivery through the `axon` CLI.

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

## Templates

A template is a command with a first prompt that the user has saved on a host, e.g. "Review PR" = `clt` + `/review-pr {pr}`. If the user names one ("用 Review PR 模板开 480"), start it instead of putting the command together yourself:

```bash
axon template list [--host <host>]
axon start "<template>" [<parameter>...] [--host <host>] [--session <name-or-id>] [--cwd <abs-dir>]
```

It opens a new window in your own session and directory unless the template has a fixed place or you pass `--session` and `--cwd`, and prints the pane key. On another host, a template without a fixed place needs both flags. Add, edit or remove templates (`axon template add|edit|rm`) only when the user asks.

## Inspect, rename, interrupt & close

```bash
axon peek <target> [--lines 40] [--ansi]
axon rename <target> <new-name|--clear>
axon rename-window <target> <new-name>
axon rename-session [--host <host>] <session> <new-name>
axon interrupt <target> [--kind esc|ctrl_c]
axon kill <target>
axon sleep <target>             # ends the process of an unused agent, keeps window and conversation
axon wake <target>
```

`axon sleep` is refused while the agent works, waits for an answer, has unsent text, runs something or is shown somewhere. A message to a sleeping agent wakes it: dispatch as usual. Only put panes to sleep that you created, unless the user asked.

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

## Show pictures to the user (Nekox)

In an Axon pane (`$AXON_PANE_KEY` is set) this is how the user gets to see a picture: it opens by itself at the top right of your pane in Nekox. Do it whenever you have a screenshot, chart, mockup or comparison for the user, asked or not, instead of naming a local path or opening a browser gallery such as `pix`.

```bash
axon send "/abs/path/登录页-改前.png" "/abs/path/登录页-改后.png" --text "登录页改版" --silent --no-attach
```

- Keep both flags: without `--silent` the phone gets a notification, without `--no-attach` the pane is added to Nekox.
- The file name is the caption, so name the file after what it shows. Copy it first if the name says nothing.
- PNG, JPEG, GIF or WebP; at most 10 files per call and 20 MiB per file. Every call adds pictures, none replaces an earlier one.
- Nekox can zoom and scroll a picture.
- Then say in your reply what each picture shows, by name and without paths.

### Markdown documents

`axon send /abs/path/plan.md --text "..." --silent --no-attach` puts a document button on your pane in Nekox. It opens the file itself, always in its latest version, with tables, highlighted code, Mermaid diagrams and LaTeX formulas. Send each file once: later changes show by themselves. The user can also ⌘-click any `.md` path you print, so a path in your reply is enough for a file that is only worth a look.

## Nekox mobile workbench & file/image delivery

Connect this pane to Nekox iOS (`接入 nekox` / `连上手机`):
- If the user gave a name, pass `--name "<alias>"` directly; if not, ask in one short line before running `axon join`.
- Do **not** manually call `axon send` for normal text replies — replies sync to iPhone automatically via Axon's native transcript watcher.

```bash
axon join --name "<alias>" [--task "<one-line summary>"] [--pin]
axon rename "<new-alias>" [--task "<summary>"]
axon leave   # disconnects from Nekox without killing the pane
```

Receive images/files from iPhone:
- When the user sends an image or file from Nekox iOS, Axon saves it locally and injects `Image: /abs/path/...` or `File: /abs/path/...` into your pane, one line per file and before the text of the user. Inspect it directly with your file-reading tool. Older versions of Axon write `图片在: /abs/path/...` and `文件在: /abs/path/...`, which mean the same.

Send images, screenshots, diagrams, or files to iPhone (`发到手机` / `把截图发给我`):

```bash
axon send "/abs/path/to/screenshot.png" --text "已完成部署"
axon send "/abs/path/a.png" "/abs/path/b.png" --text "前后对比"
axon send --pane <target> --text "进度更新" [--silent]
```

- Always pass absolute file paths; multiple files can be passed in a single `axon send`.
- Send to the phone only when the user explicitly asks for it. Showing a picture in Nekox (above, with `--silent --no-attach`) needs no request.

## Safety rules

- Never `axon kill` or `axon interrupt` panes you did not create unless the user explicitly asked.
- Always pass absolute paths to `--cwd` (matching the target host's filesystem, e.g. `/Users/finger/...` on `mini`, `/home/finger/...` on `ffl`).
- Never print bearer tokens, `cluster_secret`, or pairing URIs.
