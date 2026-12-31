<div align="center">

# axon

**Decentralized Rust Agent Mesh Daemon · Native PTY Host (`axon-shim`) · Cross-Machine Dispatch Bus**

English | [简体中文](./README.zh-CN.md) · [Nekox for macOS](https://github.com/fingergohappy/nekox-macos) · [Website](https://fingergohappy.github.io/nekox-macos/en/)

[![Release](https://img.shields.io/github/v/release/fingergohappy/axon?include_prereleases&style=flat-square)](https://github.com/fingergohappy/axon/releases)
[![CI](https://img.shields.io/github/actions/workflow/status/fingergohappy/axon/ci.yml?branch=main&label=CI&style=flat-square)](https://github.com/fingergohappy/axon/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg?style=flat-square)](./LICENSE)
[![Rust](https://img.shields.io/badge/rust-edition%202024-orange.svg?style=flat-square)](https://www.rust-lang.org/)

</div>

---

`axon` is a **zero-SPOF, single-binary (`daemon` + `CLI`)** Rust service for managing AI coding agents (`claude`, `codex`, `agy`, `pi`, `opencode`) and interactive shells across multiple machines.

Every machine runs an identical, symmetric `axon` peer — there is no central hub or consensus cluster. Whichever node runs a session is its source of truth. If any machine goes offline, the remaining nodes continue to dispatch tasks, host shared Markdown channels, search terminal/session history, and serve **[Nekox (macOS)](https://github.com/fingergohappy/nekox-macos)** and **Nekox (iOS)** clients without interruption.

## Highlights

- **Owner-Authoritative P2P Mesh (Zero SPOF)**
  - Symmetric peer nodes connected over Tailscale/LAN HTTPS + WSS + HMAC authentication, with optional **QUIC over UDP** (`--features quic`, zero head-of-line blocking per terminal stream, automatic fallback to WSS).
  - Any online node can act as a gateway aggregating `/v1/topology`, `/v1/search`, `/v1/history/sessions`, `/v1/dispatches`, and `/v1/persisted` across the mesh.
- **Native PTY Host (`axon-shim`), Isolated from User `tmux`**
  - Each pane is kept alive by an ultra-thin per-pane `axon-shim` process with a bounded ring buffer and headless `vt100` snapshot. Restarting or upgrading `axon daemon` never kills running agents.
  - Strictly manages only panes created by `axon`; never hijacks your existing `tmux` sessions.
  - Seamless `axon wrap` support for running inside `tmux` with automatic split alignment and hangup-triggered cleanup.
- **Gate-Aware Cross-Machine Agent Dispatch & Watchdog**
  - Direct bracketed-paste PTY injection (`axon dispatch`, `axon reply`, `axon channel`) with gate protection that refuses to trample interactive approval prompts (`waiting` state).
  - Durable **Dispatch Watchdog** detects process exit, idle-without-report, waiting timeouts, stalls, and peer offline/reboot events — deduplicated by `dispatchId`.
  - Built-in **parent/child lineage (`parentPaneKey`)** via `$AXON_PANE_KEY` auto-inheritance (`--parent` / `--standalone`) and real-time `GET /v1/dispatches` + `dispatch.status` events for dispatch-graph UIs.
- **Agents Ask Their Dispatcher First (`axon approval`, off by default)**
  - A Claude that works on a dispatched task asks the agent that gave it before it asks you. That agent can refuse with a reason, answer a question, or pass the request on to you with its judgement. It can never allow anything. Meanwhile you see the card in the conversation and can answer it yourself, but nothing rings. Turn it on with `[approvals]`, see [`deploy/config.example.toml`](./deploy/config.example.toml).
- **Headless Workers (`axon worker spawn`)**
  - Runs the unmodified `claude`, `codex`, `agy` or `pi` CLI in its JSON stream mode, one process per turn, without a pane. Axon writes the final answer into the task document and notifies the lead. A follow-up resumes the same conversation.
  - Named account profiles per host, no default account, a limit on parallel workers, and turns that survive a daemon restart.
- **Multi-Provider Detection, Global Search & Session History**
  - Automatically detects `claude`, `codex`, `agy`, `pi`, `opencode`, and `shell` via process-tree inspection + provider hooks (`axon setup`), tracking state (`waiting` / `running` / `done` / `idle`), context usage, and quota metrics.
  - Cross-node `axon grep` searches live terminal screens, pane metadata, and agent timelines.
  - Cross-node `axon history` browses and searches native JSONL conversation history with one-click resume commands.
- **Opt-In Reboot Persistence**
  - Mark any agent pane with `axon persist <target>` to automatically restore its session, window, and native agent conversation after a machine reboot (`axon restore`).
- **Lightweight Single Binary**
  - Compiled with LTO and symbol stripping (`~3–6 MB` idle daemon RSS, bounded per-shim ring buffer, `~1–2 ms` CLI startup).

## Architecture

```text
  [linux-box · axon] <─── Tailscale HTTPS/WSS/QUIC + HMAC ───> [laptop · axon]
          ▲                                                           ▲
          └────────────────── Symmetric P2P Mesh ─────────────────────┘
                                       │
                                [mac-mini · axon]
                                │               │
          Unix Socket / WS / QUIC               │  axon-shim (per-pane PTY keepalive)
          /v1/ws/term           ▼               ▼
                       [Nekox (macOS)]   [claude / codex / agy / pi / opencode]
                       [Nekox (iOS)]     (isolated from user tmux sessions)
```

## Platform Support

| Platform | Architecture | Release Artifact | Service Manager | Status |
| :--- | :--- | :--- | :--- | :--- |
| **macOS** (14+) | Apple Silicon (`aarch64`) | `.tar.gz` | `launchd` (`axon service install`) | Supported |
| **macOS** (14+) | Intel (`x86_64`) | `.tar.gz` | `launchd` (`axon service install`) | Supported |
| **Fedora / Linux** | `x86_64` | `.rpm`, `.deb`, `gnu` & static `musl` `.tar.gz` | `systemd --user` (`axon service install`) | Supported |
| **Debian / Ubuntu / Raspberry Pi OS (64-bit)** | `aarch64` (`arm64`) / `x86_64` (`amd64`) | `.deb`, static `musl` & `gnu` `.tar.gz` | `systemd --user` (`axon service install`) | Supported |
| **Fedora / Linux** | `aarch64` | `.rpm` & `.tar.gz` | `systemd --user` (`axon service install`) | Supported |
| **Windows** | `x86_64` / `aarch64` | Linux `.tar.gz` via **WSL2** | `systemd` in WSL2 | Via WSL2 (native on roadmap) |

> **Note on Windows**: `axon` currently relies on POSIX PTYs, Unix domain sockets, and POSIX process-tree inspection. Windows users can run `axon` today inside **WSL2** using the Linux `.tar.gz` release. Native Windows (ConPTY + Named Pipes) support is tracked on the [Roadmap](#roadmap).

## Installation

**Let your agent do it.** Send this to Claude, Codex, agy or pi on the machine:

```text
Install Axon on this machine. Read https://raw.githubusercontent.com/fingergohappy/axon/main/docs/agent-install.md and follow it step by step.
```

### Quick Install (macOS & Linux)

```bash
curl -fsSL https://fingergohappy.github.io/nekox-macos/axon.sh | sh
```

[The script](https://github.com/fingergohappy/nekox-macos/blob/main/site/axon.sh) downloads the latest release, checks it against `SHA256SUMS.txt`, installs it to `~/.local/bin/axon` and starts the service. To update later, run `axon update` or use the settings of Nekox.

### Prebuilt Binaries (GitHub Releases)

Download the latest release from [GitHub Releases](https://github.com/fingergohappy/axon/releases), and `SHA256SUMS.txt` into the same folder to check it:

```bash
# The list has the files of all systems. --ignore-missing skips those that you have not downloaded.
sha256sum --ignore-missing -c SHA256SUMS.txt          # macOS: shasum -a 256 --ignore-missing -c SHA256SUMS.txt
```

**Updating**: `axon update` installs the newest release and restarts the service, and your windows go on running. It takes only packages with the signature of this project. If the new version does not start, the old one comes back with the messages as they were. A `.deb` or `.rpm` needs `sudo`, so it asks for your password, and there the old version does not come back by itself. It replaces only `~/.local/bin/axon` and those packages, not a program in another place. After an update by hand, run `axon service restart` as your own user.

#### Fedora (`.rpm`)

```bash
# Replace <version> and <arch> (x86_64 or aarch64)
sudo dnf install ./axon-<version>-1.fc*.<arch>.rpm
axon --version
```

#### Debian / Ubuntu / Raspberry Pi OS (`.deb`)

```bash
# Raspberry Pi (64-bit ARM64) or amd64; packages the static musl binary (no glibc floor)
sudo apt install ./axon_<version>_arm64.deb
axon --version
```

#### macOS & Linux (`.tar.gz`)

> For Raspberry Pi OS (Bullseye / Bookworm / Trixie) or older Linux distros, prefer the static `*-unknown-linux-musl.tar.gz` tarball (zero glibc dependency).

```bash
# Example: macOS Apple Silicon
tar -xzf axon-v0.4.0-aarch64-apple-darwin.tar.gz
install -m 755 axon-v0.4.0-aarch64-apple-darwin/axon ~/.local/bin/axon
axon --version
```

### Build from Source

Requires Rust **1.88+** (Edition 2024) and a C compiler (`gcc` or `clang`).

```bash
git clone https://github.com/fingergohappy/axon.git
cd axon
cargo build --release --features quic -p axon-cli
install -m 755 target/release/axon ~/.local/bin/axon
```

On macOS, prefer `./scripts/install-macos.sh`: it builds, signs a staged copy with a stable `com.axon.daemon` identifier (using an Apple Development certificate when available, falling back to ad-hoc), atomically replaces `~/.local/bin/axon` after backing it up to `axon.bak`, and restarts `axon service` so macOS permissions persist across rebuilds.

### Shell Completion (Zsh)

The repository provides [completions/_axon](./completions/_axon) with subcommand, option, and live host/pane/session completion (installed automatically to `/usr/share/zsh/site-functions/_axon` by the Fedora `.rpm`):

```bash
# Put `_axon` in a directory on your $fpath (e.g. ~/.local/share/zsh/site-functions or ~/.local/share/zinit/completions)
mkdir -p ~/.local/share/zsh/site-functions
ln -sfn "$(pwd)/completions/_axon" ~/.local/share/zsh/site-functions/_axon

# Add to ~/.zshrc before `compinit` if not already in $fpath:
#   fpath=(~/.local/share/zsh/site-functions $fpath)
rm -f ~/.zcompdump* && exec zsh
```

### Uninstall

```bash
axon service uninstall          # says how many windows still run, and asks whether to end them
axon setup --uninstall          # remove the hooks and skills from your agents
```

Without `axon service uninstall --end-windows` or a yes, the agents in your windows go on running, but nothing can show them any more. Then remove the program: `sudo dnf remove axon`, `sudo apt remove axon` or `rm ~/.local/bin/axon`.

Your settings and the record of your tasks stay. To delete them, too: `rm -r ~/.config/axon ~/.local/state/axon`

## Quick Start

### 1. Start the Daemon & User Service

```bash
# Install and start as a user service (systemd on Linux, launchd on macOS)
axon service install
axon service status
# On Linux, systemd stops it and all windows when you log out, unless lingering is on:
# sudo loginctl enable-linger $USER

# Or, without a service manager, run it in a terminal that stays open, such as tmux
axon daemon

# Optional: name agents after the command you type (e.g. an alias `clt`); add to ~/.zshrc
eval "$(axon shell-init zsh)"
```

Both write `~/.config/axon/config.toml` if there is none, with the settings that you are most likely to change and a comment for each. All of them are in [`deploy/config.example.toml`](./deploy/config.example.toml). Axon reads the file when it starts, so run `axon service restart` after a change.

### 2. Install the Agent Hooks and Skills

Axon learns from hooks whether an agent runs, waits for you or is done. Without them the state can stay unknown, and Axon then does not deliver dispatched tasks by itself. The [skills](#documentation--agent-skills) tell the agents how to use Axon: to hand out tasks, to report back, to show you a picture.

After `axon service install` there is nothing to do: the daemon installs both, and checks every minute for a new account, a new agent or anything outdated. It only touches agents that were used on this machine. Without the service, or to do it by hand:

```bash
axon setup                      # all agents; or one of them: --provider claude
axon setup --uninstall          # remove them, and the daemon leaves them off
```

| Agent | Where the hook goes |
| :--- | :--- |
| claude | `~/.claude/settings.json`, and `settings.json` of every other account in `~/.claude-*` |
| claude (messages) | `~/.claude/skills/axon-inbox/`, a plugin |
| codex | `~/.codex/hooks.json` |
| agy | `~/.gemini/config/hooks.json` |
| pi | `~/.pi/agent/extensions/axon-hook.ts` |
| opencode | needs none |

| Agent | Where the skills go |
| :--- | :--- |
| claude | `~/.claude/skills/`, and `skills/` of every other account in `~/.claude-*` |
| codex, agy, pi | `~/.agents/skills/`, one folder for all of them. opencode reads it, too |

- Your own hooks stay. Running it again changes nothing that is already in place.
- A skill of yours with the same name stays, also if it is a link. So does one from Axon that you changed: setup reports it as `kept`. The others follow the version of Axon.
- To do without a skill, delete its folder. Only `axon setup` brings it back.
- Agents that are already running get the hooks after a restart.
- If you run the daemon without `axon service install`, run `axon setup` once. From then on the daemon looks after the hooks.
- Messages from the phone and tasks from other agents reach an agent past its input box, so what you have typed there stays. Commands such as `/compact` still need the box. For agy this works once it has run any `axon` command. After you stop Claude or Codex with Esc, the next message goes through the box again.
- Codex asks once whether to trust the hooks. By default all Codex windows share one background server, which also runs their hooks, so Axon cannot tell which pane a hook belongs to and shows no state.
  - Put `alias codex="codex --no-daemon"` in your shell's startup file. Each Codex has its own process then. Axon adds the option itself to a Codex that it resumes, but not to commands that you give it, such as `axon new --cmd codex`.
  - With the alias, write `command codex queue ...` and `command codex --remote ...`: both refuse `--no-daemon`.
  - A turn ends when you close its terminal, and each further Codex takes about 70 MB instead of 25.
- A settings file that is a symlink is not changed. Setup reports it as `skipped` and exits with an error.

### 3. Pair a Phone

```bash
axon pair
```

Run it in a terminal on the machine with your agents. Out of the box Axon listens on `127.0.0.1` only, where no phone gets in. So it shows the addresses of this machine in your LAN and in Tailscale and asks for one, saves `listen` and a new `auth_token` in `~/.config/axon/config.toml`, offers to restart the service and draws a QR code. Scan it in [Nekox for iOS](https://apps.apple.com/app/id6849102298), 1.0.4 or later. Older versions, and Nekox for macOS up to 0.3.0, cannot read this link.

- The phone has to be in the same network. With Tailscale on both, that is everywhere, and encrypted. In a LAN the connection is plain HTTP: whoever listens there can read it, the token included.
- Only addresses of a network card and of Tailscale are offered and accepted, never those of another VPN, of virtual machines or on the internet. Tailscale counts if `tailscale ip -4` names the address. If you are sure about another one, set `listen` yourself. To come in from the internet, put a proxy with HTTPS in front of it and set `public_url = "https://axon.example.com"`.
- In another network, or when the router gives out new addresses, the machine may not have its address any more. Axon goes on running and listens again when the address is back. `axon service status` and `axon peers` tell. For another address, run `axon pair` again.
- The phone gets no answer? Let TCP port 7420 through the firewall: `sudo ufw allow 7420/tcp`, or `sudo firewall-cmd --permanent --add-port=7420/tcp && sudo firewall-cmd --reload`.
- Without a terminal: `axon pair --address <IP of this machine>`, then `axon service restart`. Whatever is missing is saved, and only the link is printed.
- Keep the link and the QR code to yourself. Whoever has them controls the terminals of this machine.

### 4. Connect Several Machines

Windows, search and dispatches then work across all of them. The machines have to reach each other by LAN or Tailscale. In this example they are `alpha` (192.168.1.10) and `beta` (192.168.1.11), and Axon is installed and running on both.

1. **Look up the name of each machine** with `axon tree`: the first line. It is `node_id` in `~/.config/axon/config.toml`, at first the host name, and has to be different on every machine. If two machines have the same name, stop one of them with `axon service stop` and set `node_id = "gamma"` in step 3. That is all as long as it has not had a window yet. After that its database belongs to the old name and Axon does not start with another one, so move `~/.local/state/axon/axon.db*` away, too. Its history goes with it.

2. **Make one shared secret**, on any of them: `openssl rand -hex 32`, or any other long random text.

3. **Edit `~/.config/axon/config.toml`** on each machine. The keys go to the top of the file, and each only once.

   ```toml
   # On alpha. On beta: its own address and its own token.
   listen = "192.168.1.10:7420"
   auth_token = "<a random text of its own, also from openssl rand -hex 32>"
   # The same on all machines.
   cluster_secret = "<the shared secret>"
   ```

   If you have paired a phone there, `listen` and `auth_token` are set already. Then close the file to others: `chmod 600 ~/.config/axon/config.toml`

4. **Write `~/.config/axon/peers.toml`**, the same file on all machines. The machine skips its own entry.

   ```toml
   [[peers]]
   id = "alpha"
   url = "http://192.168.1.10:7420"

   [[peers]]
   id = "beta"
   url = "http://192.168.1.11:7420"
   ```

5. **Run `axon service restart`** on each machine. Your windows go on running.

6. **Check it** with `axon peers`, on both sides. It can take 15 seconds:

   ```text
   beta	online	3 ms
   ```

   `axon tree` now shows both machines, and `axon new --host beta --cmd "claude"` opens a window over there.

If it says `offline`, the reason is next to it: no connection (the address, `listen` over there, or its firewall), another `cluster_secret`, a wrong name in `peers.toml`, or clocks more than 5 minutes apart. After a correction, run `axon service restart` where you made it.

With plain HTTP, others in the same network can read what goes over it, so use Tailscale addresses or TLS outside your own network. All settings: [`deploy/config.example.toml`](./deploy/config.example.toml) and [`deploy/peers.example.toml`](./deploy/peers.example.toml). TLS and faster terminals over QUIC: [`deploy/QUIC.md`](./deploy/QUIC.md).

### 5. Workspaces, Windows, Splits & Attach

```bash
# Inspect mesh peers and panes
axon peers
axon tree [--host <node>]
axon panes [--host <node>] [--json]

# Create a pane locally or on a remote peer
axon new --session dev --window api --cwd /abs/path/to/repo --cmd "claude"
axon new --host mac-mini --session dev --window worker --cwd /Users/me/repo --cmd "codex --no-daemon"

# Sub-agent lineage: automatically inherits $AXON_PANE_KEY inside an Axon pane
axon new --session dev --window sub --parent <target> --cmd "claude"
axon new --session dev --window top --standalone --cmd "zsh"

# Create and attach immediately, or wrap a command inside tmux
axon run --session dev --window shell -- zsh
axon wrap -- claude

# Split, move a split to a new or existing window, inspect, attach (Ctrl+] to detach cleanly), rename, or kill
axon split <target> --axis horizontal --cwd /abs/path
axon move-pane <target> [--to <other-target> | --window <name>]
axon peek <target> --lines 80
axon attach <target>
axon rename <target> "backend-agent"
axon interrupt <target> --kind esc
axon kill <target>

# Free the memory of an unused agent. Its window and conversation stay, and it goes on
# when the window is opened or a message arrives
axon sleep <target>
axon wake <target>
axon sleep --auto 8h            # by itself after 8 hours without use (default: off)
```

### 6. Cross-Machine Dispatch, Search, History & Persistence

```bash
# Dispatch a Markdown task document to a local or remote agent pane
axon dispatch <node:pane_id> docs/task.md "Review auth middleware" --mode safe
axon reply <sender_pane> <channel_id> "DONE: All tests passing"

# Templates: a command with a first prompt, kept per host. {pr} is a parameter
axon template add "Review PR" --cmd claude --prompt "/review-pr {pr}"
axon template add "API Review" --cmd claude --session review --cwd ~/repo   # always opens there
axon start "Review PR" 480 [--host <node>] [--session <s>] [--cwd <dir>]
axon template list | edit | rm

# Or run the task without a terminal: prints the worker key (w-...)
axon worker spawn docs/task.md "Fix the flaky test" --profile team2
axon worker spawn docs/task.md "Port it" --provider codex --host mac-mini --cwd /Users/me/repo
axon worker list
axon peek <worker>                                 # its steps
axon channel append <channel_id> "Use option A"    # answer a QUESTION, then resume it
axon dispatch <worker> docs/task.md "Continue"
axon kill <worker>

# Search across all online hosts (live screens, metadata, timelines)
axon grep "migration" --scope all -C 1

# Browse and search native agent conversation history across hosts
axon history "oauth" --provider claude --tail 3

# Opt-in reboot persistence for agent panes
axon persist <target>
axon restore --list
axon restore [--host <node>]

# Nekox mobile workbench integration
axon join --name "backend" --pin
axon send --text "Build succeeded" /abs/path/to/screenshot.png
axon send /abs/path/to/plan.md            # opens in the document window of Nekox
axon leave
```

### 7. Desktop of a Mac, for Agents

An agent in a pane can see and operate a Mac on which Nekox runs. Nekox decides what is allowed and asks the user there. Desktop control is off until the user turns it on in Nekox.

```bash
axon mac status --host mac-mini
axon mac windows --host mac-mini
axon mac tree --host mac-mini                      # elements of the front window with their IDs
axon mac press <id> --snapshot <s> --host mac-mini
axon mac set <id> "text" --snapshot <s>            # without --host: this machine
axon mac shot [--window <id>] [-o screen.png]      # prints the path of the file
axon mac click 640 400
axon mac scroll 640 400 --dy -300
axon mac type "text"
axon mac key cmd+shift+p
axon mac open https://example.com | --app Notes
axon mac shortcut "Name" --input "text"
axon mac script 'tell application "Notes" to activate'
```

- It works only from a process in an Axon pane, because the user must be able to tell who asks. A client token is not enough.
- `--timeout` is 90 seconds by default and 300 at most. Ctrl-C cancels the action on the Mac.
- An action is never repeated by itself. If its outcome is lost, the command fails with `unknown`.
- Axon logs the action, the caller, the time and the error code, never what was typed or seen.

### 8. Notifications on the Phone

Nekox for iOS gets notifications without any setup. **By default, their title and text go through a relay that this project runs** on Cloudflare ([`deploy/push-relay`](./deploy/push-relay)), which hands them to Apple. Nothing is sent before a phone has registered for notifications.

- **What it receives**: the device token of the phone; the IP address of the machine that sends; a title with the name of the session (by default that of its folder) and of the machine; a text of at most 160 characters; the IDs of the session and the request, which agent it is and what kind of notification. The text is what the agent said last, what it asks you, the reason of an error, what somebody wrote with `axon send`, or what you have to approve, which can be **the command it wants to run**. A Live Activity also gets the state of the agent, what it waits for, at most 80 characters of that text and how full its context is.
- **What it can see**: all of this. The connections are encrypted, but not end to end.
- **What it keeps**: no titles, no texts and no logs. To count, it keeps a shortened hash of the device token, the day of its last notification and a number. The IP address only serves to limit how much one sender can send. The relay writes it nowhere. After more than 7 days without a notification, these are deleted when the next one passes through without a bearer token, whoever it is for.
- Each device token gets at most 1000 notifications a day.
- If Axon cannot connect at all, it tries once more after 5 seconds, unless the request is settled or the next turn has begun by then. Anything else is not repeated.

To change this, put one of these lines into `~/.config/axon/config.toml` and run `axon service restart`. Do it on every machine, because each one sends the notifications of its own sessions:

```toml
push_relay_url = "off"                       # no relay, so no notifications without APNs or Bark
push_relay_url = "https://push.example.com"  # your own, with push_relay_token as its bearer token
```

With your own APNs key (`apns_*`) or Bark (`bark_url`), the relay is not used unless `push_relay_url` names one.

## Language

Notifications, the descriptions of commands and models, and the other texts that Axon writes for you are in English or Chinese. Axon takes the language of the system: Chinese if the first of `LC_ALL`, `LC_MESSAGES` and `LANG` that is set starts with `zh`, or on a Mac without these if Chinese is the first of its languages, and English otherwise. To choose it yourself, put this at the top of `~/.config/axon/config.toml` and run `axon service restart`:

```toml
language = "zh"   # or "en"
```

`axon service status` shows which one is in use. Each machine has its own, and what is written already stays as it is. Axon 0.3.0 and older do not start with this line, so take it out before you go back to one of them.

## Workspace Crates

| Crate | Responsibility |
| :--- | :--- |
| [`crates/axon-proto`](./crates/axon-proto) | Shared wire contracts: topology (`Host -> Session -> Window -> Pane`), `SplitTree`, `DispatchEdge`, client API v1 `camelCase` models, and binary terminal frames |
| [`crates/axon-mux`](./crates/axon-mux) | `Mux` trait and native PTY backend (`axon-shim`, `portable-pty`, bounded ring buffer, `vt100` snapshots, process-tree inspection & clean process-group reaping) |
| [`crates/axon-providers`](./crates/axon-providers) | Provider detection (`agy` / `claude` / `codex` / `pi` / `opencode` / `shell`), JSONL transcript watchers, context/quota extraction, history search, and hook setup |
| [`crates/axon-dispatch`](./crates/axon-dispatch) | SQLite WAL state store, channel document management, gate-aware dispatch queue, watchdog supervision, read state, and opt-in agent persistence |
| [`crates/axon-mesh`](./crates/axon-mesh) | Symmetric P2P mesh (`peers.toml`, HMAC auth, heartbeats, peer projection), REST/WS/QUIC servers, owner routing, and cross-node aggregation |
| [`crates/axon-cli`](./crates/axon-cli) | Single `axon` binary entrypoint (`daemon`, `shim`, `service`, and all CLI subcommands) |

## Documentation & Agent Skills

- **[docs/DESIGN.md](./docs/DESIGN.md)** — Architecture and protocol design
- **[docs/PLAN.md](./docs/PLAN.md)** — Milestone plan and implementation notes
- **[skills/axon/SKILL.md](./skills/axon/SKILL.md)** — Agent skill for managing Axon workspaces, persistence, search, and history
- **[skills/axon-name/SKILL.md](./skills/axon-name/SKILL.md)** — Agent skill for naming the own pane after its task
- **[skills/axon-dispatch/SKILL.md](./skills/axon-dispatch/SKILL.md)** — Agent skill for dispatching a task to another pane or node and replying to one
- **[skills/axon-mac/SKILL.md](./skills/axon-mac/SKILL.md)** — Agent skill for seeing and operating the desktop of a Mac
- **[skills/agent-crew/SKILL.md](./skills/agent-crew/SKILL.md)** — Agent skill for running codex / pi / agy side by side to do, split, duplicate or review work
- **[skills/lane-lead/SKILL.md](./skills/lane-lead/SKILL.md)** — Agent skill for leading Claude Code workers, one window per job
- **[skills/ui-test-lead/SKILL.md](./skills/ui-test-lead/SKILL.md)** — Agent skill for leading manual UI tests done by a tester agent in a real browser

Axon installs them [with the hooks](#2-install-the-agent-hooks-and-skills). Version 0.2.1 and older do not; copy them yourself there, for Claude Code:

```bash
git clone https://github.com/fingergohappy/axon.git
mkdir -p ~/.claude/skills
cp -R axon/skills/* ~/.claude/skills/
```

## Roadmap

- [ ] Native Windows support (ConPTY + Named Pipes + remote CLI)
- [ ] Homebrew formula (macOS) & Fedora COPR repository
- [ ] End-to-end encrypted relay fallback for restricted networks

## License

Licensed under the [MIT License](./LICENSE).
