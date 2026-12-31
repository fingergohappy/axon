<div align="center">

# axon

**去中心化 Rust Agent Mesh 守护进程 · 原生 PTY 宿主 (`axon-shim`) · 跨机派单总线**

[English](./README.md) | 简体中文 · [Nekox macOS 版](https://github.com/fingergohappy/nekox-macos) · [官网](https://fingergohappy.github.io/nekox-macos/)

[![Release](https://img.shields.io/github/v/release/fingergohappy/axon?include_prereleases&style=flat-square)](https://github.com/fingergohappy/axon/releases)
[![CI](https://img.shields.io/github/actions/workflow/status/fingergohappy/axon/ci.yml?branch=main&label=CI&style=flat-square)](https://github.com/fingergohappy/axon/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg?style=flat-square)](./LICENSE)
[![Rust](https://img.shields.io/badge/rust-edition%202024-orange.svg?style=flat-square)](https://www.rust-lang.org/)

</div>

---

`axon` 是一个**零单点、单二进制（`daemon` + `CLI`）**的 Rust 常驻服务，用于在多台机器之间统一管理 AI 编程 Agent（`claude`、`codex`、`agy`、`pi`、`opencode`）与交互式终端会话。

每台机器运行完全对等的 `axon` 实例——没有中心 `hub`，也不依赖共识集群。谁运行会话，谁就是真相源；任意一台机器离线，其余节点之间依然可以直连派单、托管共享 Markdown 通道、跨机搜索终端与历史对话，并持续为 **[Nekox (macOS)](https://github.com/fingergohappy/nekox-macos)** 与 **Nekox (iOS)** 客户端提供服务。

## 核心特性

- **Owner-Authoritative 零单点 P2P Mesh**
  - 各节点通过 Tailscale / 内网 HTTPS + WSS + HMAC 互联，可选开启 **QUIC over UDP**（`--features quic`，单流无队头阻塞，不通自动回退 WSS）。
  - 任意在线节点都可作为网关，无状态聚合全网 `/v1/topology`、`/v1/search`、`/v1/history/sessions`、`/v1/dispatches` 与 `/v1/persisted`。
- **原生 PTY 宿主（`axon-shim`），与用户 `tmux` 完全隔离**
  - 每个 Pane 由极薄的独立 `axon-shim` 进程保活，内置有界环形字节缓冲与无头 `vt100` 快照；重启或升级 `axon daemon` 绝不中断正在运行的 Agent。
  - 严格只管理 `axon` 自己创建的会话，绝不接管用户在 `tmux` 里自建的窗口。
  - 提供 `axon wrap`，可在 `tmux` 中无缝套壳运行，自动对齐分屏布局并在关闭终端时自动同步清理。
- **状态感知跨机派单与 Watchdog 看门狗**
  - 通过 PTY 直接注入 bracketed paste 字节流（`axon dispatch` / `axon reply` / `axon channel`），内置门禁机制防止误触 `waiting` 审批确认弹窗。
  - 持久化 **Dispatch Watchdog** 自动监测进程退出、完成后忘回信、审批等待超时、任务卡死与远端离线/重启 5 类异常，并按 `dispatchId` 去重唤醒发起方。
  - 原生支持**父子 Agent 血缘标记（`parentPaneKey`）**（在 Axon Pane 内自动继承 `$AXON_PANE_KEY`，支持 `--parent` / `--standalone`）及 `GET /v1/dispatches` + 富 `dispatch.status` 实时事件，供客户端渲染子 Agent 折叠与派单关系图。
- **派出去的 agent 先问派单方（`axon approval`，默认关）**
  - 被派了任务的 Claude 要权限或有问题时，先问派单的 agent，再问你。派单方可以带理由拒绝、回答提问，或附上自己的判断转给你，但不能替你允许。这段时间会话里看得到卡片，也可以直接点，只是不响。用 `[approvals]` 打开，见 [`deploy/config.example.toml`](./deploy/config.example.toml)。
- **无头 Worker（`axon worker spawn`）**
  - 直接运行官方原版 `claude` / `codex` / `agy` / `pi` 的 JSON 流模式，一轮一个进程，不占 Pane。最终输出由 Axon 写进任务文档并通知派单方；追问时恢复同一个会话。
  - 每台机器自己配置多账号 profile，从不猜默认账号；限制并发数；daemon 重启不打断正在跑的一轮。
- **多 Agent 自动识别、跨机全局搜索与历史续聊**
  - 结合进程树检测与 Hook（`axon setup`）自动识别 `claude`、`codex`、`agy`、`pi`、`opencode` 与 `shell`，实时追踪运行状态（`waiting` / `running` / `done` / `idle`）、上下文占用与配额信息。
  - `axon grep` 一键跨机搜索实时终端屏幕、元数据与对话时间线。
  - `axon history` 跨机检索各家原生 JSONL 历史对话，并返回一键续聊命令。
- **按需重启持久化（Opt-In Persistence）**
  - 对任意 Agent Pane 执行 `axon persist <target>` 后，机器重启时自动恢复所属 Session / Window 及对应的原生 Agent 会话（支持 `axon restore` 手动查看与触发）。
- **极致轻量单二进制**
  - LTO + Strip 编译，空载 daemon 常驻内存约 **3–6 MB RSS**，单 shim 环形缓冲有界可控，CLI 冷启动约 **1–2 ms**。

## 架构拓扑

```text
  [linux-box · axon] <─── Tailscale HTTPS/WSS/QUIC + HMAC ───> [laptop · axon]
          ▲                                                           ▲
          └────────────────────── 对等 P2P Mesh ──────────────────────┘
                                       │
                                [mac-mini · axon]
                                │               │
          Unix Socket / WS / QUIC               │  axon-shim（单 Pane PTY 保活）
          /v1/ws/term           ▼               ▼
                       [Nekox (macOS)]   [claude / codex / agy / pi / opencode]
                       [Nekox (iOS)]     （与用户自有 tmux 会话完全隔离）
```

## 平台支持

| 平台 | 架构 | Release 产物 | 系统服务管理 | 状态 |
| :--- | :--- | :--- | :--- | :--- |
| **macOS** (14+) | Apple Silicon (`aarch64`) | `.tar.gz` | `launchd`（`axon service install`） | 已支持 |
| **macOS** (14+) | Intel (`x86_64`) | `.tar.gz` | `launchd`（`axon service install`） | 已支持 |
| **Fedora / Linux** | `x86_64` | `.rpm`、`.deb`、`gnu` 与静态 `musl` `.tar.gz` | `systemd --user`（`axon service install`） | 已支持 |
| **Debian / Ubuntu / Raspberry Pi OS（64 位）** | `aarch64`（`arm64`） / `x86_64`（`amd64`） | `.deb`、静态 `musl` 与 `gnu` `.tar.gz` | `systemd --user`（`axon service install`） | 已支持 |
| **Fedora / Linux** | `aarch64` | `.rpm` 与 `.tar.gz` | `systemd --user`（`axon service install`） | 已支持 |
| **Windows** | `x86_64` / `aarch64` | 通过 **WSL2** 使用 Linux `.tar.gz` | WSL2 内 `systemd` | 暂通过 WSL2（原生支持见 Roadmap） |

> **Windows 说明**：`axon` 当前底层依赖 POSIX PTY、Unix Domain Socket 与 POSIX 进程树检测。Windows 用户目前可在 **WSL2** 中直接安装 Linux `.tar.gz` 使用；原生 Windows（ConPTY + Named Pipe）支持已列入 [Roadmap](#roadmap)。

## 安装方式

**让 agent 来装。** 把这句话发给这台机器上的 Claude、Codex、agy 或 pi：

```text
请照着这份说明，一步步在这台机器上安装 Axon： https://raw.githubusercontent.com/fingergohappy/axon/main/docs/agent-install.md
```

### 一键安装（macOS 与 Linux）

```bash
curl -fsSL https://fingergohappy.github.io/nekox-macos/axon.sh | sh
```

[脚本](https://github.com/fingergohappy/nekox-macos/blob/main/site/axon.sh)会下载最新版本，用 `SHA256SUMS.txt` 校验，安装到 `~/.local/bin/axon` 并启动服务。以后更新可运行 `axon update`，或在 Nekox 的设置里点更新。

### 预编译安装包（GitHub Releases）

前往 [GitHub Releases](https://github.com/fingergohappy/axon/releases) 下载对应平台的文件，把 `SHA256SUMS.txt` 也下载到同一目录，然后校验：

```bash
# 清单里有所有系统的文件，--ignore-missing 会跳过你没下载的
sha256sum --ignore-missing -c SHA256SUMS.txt          # macOS：shasum -a 256 --ignore-missing -c SHA256SUMS.txt
```

**升级**：`axon update` 会安装最新版本并重启服务，窗口不会断。它只安装带有本项目签名的包。新版本起不来时，会退回旧版本，消息也恢复原样。`.deb` 和 `.rpm` 需要 `sudo`，会要你输入密码，而且不会自动退回。它只替换 `~/.local/bin/axon` 和这两种包，不动放在其他位置的程序。如果是手动升级，之后用自己的账号运行 `axon service restart`。

#### Fedora（`.rpm`）

```bash
# 将 <version> 与 <arch>（x86_64 或 aarch64）替换为实际文件名
sudo dnf install ./axon-<version>-1.fc*.<arch>.rpm
axon --version
```

#### Debian / Ubuntu / Raspberry Pi OS（`.deb`）

```bash
# 树莓派（64 位 arm64）或 amd64；内置静态 musl 二进制，无 glibc 版本限制
sudo apt install ./axon_<version>_arm64.deb
axon --version
```

#### macOS 与 Linux（`.tar.gz`）

> 树莓派（Raspberry Pi OS Bullseye / Bookworm / Trixie）或较老 Linux 发行版建议优先使用静态链接的 `*-unknown-linux-musl.tar.gz`（零 glibc 依赖）。

```bash
# 以 macOS Apple Silicon 为例
tar -xzf axon-v0.4.0-aarch64-apple-darwin.tar.gz
install -m 755 axon-v0.4.0-aarch64-apple-darwin/axon ~/.local/bin/axon
axon --version
```

### 从源码编译

需要 Rust **1.88+**（Edition 2024）与 C 编译器（`gcc` 或 `clang`）。

```bash
git clone https://github.com/fingergohappy/axon.git
cd axon
cargo build --release --features quic -p axon-cli
install -m 755 target/release/axon ~/.local/bin/axon
```

在 macOS 上建议使用 `./scripts/install-macos.sh`：它会完成编译、使用固定的 `com.axon.daemon` 标识符对临时副本签名（可用时自动选用唯一的 Apple Development 证书，否则退回 ad-hoc）、备份旧版为 `axon.bak` 并原子替换 `~/.local/bin/axon`，最后通过 `axon service` 重启，避免每次重编后重复触发 macOS 授权弹窗。

### 命令行补全（Zsh）

仓库内提供 [completions/_axon](./completions/_axon)，支持全部子命令、参数选项以及实时补全主机名、Pane 目标与会话名（Fedora `.rpm` 安装包会自动安装到 `/usr/share/zsh/site-functions/_axon`）：

```bash
# 将 `_axon` 软链到 `$fpath` 中的目录（如 ~/.local/share/zsh/site-functions 或 ~/.local/share/zinit/completions）
mkdir -p ~/.local/share/zsh/site-functions
ln -sfn "$(pwd)/completions/_axon" ~/.local/share/zsh/site-functions/_axon

# 若该目录尚未在 $fpath 中，请在 ~/.zshrc 的 `compinit` 前添加：
#   fpath=(~/.local/share/zsh/site-functions $fpath)
rm -f ~/.zcompdump* && exec zsh
```

### 卸载

```bash
axon service uninstall          # 会说还有几个窗口在运行，并问要不要一起结束
axon setup --uninstall          # 从各个 agent 里移除 hook 和 skill
```

不回答 yes、也不加 `axon service uninstall --end-windows` 时，窗口里的 agent 会继续运行，但再也没有地方能看到它们。之后删除程序：`sudo dnf remove axon`、`sudo apt remove axon` 或 `rm ~/.local/bin/axon`。

设置和任务记录会留下。要一起删除：`rm -r ~/.config/axon ~/.local/state/axon`

## 快速上手

### 1. 启动守护进程与开机自启

```bash
# 注册并启动用户级服务（Linux 用 systemd，macOS 用 launchd）
axon service install
axon service status
# Linux 上退出登录时，systemd 会结束它和所有窗口，除非打开 linger：
# sudo loginctl enable-linger $USER

# 没有服务管理器时，在一个一直开着的终端（如 tmux）里直接运行
axon daemon

# 可选：让 Agent 按你实际敲的命令命名（例如 alias `clt`），加到 ~/.zshrc
eval "$(axon shell-init zsh)"
```

两种方式都会在没有 `~/.config/axon/config.toml` 时写一份，里面是最常改的几项，每项都有注释。全部设置见 [`deploy/config.example.toml`](./deploy/config.example.toml)。Axon 只在启动时读这个文件，改完运行 `axon service restart`。

### 2. 安装 Agent Hook 与 Skill

Axon 靠 hook 知道 agent 在运行、在等你，还是已经做完。不装的话状态可能一直是“未知”，派过去的任务也就不会自动送达。[skill](#文档与-agent-skills) 教 agent 使用 Axon：派任务、回报结果、给你看图。

用 `axon service install` 装的服务不用管：daemon 会自己装好，并且每分钟检查一次，新账号、新装的 agent、过期的 hook 和 skill 都会补上。它只处理这台机器上用过的 agent。没用这个服务，或者想手动装：

```bash
axon setup                      # 装全部；只装一家用 --provider claude
axon setup --uninstall          # 卸载，之后 daemon 也不会再装
```

| Agent | hook 装在哪 |
| :--- | :--- |
| claude | `~/.claude/settings.json`，以及 `~/.claude-*` 里其他账号的 `settings.json` |
| claude（收消息） | `~/.claude/skills/axon-inbox/`，是一个插件 |
| codex | `~/.codex/hooks.json` |
| agy | `~/.gemini/config/hooks.json` |
| pi | `~/.pi/agent/extensions/axon-hook.ts` |
| opencode | 不需要 |

| Agent | skill 装在哪 |
| :--- | :--- |
| claude | `~/.claude/skills/`，以及 `~/.claude-*` 里其他账号的 `skills/` |
| codex、agy、pi | `~/.agents/skills/`，共用一份；opencode 也会读这里 |

- 你自己的 hook 会保留；重复运行不会改动已经装好的。
- 你自己的同名 skill 不会动，软链接也一样；Axon 装的 skill 被你改过之后也不会动，这时报告 `kept`。其余的跟着 Axon 版本更新。
- 不想要哪个 skill，删掉它的文件夹就行，只有再次运行 `axon setup` 才会装回来。
- 已经在运行的 agent 要重开才会加载 hook。
- 如果没用 `axon service install`，而是自己启动 daemon，先跑一次 `axon setup`，之后就由 daemon 维护。
- 手机发来的消息和其他 agent 派来的任务不经过输入框，你打了一半的字不受影响。`/compact` 这类命令仍然走输入框。agy 要先运行过任意一条 `axon` 命令才行。用 Esc 停掉 Claude 或 codex 之后，下一条消息会改走输入框。
- codex 会问一次是否信任这些 hook。默认所有 codex 窗口共用一个后台服务，hook 也在那里运行，Axon 分不清是哪个窗口，也就没有状态。
  - 请在 shell 的启动文件里加上 `alias codex="codex --no-daemon"`，让每个 codex 用自己的进程。由 Axon 恢复的 codex 会自动加这个参数；你自己给的命令不会改，例如 `axon new --cmd codex`。
  - 加了 alias 之后，`codex queue` 和 `codex --remote` 要写成 `command codex queue ...`、`command codex --remote ...`，它们不接受 `--no-daemon`。
  - 关掉终端，正在进行的那一轮就结束；每多开一个 codex 约占 70 MB，共用时约 25 MB。
- 配置文件如果是软链接，不会改动它，会报告 `skipped` 并以错误退出。

### 3. 配对手机

```bash
axon pair
```

在跑 agent 的那台机器上，打开终端运行。Axon 装好后只监听 `127.0.0.1`，手机进不来。所以它会列出本机在局域网和 Tailscale 里的地址让你选一个，把 `listen` 和新生成的 `auth_token` 写进 `~/.config/axon/config.toml`，问你要不要重启服务，然后画出二维码。用 [Nekox iOS 版](https://apps.apple.com/app/id6849102298)（1.0.4 以上）扫它。更早的版本，以及 0.3.0 和更早的 Nekox macOS 版，读不到这个链接。

- 手机要和这台机器在同一个网络。两边都装 Tailscale 的话在哪里都能连，而且加密。局域网里走的是明文 HTTP，同一网络里监听的人看得到内容，包括令牌。
- 只列出、也只接受真实网卡和 Tailscale 的地址，其他 VPN、虚拟机和公网的都不行。Tailscale 的地址以 `tailscale ip -4` 的结果为准。确定要用别的地址，就自己写 `listen`。想从公网连进来，在前面放一个带 HTTPS 的代理，再设 `public_url = "https://axon.example.com"`。
- 换了网络，或者路由器重新分配了地址，这台机器可能就没有原来的地址了。Axon 会照常运行，地址回来后自动恢复监听；`axon service status` 和 `axon peers` 会说明。要换地址，重新运行 `axon pair`。
- 手机连不上？防火墙要放行 TCP 7420：`sudo ufw allow 7420/tcp`，或 `sudo firewall-cmd --permanent --add-port=7420/tcp && sudo firewall-cmd --reload`。
- 不在终端里时：`axon pair --address <本机 IP>`，再运行 `axon service restart`。缺的设置会写好，只打印链接。
- 链接和二维码不要给别人看，拿到的人就能控制这台机器的终端。

### 4. 多台机器互联

连上之后，窗口、搜索和派单都能跨机器用。机器之间要能通过局域网或 Tailscale 互相访问。下面的例子是 `alpha`（192.168.1.10）和 `beta`（192.168.1.11），两台都已装好 Axon 并在运行。

1. **查每台机器的名字**：运行 `axon tree`，看第一行。它就是 `~/.config/axon/config.toml` 里的 `node_id`，最初取主机名，每台必须不同。两台重名时，在其中一台运行 `axon service stop`，在第 3 步里加上 `node_id = "gamma"`。那台还没开过窗口的话，这样就行了。开过以后，数据库归旧名字所有，换了名字 Axon 就启动不了，还要把 `~/.local/state/axon/axon.db*` 移走，那台之前的记录也就不在了。

2. **生成一个共用密钥**，在任意一台上：`openssl rand -hex 32`，别的够长的随机文字也行。

3. **每台都编辑 `~/.config/axon/config.toml`**。这几行写在文件最上面，每个键只能出现一次。

   ```toml
   # 这是 alpha 的。beta 上写它自己的地址和自己的令牌。
   listen = "192.168.1.10:7420"
   auth_token = "<这台自己的随机文字，也用 openssl rand -hex 32 生成>"
   # 所有机器相同。
   cluster_secret = "<共用密钥>"
   ```

   在这台上配对过手机的话，`listen` 和 `auth_token` 已经有了。写完后不让别人读：`chmod 600 ~/.config/axon/config.toml`

4. **写 `~/.config/axon/peers.toml`**，所有机器用同一份，本机那一条会自动跳过。

   ```toml
   [[peers]]
   id = "alpha"
   url = "http://192.168.1.10:7420"

   [[peers]]
   id = "beta"
   url = "http://192.168.1.11:7420"
   ```

5. **每台都运行 `axon service restart`**，窗口不会断。

6. **确认**：两边都运行 `axon peers`，最多要等 15 秒：

   ```text
   beta	online	3 ms
   ```

   这时 `axon tree` 里两台都在，`axon new --host beta --cmd "claude"` 会在那边开一个窗口。

如果显示 `offline`，原因就写在旁边：连不上（地址、那边的 `listen` 或防火墙）、`cluster_secret` 不同、`peers.toml` 里名字不对，或者时钟相差超过 5 分钟。改完后，在改动的那台上运行 `axon service restart`。

走明文 HTTP 时，同一网络里的人看得到内容，所以在自己的网络之外请用 Tailscale 地址或 TLS。全部设置见 [`deploy/config.example.toml`](./deploy/config.example.toml) 和 [`deploy/peers.example.toml`](./deploy/peers.example.toml)；TLS 和更快的 QUIC 终端见 [`deploy/QUIC.md`](./deploy/QUIC.md)。

### 5. 工作区、窗口、分屏与接管

```bash
# 查看集群节点与会话拓扑
axon peers
axon tree [--host <node>]
axon panes [--host <node>] [--json]

# 在本机或远端节点创建新窗口
axon new --session dev --window api --cwd /abs/path/to/repo --cmd "claude"
axon new --host mac-mini --session dev --window worker --cwd /Users/me/repo --cmd "codex --no-daemon"

# 父子血缘：在 Axon Pane 内默认自动继承 $AXON_PANE_KEY，也可手动指定或断开
axon new --session dev --window sub --parent <target> --cmd "claude"
axon new --session dev --window top --standalone --cmd "zsh"

# 创建并立即进入终端，或在 tmux 中无缝套壳
axon run --session dev --window shell -- zsh
axon wrap -- claude

# 分屏、将分屏移到新窗口或其他窗口、查看屏幕、临时接管（Ctrl+] 无损退出）、重命名与关闭
axon split <target> --axis horizontal --cwd /abs/path
axon move-pane <target> [--to <other-target> | --window <name>]
axon peek <target> --lines 80
axon attach <target>
axon rename <target> "backend-agent"
axon interrupt <target> --kind esc
axon kill <target>

# 释放闲置 agent 的内存：窗口和对话都保留，打开窗口或有消息到达时接着原来的对话继续
axon sleep <target>
axon wake <target>
axon sleep --auto 8h            # 8 小时没用就自动休眠（默认 off，关闭）
```

### 6. 跨机派单、全局搜索、历史续聊与持久化

```bash
# 向本机或远端 Agent 派发 Markdown 任务文档并回信
axon dispatch <node:pane_id> docs/task.md "Review auth middleware" --mode safe
axon reply <sender_pane> <channel_id> "DONE: All tests passing"

# 模板：命令加第一句话，存在各自的机器上。{pr} 是参数
axon template add "Review PR" --cmd claude --prompt "/review-pr {pr}"
axon template add "API Review" --cmd claude --session review --cwd ~/repo   # 固定开在这里
axon start "Review PR" 480 [--host <node>] [--session <s>] [--cwd <dir>]
axon template list | edit | rm

# 或者不开终端直接跑任务：输出 worker 的 key（w-...）
axon worker spawn docs/task.md "修好那个偶发失败的测试" --profile team2
axon worker spawn docs/task.md "移植过去" --provider codex --host mac-mini --cwd /Users/me/repo
axon worker list
axon peek <worker>                              # 看它跑到哪一步
axon channel append <channel_id> "选 A"         # 回答 QUESTION，再让它接着跑
axon dispatch <worker> docs/task.md "继续"
axon kill <worker>

# 跨所有在线节点全局搜索（实时屏幕 / 元数据 / 对话时间线）
axon grep "migration" --scope all -C 1

# 跨节点浏览与搜索各家 Agent 原生历史会话
axon history "oauth" --provider claude --tail 3

# 按需开启 Agent 重启自动恢复
axon persist <target>
axon restore --list
axon restore [--host <node>]

# 接入 Nekox 移动端工作台与文件/截图推送
axon join --name "backend" --pin
axon send --text "构建已完成" /abs/path/to/screenshot.png
axon send /abs/path/to/plan.md            # 在 Nekox 的文档窗口里阅读
axon leave
```

### 7. 让 Agent 操作 Mac 桌面

Pane 里的 Agent 可以查看和操作一台运行着 Nekox 的 Mac。能不能做由 Nekox 决定，并在那台 Mac 上询问用户。桌面控制默认关闭，要用户在 Nekox 里打开。

```bash
axon mac status --host mac-mini
axon mac windows --host mac-mini
axon mac tree --host mac-mini                      # 当前窗口的控件和 ID
axon mac press <id> --snapshot <s> --host mac-mini
axon mac set <id> "文字" --snapshot <s>            # 不写 --host 就是本机
axon mac shot [--window <id>] [-o screen.png]      # 打印图片文件的路径
axon mac click 640 400
axon mac scroll 640 400 --dy -300
axon mac type "文字"
axon mac key cmd+shift+p
axon mac open https://example.com | --app Notes
axon mac shortcut "名称" --input "文字"
axon mac script 'tell application "Notes" to activate'
```

- 只能由 Axon Pane 里的进程使用，因为用户必须看得出是谁在请求。只有客户端 token 不行。
- `--timeout` 默认 90 秒，最多 300 秒。按 Ctrl-C 会取消 Mac 上的动作。
- 动作绝不自动重做。结果丢失时，命令以 `unknown` 失败。
- Axon 的日志只记动作名、调用者、耗时和错误码，不记输入或看到的内容。

### 8. 手机通知

Nekox iOS 版不用任何设置就能收到通知。**默认情况下，通知的标题和正文会经过本项目运行的中转**（在 Cloudflare 上，代码见 [`deploy/push-relay`](./deploy/push-relay)），由它交给 Apple。手机登记接收通知之前，什么都不会发出去。

- **它收到什么**：手机的设备令牌；发送通知的那台机器的 IP 地址；标题，里面有会话名（默认是所在目录的名字）和机器名；最多 160 字的正文；会话和请求的 ID，是哪种 agent，以及通知的类别。正文是 agent 最后说的话、它向你提的问题、报错的原因、别人用 `axon send` 发的话，或者请你批准的内容，最后这种可能就是**它要执行的命令**。实时活动另外带有 agent 的状态、它在等什么、最多 80 字的正文和上下文用量。
- **它看得到什么**：以上全部。连接是加密的，但不是端到端加密。
- **它留下什么**：不保存标题和正文，也不写日志。为了计数，会保存设备令牌的哈希（截短）、最后一次通知的日期和次数。IP 地址只用来限制同一来源的发送量，中转不把它写到任何地方。超过 7 天没有通知的，在之后第一次有不带口令的通知经过时删除，不论那条通知发给谁。
- 每个设备令牌每天最多 1000 次。
- 完全连不上时，Axon 5 秒后补发一次；请求已经处理，或者下一轮已经开始，就不补了。其他失败都不重发。

要改的话，在 `~/.config/axon/config.toml` 里写下面其中一行，再运行 `axon service restart`。每台机器都要改，因为各台机器只推送自己的会话：

```toml
push_relay_url = "off"                       # 不用中转；没配 APNs 或 Bark 就不发通知
push_relay_url = "https://push.example.com"  # 换成自己的，口令写在 push_relay_token
```

配了自己的 APNs 密钥（`apns_*`）或 Bark（`bark_url`）时不走这个中转，除非用 `push_relay_url` 写明一个。

## 语言

推送、命令和模型的说明，以及 Axon 写给你看的其他文字，有中文和英文两种。默认跟随系统：`LC_ALL`、`LC_MESSAGES`、`LANG` 里第一个设了值的以 `zh` 开头就用中文；Mac 上三个都没有时，看系统语言列表的第一项是不是中文；其他情况用英文。想自己指定，就在 `~/.config/axon/config.toml` 顶部加上这一行，再运行 `axon service restart`：

```toml
language = "zh"   # 或 "en"
```

`axon service status` 会显示正在用哪一种。每台机器各自设置，已经写出去的文字不会变。Axon 0.3.0 和更早的版本不认识这一行，带着它不能启动，所以退回旧版之前先删掉它。

## Workspace 模块结构

| Crate | 职责 |
| :--- | :--- |
| [`crates/axon-proto`](./crates/axon-proto) | 共享协议模型：`Host -> Session -> Window -> Pane` 拓扑、`SplitTree`、`DispatchEdge`、客户端 API v1 `camelCase` 契约与二进制终端帧 |
| [`crates/axon-mux`](./crates/axon-mux) | `Mux` 抽象与原生 PTY 后端（`axon-shim`、`portable-pty`、有界环形缓冲、`vt100` 快照、进程树检测与进程组干净回收） |
| [`crates/axon-providers`](./crates/axon-providers) | 多家 Agent 识别（`agy` / `claude` / `codex` / `pi` / `opencode` / `shell`）、JSONL 日志监听、上下文与配额提取、历史检索及 Hook 安装 |
| [`crates/axon-dispatch`](./crates/axon-dispatch) | SQLite WAL 状态库、通道文档协议、状态感知派单队列、Watchdog 监管、已读状态与按需重启持久化 |
| [`crates/axon-mesh`](./crates/axon-mesh) | 对等 P2P Mesh（`peers.toml`、HMAC 鉴权、心跳、事件投影）、REST / WS / QUIC 服务、Owner 路由与跨节点聚合 |
| [`crates/axon-cli`](./crates/axon-cli) | 单一 `axon` 二进制入口（`daemon`、`shim`、`service` 与全部 CLI 子命令） |

## 文档与 Agent Skills

- **[docs/DESIGN.md](./docs/DESIGN.md)** — 架构设计与协议规范
- **[docs/PLAN.md](./docs/PLAN.md)** — 分阶段实现计划与设计备忘
- **[skills/axon/SKILL.md](./skills/axon/SKILL.md)** — 供 AI Agent 使用的 Axon 工作区/搜索/持久化技能
- **[skills/axon-name/SKILL.md](./skills/axon-name/SKILL.md)** — 让 AI Agent 按当前任务给自己的窗口起名
- **[skills/axon-dispatch/SKILL.md](./skills/axon-dispatch/SKILL.md)** — 供 AI Agent 使用的派单与回信技能 (本机与跨机)
- **[skills/axon-mac/SKILL.md](./skills/axon-mac/SKILL.md)** — 供 AI Agent 查看和操作 Mac 桌面的技能
- **[skills/agent-crew/SKILL.md](./skills/agent-crew/SKILL.md)** — 起 codex / pi / agy 窗口并行执行、拆分、对照或评审
- **[skills/lane-lead/SKILL.md](./skills/lane-lead/SKILL.md)** — 担任总控，一个任务一个 Claude Code 窗口
- **[skills/ui-test-lead/SKILL.md](./skills/ui-test-lead/SKILL.md)** — 指挥浏览器测试员逐项做 UI 测试

Axon 会[连同 hook 一起](#2-安装-agent-hook-与-skill)装好它们。v0.2.1 及更早的版本不会，需要自己复制，以 Claude Code 为例：

```bash
git clone https://github.com/fingergohappy/axon.git
mkdir -p ~/.claude/skills
cp -R axon/skills/* ~/.claude/skills/
```

## Roadmap

- [ ] Windows 原生支持（ConPTY + Named Pipe + 远程客户端 CLI）
- [ ] Homebrew Formula（macOS）与 Fedora COPR 源
- [ ] 弱网/受限网络下的端到端加密中继回退

## 开源协议

基于 [MIT License](./LICENSE) 开源。
