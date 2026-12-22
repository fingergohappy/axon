# axon 分阶段开发计划（Agent 可直接派单版）

> 本文档按 **Milestone（M1–M8）** 拆分任务，每个里程碑边界独立、验收明确，可直接复制对应章节作为 `tmux-dispatch` / `remote-dispatch` 任务书派给不同 Agent 执行。

---

## 全局协作铁律（所有 Milestone 必守）

1. **参考仓库严格只读**：
   - `/home/finger/code/mycode/siligod` 仅作协议与边界参考，**严禁修改、提交或重启现网 `siligod` 服务**。
   - `mini:/Users/finger/code/mycode/macos/Nekox` 仅作下沉规范参考，**严禁修改现网 `Nekox.app`、`~/.config/nekox/config.toml` 或用户现有 `tmux` 会话**。
2. **严格遵守 Crate 边界**：只修改本 Milestone「允许修改范围」内列出的 crate 与文件，不要顺手重构其他 crate。
3. **不留编译警告与失败测试**：每个 Milestone 提交前必须通过：
   ```bash
   cargo fmt --check
   cargo clippy --all-targets -- -D warnings
   cargo test
   ```
4. **测试隔离**：`NativePtyBackend` / `axon-shim` 及所有集成测试必须使用独立临时目录与 Unix Socket 并在测试结束（含 panic）时干净清理子进程与进程组，**绝不触碰用户现有 `tmux` 或系统会话**。
5. **契约先行**：涉及 SiliGo v1 / Nekox 的 JSON 结构体必须带序列化快照单测，严格遵守 `camelCase`、空数组为 `[]`、非可选字段不得省略；二进制帧 `/v1/ws/term` 必须带 round-trip 编解码单测。
6. **安全与隐私**：代码、测试与文档中不得硬编码真实 token、私有机名、Tailscale IP 或个人绝对路径；所有 `paneId`/`windowId`/`sessionId` 在路径拼接、命令执行或跨节点路由前必须严格正则校验。

---

## Milestone 依赖图

```text
Phase 1: 原生 PTY 宿主 + 去中心化 Mesh & 底层 Dispatch 总线（优先落地）

   [M1: Workspace 底座 + 配置 + HMAC + axon-proto (含 Topology/SplitTree/TermFrame)]
                 │
         ┌───────┴───────┐        <── M2 与 M3 可完全并行派单
         ▼               ▼
   [M2: axon-mux]    [M3: axon-dispatch]
   (axon-shim PTY    (SQLite WAL + 文档托管
    + vt100 快照      + 队列 + unreadDone/pin)
    + 原生 SplitTree)
         │               │
         └───────┬───────┘
                 ▼
   [M4: axon-mesh + axon-cli (Phase 1 P2P Daemon & Dispatch CLI)]
                 │
                 ▼
Phase 2: 5 家 Agent 引擎 + SiliGo v1 & Nekox 薄客户端全量接入

   [M5: axon-providers 底座 + 5 家进程树打分 + agy / claude + setup]
                 │
                 ▼
   [M6: codex / pi / opencode + usage 配额 + 后台任务 + turn diff]
                 │
                 ▼
   [M7: SiliGo v1 全量 REST/WS + Nekox Control/Data Plane (/v1/topology,/ws/term) + attach/send]
                 │
                 ▼
   [M8: TLS 热重载 + 独立 APNs/Relay/Bark + service 托管 + 跨平台发布验收]
                 │
                 ▼
Phase 3（可选性能加速）:
   [M9: QUIC over Tailscale UDP 传输层 (quinn ↔ NWProtocolQUIC)]
```

> **提示**：M1 完成后可立刻**并行派发 M2 与 M3**；M5 冻结 `AgentProvider` trait 后可将 M6 拆成并行子任务。

---

## Phase 1 — 原生 PTY 宿主 + 去中心化 Mesh & 底层 Dispatch 总线

### M1 — Workspace 依赖底座、配置/Peer 解析、HMAC 与 `axon-proto`

- **目标**：搭好全 Workspace 共享依赖版本、配置/Peer 解析、常量时间鉴权、统一寻址，以及 SiliGo v1 + Dispatch v2 + Nekox `Topology`/`SplitTree`/二进制终端帧协议类型。
- **允许修改范围**：`Cargo.toml`、`Cargo.lock`、`crates/axon-proto/**`
- **依赖前置**：无（首个里程碑）
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/{protocol/types,config/config,cluster/protocol,api/auth}.go`
  - Swift: `mini:/Users/finger/code/mycode/macos/Nekox/Sources/Core/{Models,SplitTree}.swift`
- **交付物清单**：
  1. 根 `Cargo.toml` 配置 `[workspace.dependencies]`（`tokio`、`serde`、`serde_json`、`toml`、`hmac`、`sha2`、`subtle`、`hex`、`uuid`、`time`、`thiserror` 等）。
  2. `axon-proto` 实现：
     - `address`：`PaneTarget` 解析/格式化（`<id>`、`native:<id>`、`<node>:<id>`、`<node>:native:<id>`、`local:<surface_id>`、`<node>:local:<surface_id>`，以及规范 `SanitizeNodeName`）；不承担用户自有 `tmux` `%12` 接管。
     - `config`：`NodeConfig`（对齐 `DESIGN.md §4.1`：默认监听 `127.0.0.1:7420`、`unix_socket`、`db_path`、`auth_token`、`cluster_secret`、`hook_secret`、TLS 与 `question_answer_mode`，不含 `discover_tmux`）、`PeersConfig`（`peers.toml`）。
     - `auth`：常量时间 Bearer 比对、HMAC-SHA256 签名/验签（±300s 防重放）。
     - `v1`：SiliGo v1 基础枚举与结构体（`ProviderId` 含 `opencode` 扩展、`SessionStatus`、`DeliveryMode`、`ApiError`、`MachineInfo`、`PaneInfo`），严格 `camelCase`。
     - `v2`：Dispatch & Peer 协议（`DispatchRequest` 含 `stallTimeoutSec`/`maxTimeoutSec`/`idleGraceSec`、`DispatchReceipt`、`DispatchStatus`、`WatchdogAlert`、`ChannelMeta`、`ChannelAppendRequest`、`PeerHealth`、`AdapterRegisterRequest`）。
     - `topology` & `layout`：Nekox `HostSummary`、`SessionSummary`、`WindowSummary`、`PaneSummary`（含 `backend` 枚举 `native | local`、`unreadDone`/`windowPaneCount`）、`AgentState` 优先级（`waiting(0)>running(1)>done(2)>idle(3)`）、`SplitNode<String>` / `SplitTree<String>`。
     - `term_frame`：`/v1/ws/term` 二进制信封编解码（`Subscribe`/`Unsubscribe`/`Pause`/`Resume`/`Resize`/`Input`/`HydrateSnapshot`/`Output`/`StreamState`/`Error` + flags `SYNC_FRAME|ALT_SCREEN|CURSOR_VISIBLE|ZSTD_COMPRESSED` 预留位）。
  3. 单元测试：寻址边界、TOML 校验、HMAC 过期/篡改拒绝、JSON `camelCase`/非空快照、二进制帧 round-trip 与畸形长度拒绝。
- **验收标准**：`cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test -p axon-proto` 全绿。

---

### M2 — `axon-mux`（纯原生 `NativePtyBackend` / `axon-shim`，不自动接管用户 `tmux`）

- **目标**：实现可扩展 `Mux` trait 与纯原生 **`NativePtyBackend`**（`axon-shim` 单会话保活 + `portable-pty` + 有界 RingBuffer + `vt100` 快照 + 原生 `SplitTree` + 进程树/进程组 `reap` + `boot_id`）。**明确不实现 `TmuxBackend`**：用户自己在 `tmux` 中启动的会话保持完全隔离、不受 `axon` 干涉。
- **允许修改范围**：`crates/axon-mux/**`、`Cargo.toml`（仅 `portable-pty` / `vt100` 依赖）
- **依赖前置**：M1（可与 M3 并行）
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/mux/**`、`/home/finger/code/mycode/siligod/internal/proc/**`
  - Swift: `mini:/Users/finger/code/mycode/macos/Nekox/Sources/Engine/{TmuxCCConnection,TmuxCCParser,TmuxLayoutParser,DiscoveryScripts}.swift`
- **交付物清单**：
  1. 统一 `Mux` trait（`list_panes`、`create_session`、`create_window`、`split_pane`、`close_split_pane`、`focus_pane`、`kill_pane_tree`、`inspect_pane_processes`、`send_raw_input`、`send_bracketed_paste`、`send_interrupt`、`peek_capture`、`inspect_pane_gate`、`resize_pane`、`subscribe_stream`）。
  2. **`NativePtyBackend`（`src/native/`，严格 `1 Pane = 1 axon-shim`，额外暴露 Watchdog 活动信号 `last_output_at` / `exit_code`）**：
     - `axon-shim` 协议与核心循环（独立运行，零业务逻辑，~400–600 行，支持 `axon shim` 子命令）：持有单会话 PTY `master_fd`、有界环形字节缓冲（默认 2–4 MB，退出即释放）、轻量 `vt100` 屏幕快照（产出普通屏/备选屏 + 精确光标 X/Y/显隐 + DEC 2026 原子帧）。
     - 守住 3 个核心不变量：① 首屏水合同时还原 `vt100` 终端模式（alternate screen / bracketed paste / mouse / application cursor）；② 有界 `broadcast` 通道，`Lagged` 时补发最新快照绝不阻塞 PTY 读循环；③ 仅 `isOwner=true` 触发 `TIOCSWINSZ`，后台观看不抢尺寸。
     - `daemon` 重启后重连全部存活 `axon-shim` Unix Socket，不中断任何运行中 Agent；直接透传 Kitty 图片与独立 `Esc`；支持 `send_bracketed_paste` 直写 `master_fd`；精准 `killpg` 回收。
  3. 原生 `SplitTree` 布局管理（`src/layout.rs`）：配合上层 `Session → Window(SplitTree) → Pane` 逻辑树维护 `leaf`/`split`、`paneRects`、`activePaneId`，支持 `split_pane`/`close_split_pane` 及主 pane 关闭退回单屏时上报唯一存活 `paneId`。
  4. `reap`（快照子孙 PID 与启动时间防 PID 复用）、`inspect_pane_processes` 与 `boot_id()`。
  5. 隔离测试：spawn → 模拟 daemon 断连重连（shim 存活）→ `vt100` 快照 DEC 2026 & 终端模式还原校验 → 慢消费 `Lagged` 快照追平 → `isOwner` 尺寸仲裁 → 独立 `Esc` 透传 → 原生 `SplitTree` → 退出后内存归零 & 进程回收。
- **验收标准**：`cargo clippy --all-targets -- -D warnings && cargo test -p axon-mux` 全绿，零残留进程。

---

### M3 — `axon-dispatch`（SQLite WAL、通道文档托管、投递队列与共享状态）

- **目标**：实现本地持久化存储、符合 `docs/tmux-channel/` 规范的 Markdown 通道文档校验/读写/追加引擎、状态感知投递队列，以及跨端共享的 `unreadDone` / `pinned` / `customName` 元数据表。
- **允许修改范围**：`crates/axon-dispatch/**`
- **依赖前置**：M1（可与 M2 并行）
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/store/sqlite.go`
  - Skill: `~/.gemini/config/skills/tmux-dispatch/SKILL.md`、`tmux-reply/SKILL.md`
- **交付物清单**：
  1. `Store`（`rusqlite` bundled，WAL + 串行写线程/连接）：
     - Phase 1 表：`events`、`workspace_sessions`、`windows`（逻辑 `Session → Window(SplitTree) → Pane` 元数据）、`channels`、`dispatches`（含 `last_activity_at`、`watchdog_notified_state`、`stall_timeout_sec`、`max_timeout_sec`、`idle_grace_sec`）、`delivery_queue`、`peers_cache`、`pane_meta`（存储 `unreadDone`、`pinned`、`customName`、`lastReadAt`）。
     - 预留 M7 扩展表迁移钩子（`sessions`、`timeline_items`、`approvals`、`questions`、`devices`、`media`）。
  2. `ChannelService`：创建/登记 channel 文档（防路径穿越、原子写）、`append_section`（校验末尾 `## Report`/`## 回报` 与 `DONE:`/`BLOCKED:`/`QUESTION:` 前缀、折叠截断单行 160 字符）。
  3. `DeliveryQueue`：`safe`/`auto`/`queue`/`cut_in`/`interrupt` 决策，防自发自收，完整状态流转单测。
  4. `Watchdog` 状态机：覆盖崩溃/退出、完成忘回 `reply`（`running→idle` 超宽限期无 `## Report`）、`waiting` 卡确认超时、零活动假死（`--stall-timeout` / `--timeout`）、peer 离线/`boot_id` 变更 5 类判定与按 `dispatch_id` 严格去重单测。
  5. `ReadStateService`：`unreadDone` 状态迁移与 `markRead(paneKey)` 事件生成。
- **验收标准**：`cargo clippy --all-targets -- -D warnings && cargo test -p axon-dispatch` 全绿。

---

### M4 — `axon-mesh` + `axon-cli`（Phase 1 去中心化 Daemon、Shim 与 Dispatch CLI）

- **目标**：串联 M1–M3，交付**可真实跨机部署使用的 Phase 1 二进制**，跑通去中心化 Peer Mesh、跨机派单/回信、文档托管与 `axon-shim` 原生会话保活。
- **允许修改范围**：`crates/axon-mesh/**`、`crates/axon-cli/**`、`scripts/`
- **依赖前置**：M2 + M3
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/api/{server,auth}.go`、`/home/finger/code/mycode/siligod/internal/cluster/protocol.go`
- **交付物清单**：
  1. `axon-mesh`（`axum` HTTP + Unix Socket 双监听）：
     - 公开：`GET /v1/health`
     - 客户端（Bearer）：`GET /v1/peers`、`GET /v1/panes`、`POST /v1/dispatch`、`POST /v1/reply`、`POST /v1/channels`、`GET /v1/channels/{id}`、`POST /v1/channels/{id}/append`、`POST /v1/panes/{key}/read`
     - Peer（HMAC）：`GET /peer/v1/health`、`GET /peer/v1/panes`、`POST /peer/v1/dispatch`、`GET /peer/v1/channels/{id}`、`POST /peer/v1/channels/{id}/append`
     - Loopback / Unix Socket 适配器：`/internal/adapter/{register,unregister,surfaces}`（供 Nekox `local:<surface_id>` 临时 Tab 桥接）
     - 后台心跳（更新 RTT/在线/`boot_id`）、队列冲刷与 **Dispatch Watchdog 监督协程**（异常时自动回敲 `BLOCKED: [watchdog] ...` 并附 `peekCapture` 最后 20 行现场）。
  2. `axon-cli`（`clap`）：`daemon`、`shim`、`peers`、`panes`、`run <cmd>`（支持 `--session`/`--window`，在任意 shell / tmux pane 中起独立 `axon-shim` 并原地自动 `attach`）、`new`（支持 `--session`/`--window`）、`split <pane>`、`attach <target>`（在任意终端 / tmux pane 临时 raw-mode 接手，`Ctrl+]` 无损 detach）、`kill`、`dispatch`（支持 `--stall-timeout`/`--timeout`/`--idle-grace`）、`reply`、`channel create|read|append`。
  3. 端到端集成测试：单机起 **2 个模拟 peer 实例（不同端口 + 临时目录 + native shim）**，完整跑通 A↔B 派单、读托管文档、追加 Report、回信、`waiting` 门禁拦截、**Watchdog 崩溃秒报与零输出假死唤醒**、主 daemon 重启不杀 `axon-shim` 会话、断开第三节点不影响 A↔B。
  4. 提供 `scripts/dispatch-compat.sh`（存在 `axon.sock` 时优先走 `axon dispatch/reply`，否则自动回退原 `tmux-dispatch` / `remote-dispatch`）。
- **验收标准**：`cargo clippy --all-targets -- -D warnings && cargo test` 全绿；双节点 E2E 实跑通过。

---

## Phase 2 — 5 家 Agent 引擎 + SiliGo v1 & Nekox 薄客户端全量接入

### M5 — `axon-providers` 底座 + 5 家进程树打分 + `agy` / `claude` + `setup`

- **目标**：迁移统一 `AgentProvider` trait、JSONL transcript watcher、Nekox 的 5 家前台进程树打分识别引擎、Hook 安装器，以及 `agy` / `claude` 适配。
- **允许修改范围**：`crates/axon-providers/**`、`crates/axon-cli/**`（仅新增 `setup` 子命令）
- **依赖前置**：M4
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/provider/{types,detect,env,hook_fs,questions,registry,shortcuts,transcript_io}.go`、`agy/*`、`claude/*`、`internal/watcher/watcher.go`
  - Swift: `mini:/Users/finger/code/mycode/macos/Nekox/Sources/Engine/DiscoveryEngine.swift`（L48–77 签名表，L250–300 打分逻辑）
- **交付物清单**：
  - **进程树打分识别引擎**（支持 `agy`/`claude`/`codex`/`pi`/`opencode`/`shell`，穿透 `node|nodejs|bun|deno|python3?|bash|sh|<semver>` wrapper，跳过 `T` 进程，校验 TTY + `+` 前台进程组，`comm=0.95`、`args=0.92`、`depthPenalty=0.05`、`min=0.55`）。
  - `AgentProvider` trait + `Registry` + `StreamCursor` + `TranscriptWatcher`（`notify` + 兜底扫描）。
  - `agy` / `claude` 完整实现（含动态 model catalog、slash commands、`install_hook`/`uninstall_hook` 幂等无损合并）。
  - `axon setup [--provider all|agy|claude|codex|pi|opencode] [--uninstall]`。
- **验收标准**：脱敏 fixture JSONL、进程树打分边界单测、Hook 安装幂等性测试全绿。

---

### M6 — `codex` / `pi` / `opencode` 适配、`usage` 配额、后台任务与 turn diff

- **目标**：补齐其余 provider 与可观测性模块。
- **允许修改范围**：`crates/axon-providers/**`
- **依赖前置**：M5（可按 provider 拆分并行）
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/provider/{codex/*,pi/*,background_tasks.go,turn_diff.go}`、`internal/usage/*`
- **交付物清单**：`codex`、`pi` 完整 `AgentProvider` 实现、`opencode` 基础识别与状态映射、5h/7d 结构化配额解析、`background_tasks` 与 `turn_diff` 汇总。
- **验收标准**：`cargo test -p axon-providers` 全绿。

---

### M7 — SiliGo v1 全量 REST/WS + Nekox Control/Data Plane + CLI 兼容

- **目标**：同时上线 **SiliGo Protocol v1** 全量接口与 **Nekox 薄客户端 Control/Data Plane**（`/v1/topology`、生命周期运维 RPC、`/v1/ws/term` 二进制终端流），让 macOS `Nekox.app` 与 iOS `SiliGo` 共连同一后端实例。
- **允许修改范围**：`crates/axon-proto/**`、`crates/axon-dispatch/**`、`crates/axon-mesh/**`、`crates/axon-cli/**`
- **依赖前置**：M4 + M5 + M6
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/api/{handlers,ws,media}.go`、`internal/hub/{hub,runtime,media,question_answer}.go`、`internal/gitdiff/gitdiff.go`、`internal/filepreview/{filepreview,dirs}.go`、`cmd/siligod/send.go`
  - 设计契约：本文档同目录 `DESIGN.md` **§7.2 & §7.3**
- **交付物清单**：
  1. 完整 SQLite 表（`sessions`/`timeline_items`/`approvals`/`questions`/`devices`/`media`）+ `devices` 轻量跨 peer 同步。
  2. SiliGo v1 全部 REST 端点与 `/v1/ws`（`client.state`、15s/5s ping、`after_seq` 补发/resync、`host.status` / `topology.delta` / `pane.state` / `pane.layout` / `pane.exited` / `pane.read` / `pane.meta`）。
  3. **Nekox Control Plane**：`GET /v1/topology`、`POST /v1/panes/{key}/read`、`createSession`/`createWindow`、`renameSession`/`renameWindow`、`splitPane`/`closeSplitPane`/`focusPane`、`sendInterrupt`、`inspectPaneProcesses`、`killPaneTree`、`peekCapture`。
  4. **Nekox Data Plane（`/v1/ws/term` 二进制帧，支持 Unix Socket & WSS）**：`Subscribe`/`Unsubscribe`/`Pause`/`Resume`/`Resize`/`Input`/`HydrateSnapshot`/`Output`/`StreamState`；严格执行零闪屏原子水合不变量（禁止重复回放快照前旧输出）。
  5. 无状态多节点聚合（严格过滤离线主机保留 Tab 语义）与 Owner 转发；`POST /internal/{hook,send,session}` + `axon join|leave|send|rename`（将 `join`/`leave` 与终端交互接管 `attach` 明确区分）。
  6. Git Diff、切片文件预览、目录浏览/创建与 Media Range 下载。
- **验收标准**：对照 `SiliGo/PROTOCOL.md` v1 与 `DESIGN.md` §7 完成契约 E2E 测试（含二进制流 DEC 2026 水合、pause/resume 不堵其他流、跨端 `markRead` 同步、离线主机不误发 `removedPaneKeys`）。

---

### M8 — TLS 热重载、独立推送、系统服务与跨平台发布

- **目标**：达到生产级无人值守替换标准。
- **允许修改范围**：`crates/axon-mesh/**`、`crates/axon-cli/**`、`deploy/**`、`scripts/**`
- **依赖前置**：M7
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/api/tls.go`、`internal/push/*`、`internal/service/*`、`install.sh`
- **交付物清单**：
  1. `rustls` TLS 监听与零停机证书热重载。
  2. 每节点独立推送：APNs HTTP/2（含 `DeviceTokenNotForTopic` 自动清理）+ Push Relay + Bark。
  3. `axon service install|uninstall|start|stop|restart|status`（`systemd --user`、`launchd`）。
  4. `axon pair` 输出 `siligo://pair?url=...&token=...&name=...`。
  5. 跨平台构建脚本（`x86_64-unknown-linux-musl`、`aarch64-unknown-linux-musl`、`aarch64-apple-darwin`）与从 `siligod` 双跑切换手册。
- **验收标准**：TLS 热重载单测通过、推送 Mock HTTP/2 测试通过、发布二进制 < 10 MB 且空载 RSS < 10 MB。

---

## Phase 3（可选性能加速）

### M9 — QUIC over Tailscale UDP 传输层（`quinn`）

- **目标**：在不改动 12 字节二进制帧协议与上层业务的前提下，增加直连 Tailscale UDP 的可选 QUIC 传输通道（每 Tab 独立 QUIC Stream 零队头阻塞 + 0-RTT 重连），弱网/DERP 丢包下进一步提升多 Tab 并发体验。
- **允许修改范围**：`crates/axon-mesh/**`、`Cargo.toml`（可选 `quic` feature）
- **依赖前置**：M8
- **交付物清单**：
  1. 接入 `quinn` + `rustls`（加载 `tailscale cert` 证书，直连 UDP 端口如 `:7421`，不经过 `tailscale serve`）。
  2. 显式配置 `max_udp_payload_size <= 1200` 适配 WireGuard `1280` MTU；可选启用 `0x08 ZSTD_COMPRESSED` 压缩大帧。
  3. 每个 `paneKey` 映射到独立双向 QUIC Stream；认证沿用 Bearer/HMAC；提供与 WSS 完全一致的 `StreamState` 语义与无感回退指南（供 macOS `NWProtocolQUIC` 对接）。
- **验收标准**：单机回环双端 QUIC 压测（一后台流狂刷日志 + 一前台流打字低延迟零阻塞）与断流回退 WSS 验证通过。

---

## Nekox 客户端分阶段切换矩阵（供 macOS `Nekox` 团队对齐）

| 切换阶段 | 前置 `axon` 里程碑 | `Nekox` 客户端动作 | 可下线的 Swift 代码 | 兜底策略 |
| :--- | :---: | :--- | :--- | :--- |
| **Stage 1：发现与运维下沉** | M4 + M5 + M7（Control Plane） | 订阅 `/v1/topology` + `/v1/ws` 增量事件；切换新建/重命名/`⇧K` 预览与杀树/`H` 偷看/已读同步到 REST RPC | `DiscoveryEngine.swift`、`DiscoveryScripts.swift`（按主机退场） | 未装 `axon` 的远端主机保留原 SSH `DiscoveryEngine` |
| **Stage 2：终端流与分屏下沉** | M7（Data Plane `/v1/ws/term`） | `InMemoryTerminalSession` 改接 `/v1/ws/term`（本机 Unix Socket / 远端 WSS）；直接消费后端 `SplitTree` | `TmuxCCConnection.swift`、`TmuxCCParser.swift`、`TmuxLayoutParser.swift` | 连接失败或未启用 `axon` 时按主机回退 `TmuxCCSlot` |
| **Stage 3：原生 PTY 主力化** | M8 | 新建会话默认走 `NativePtyBackend`（`axon-shim`），原生直通 Kitty 图片与零闪屏快照；纯本地 `⌘T` 可按需注册 `/internal/adapter` | 旧 SSH 控制路径仅保留给用户自建未交 `axon` 管理的 `tmux` | 用户自己在 `tmux` 启动的会话保持完全隔离、不受 `axon` 干涉 |
