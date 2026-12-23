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

   [M1: Workspace 底座 + 配置 + HMAC + axon-proto 基础实现]
                 │
                 ▼
   [M1.1: 架构评审收口与共享契约冻结 (axon-proto: 绝对 PaneKey / 向量游标 / Shim 握手 / 门禁 / 帧校验)]
                 │
         ┌───────┴───────┐        <── M1.1 完成后 M2 与 M3 可完全并行派单
         ▼               ▼
   [M2: axon-mux]    [M3: axon-dispatch]
   (物理 axon-shim   (SQLite WAL 逻辑树/实例状态
    + 原子切点/租约   + (owner,epoch,seq) 事件日志
    + 进程树回收      + 通道/Outbox/Watchdog
    + 纯布局算法)     + doneRev/readThrough)
         │               │
         └───────┬───────┘
                 ▼
   [M4: axon-mesh + axon-cli (编排 M2+M3 / axon shim CLI / 3 节点 E2E 故障隔离)]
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

> **提示**：M1.1 冻结跨 crate 共享契约后可按需**串行推进 M2 → M3**，或由集成方预先将 `portable-pty`/`vt100`/`rusqlite` 锁入共同 `Cargo.toml`/`Cargo.lock` 基线后**并行派发 M2 与 M3**；M5 冻结 `AgentProvider` trait 后可将 M6 拆成并行子任务。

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

---

### M1.1 — 架构评审收口与共享契约冻结（`axon-proto`）

- **目标**：吸收 Phase 0/M1 架构深度评审结论，在并行派发 M2/M3 前将全部跨 crate 共享契约与安全校验一次性收口到 `axon-proto`，避免 M2/M3 各自补类型或返工。
- **允许修改范围**：`Cargo.toml`、`Cargo.lock`、`crates/axon-proto/**`
- **依赖前置**：M1
- **交付物清单**：
  1. `address`：禁用保留节点名 `local`/`native`；`validate_id` 增 `MAX_ID_LEN = 64` 上限防 UDS `sun_path` 溢出；拆分 CLI 相对 `PaneTarget`（带 `.resolve(local_node_id) -> PaneKey`）与线协议绝对 **`PaneKey { node_id, backend, pane_id }`**；新增不可复用 **`InstanceId`** 与双段 **`ChannelId { owner_node_id, id }`**。
  2. `config`：`NodeConfig` 新增 `allowed_workspaces: Vec<String>`；`validate()` 拒绝保留 `node_id`/`PeerEntry.id`、拒绝前后带空白的 `auth_token`，且**拒绝非 loopback `listen` 时 `auth_token` 为空**。
  3. `auth`：新增 `HEADER_NONCE`（`X-Axon-Nonce`）、`PEER_AUTH_VERSION`/`PEER_AUTH_PURPOSE_*` 常量、`sha256_hex` 与 9 字段长度前缀规范化拼接 `canonical_peer_message`；`check_bearer` 与 `pairing_uri` 对 `auth_token` 一致 `.trim()`。
  4. `v1`：拆分 SiliGo v1 `PromptDeliveryMode`（默认 `Auto`，仅 4 项 `auto|queue|cut_in|interrupt`）与 `v2::DispatchDeliveryMode`（默认 `Safe`，5 项）；补齐 `EventsResponse`（含 `resyncRequired`）与 `ResyncRequiredPayload`；时间字段统一按整秒无纳秒 RFC3339 序列化兼容 Swift `iso8601`。
  5. `v2`：线协议全部切换为绝对 `PaneKey` / `ChannelId` / `InstanceId`；`DispatchRequest` 改为调用方预分配 `dispatchId`；`DispatchStatus` 补 `PendingOwner` 与 `Unknown`；补齐 M2/M3 共享契约：`GateState`（含 `Unknown`）、`GateObservation`、`PaneLifecycleState`、`SHIM_PROTOCOL_VERSION` + `ShimHandshake`（`min/max_protocol_version`）、`ShimExitRecord`、`HostCursor`/`VectorCursor`、`ChannelAppendRequest`（带 `dispatchId`/`round`/`sectionId`）、`WatchdogPushEvent`、以及去 `callbackSocket` 的 `AdapterRegisterRequest`（带 `leaseGen` 与 `AdapterCapabilities`）。
  6. `topology`：`HostSummary` 补 `snapshotComplete`/`snapshotRev`/`logEpoch`/`latestSeq`；`TopologyResponse` 补 `cursors: VectorCursor`（无尺寸或过窄窗口允许 `paneRects: []` 降级，不拖垮全网拓扑）；`PaneSummary` 补 `instanceId`/`doneRev`/`readThrough`；`AgentProvider` 区分 `as_str()`（线协议名）与 `short()`（Nekox 短标签 `agy|cld|cdx|pi|oc|sh`）。
  7. `layout`：`SplitTree` 反序列化强制校验（拒绝重复叶、悬空焦点、超深/超叶数），新增纯函数 `compute_rects(width, height)`（按子树最小格数钳位防合法窄尺寸误报 `EmptyPane`）统一矩形派生。
  8. `term_frame`：`Subscribe` 改用绝对 `PaneKey`；强制非零客户端 `streamId`；`StreamState` 携带 ACK 元数据（`paneKey`/`instanceId`/`leaseGranted`/`leaseGen`）；严格校验每帧合法 flags、`cols/rows ∈ 1..=512`、光标边界与单一 DEC 2026 同步区间；提供 `FrameHeader` + `decode_header` 供 UDS/QUIC 流式分帧。
- **验收标准**：`cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test` 全绿；设计评审窗口复审解锁 `BLOCK`。

---

### M2 — `axon-mux`（物理 `NativePtyBackend` / `axon-shim`、原子快照与进程回收）

- **目标**：实现物理层 `Mux` trait 与纯原生 **`NativePtyBackend`**（`axon-shim` 单会话保活 + `portable-pty` + 有界 RingBuffer + `vt100` 原子切点快照 + Owner 租约仲裁 + Linux/macOS 启动时间复核进程回收 + 纯 `SplitTree` 布局计算）。**严格边界**：M2 只管物理 shim/PTY 与纯算法布局，**不管 SQLite 逻辑树（归 M3），不修改 `axon-cli`（`axon shim` 正式 CLI 归 M4，M2 内置独立测试 harness 进程实测 shim）**；绝不自动接管用户 `tmux`。
- **允许修改范围**：`crates/axon-mux/**`、`Cargo.toml`（仅 `portable-pty` / `vt100` 等 mux 依赖）
- **依赖前置**：M1.1（可与 M3 并行）
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/mux/**`、`/home/finger/code/mycode/siligod/internal/proc/**`
  - 设计契约：`DESIGN.md §2.3 & §7.3`
- **交付物清单**：
  1. 统一物理层 `Mux` trait（覆盖 spawn/attach/reconcile/kill_tree/inspect_processes/write_queue/send_bracketed_paste/send_interrupt/peek_capture/observe_gate/resize_with_lease/subscribe_stream）。
  2. **`NativePtyBackend`（`src/native/`，严格 `1 Live Pane = 1 axon-shim + 1 InstanceId`）**：
     - `axon-shim` 核心循环（独立运行，零业务逻辑，~400–600 行，带独立测试 harness）：`setsid` 隔离控制终端与 FD，**启动子进程前清理外层 `TMUX`/`TMUX_PANE`/`SILIGOD_*`** 并注入 `AXON_PANE_ID`/`AXON_INSTANCE_ID`/`AXON_SOCK`。
     - 私有目录（`0700`）与 socket（`0600`）+ 对端 UID 校验；握手使用 `axon_proto::v2::ShimHandshake` 并执行单 `control_gen` 接管淘汰旧连接；退出时落盘 `ShimExitRecord` 直至上层 ACK。
     - 守住 3 个核心不变量：① 串行循环内在安全 UTF-8/CSI 边界原子切出 `(instance_id, end_offset, screen)` 并挂接订阅者，仅放行 `offset >= end_offset` 且还原 `vt100` 终端模式；② 慢消费 `Lagged` / 环覆盖只置 `needs_rehydrate` 补快照（与主动 `Pause` 独立）；③ Owner 统一仲裁单一交互 `lease_gen`，**交互 `Input`/查询应答/`Resize` 在入队前与执行前均校验租约**，`leaseGranted=false` 或失效代次一律零字节拒绝，任何非 owner 绝不触发 `TIOCSWINSZ`。
     - 统一每 pane 串行写队列，粘贴+提交作为单个队列项执行二次门禁复核与指针净化，明确区分返回 `zero_written`（可回队）、`delivered`（已提交）与 `unknown`（粘贴后中止）。
  3. 进程树回收 `reap`（Linux `/proc/<pid>/stat` 与 macOS `sysctl`/`ps` 启动时间双端防 PID 复用）、`inspect_pane_processes` 与 `boot_id()`。
  4. 隔离测试：spawn → 真实断连重连（含高 `control_gen` 接管旧连接）→ 半 UTF-8/CSI 边界切屏与 DEC 2026 校验 → 慢消费自动重水合 → 租约尺寸仲裁 → `TMUX_PANE` 环境变量隔离 → 多 pane 满环 RSS 测量与退出归零释放。
- **验收标准**：`cargo clippy --all-targets -- -D warnings && cargo test -p axon-mux` 全绿，零残留进程。

---

### M3 — `axon-dispatch`（SQLite WAL 逻辑树、事件日志、通道/Outbox 与 Watchdog 状态机）

- **目标**：实现本地 SQLite WAL 持久化（逻辑 `Session → Window(SplitTree, revision) → pane_instances`、每 Owner 单调事件日志 `(owner, log_epoch, seq)`）、`docs/tmux-channel/` 文档托管与追加日志、幂等派单与离线 `reply_outbox`、Watchdog 持久去重状态机，以及 `doneRev`/`readThrough` 跨端已读模型。
- **允许修改范围**：`crates/axon-dispatch/**`
- **依赖前置**：M1.1（可与 M2 并行）
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/store/sqlite.go`
  - Skill: `~/.gemini/config/skills/tmux-dispatch/SKILL.md`、`tmux-reply/SKILL.md`
- **交付物清单**：
  1. `Store`（`rusqlite` bundled，WAL + 串行写连接，严禁跨 PTY/网络持事务）：
     - Phase 1 表：`events`（`(owner_node, log_epoch, seq)` 与业务状态同事务提交）、`workspace_sessions`、`windows`（含 `SplitTree` 与乐观锁 `revision`）、`pane_instances`（`creating|live|closing|exited` + `operation_id` + `exit_code`）、`channels` & `channel_sections`（以 `(channel_id, section_id)` 为主去重键，避免 SQLite `UNIQUE` 对可空 `dispatch_id`/`round` 的 `NULL != NULL` 坑）、`dispatches`（调用方预分配 `dispatch_id` 幂等落库，执行前原子提交 `queued → applying`，重启遗留 `applying` 转 `unknown`）、`reply_outbox`（发起机离线时持久化 Report + 通知意图）、`watchdog_dedup`（按 `(dispatch_id, kind)` 去重与 ACK 跟踪）、`delivery_queue`、`peers_cache`、`pane_meta`（`done_rev`/`read_through`/`pinned`/`custom_name`）。
     - 预留 M7/M8 扩展表迁移钩子（`sessions`、`timeline_items`、`approvals` 原子抢占字段、`questions`、`devices` 字段版本与墓碑、`media`、`push_dedup`）。
  2. `ChannelService`：仅允许本机授权工作区根目录下创建/登记文档（拒绝路径穿越/符号链接/非普通文件），从 SQLite 追加日志原子物化 Markdown 文件并校验 `## Report`/`## 回报` 与状态头。
  3. `DeliveryQueue` & `OutboxService`：`v2` 派单（默认 `safe`）与 `v1` prompt（默认 `auto`）分离决策；同 `dispatch_id` 幂等返回、异参拒绝；离线回信入 `reply_outbox` 返回 `pending_owner`。
  4. `Watchdog` 状态机：覆盖 5 类异常、`peer_unreachable` 先标记后对账、`(dispatch_id, kind)` 持久去重、以及发起方 `waiting`/离线时暂存 inbox 防递归。
  5. `ReadStateService`：基于 `done_rev` / `read_through` 单调合并派生 `unreadDone`，按字段版本补丁更新 `pane_meta`。
- **验收标准**：`cargo clippy --all-targets -- -D warnings && cargo test -p axon-dispatch` 全绿。

---

### M4 — `axon-mesh` + `axon-cli`（Phase 1 编排层、Shim CLI 与 3 节点 E2E）

- **目标**：串联 M2（物理 shim）与 M3（SQLite 状态机），交付**可真实跨机部署使用的 Phase 1 二进制**，跑通去中心化 Peer Mesh、跨机派单/离线回信补送、文档托管、主动 Watchdog 告警与 3 节点故障隔离。
- **允许修改范围**：`crates/axon-mesh/**`、`crates/axon-cli/**`、`scripts/`
- **依赖前置**：M2 + M3
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/api/{server,auth}.go`、`/home/finger/code/mycode/siligod/internal/cluster/protocol.go`
- **交付物清单**：
  1. `axon-mesh`（`axum` HTTP + 私有 Unix Socket 双监听，强制非回环必须带 `auth_token`）：
     - 公开：`GET /v1/health`
     - 客户端（Bearer）：`GET /v1/peers`、`GET /v1/panes`、`POST /v1/dispatch`、`POST /v1/reply`、`POST /v1/channels`、`GET /v1/channels/{owner}/{id}`、`POST /v1/channels/{owner}/{id}/append`、`POST /v1/panes/{key}/read`
     - Peer（规范化 HMAC + TTL Nonce 去重）：`GET /peer/v1/health`、`GET /peer/v1/snapshot`、`GET /peer/v1/events`、`POST /peer/v1/dispatch`、`GET /peer/v1/channels/{owner}/{id}`、`POST /peer/v1/channels/{owner}/{id}/append`、`POST /peer/v1/watchdog/alert`
     - 私有 UDS 专用双工适配器：`/internal/adapter`（`0700`/`0600` + UID 校验 + 连接代次 `leaseGen`，断联自动撤销 surface）
     - 后台心跳（更新 RTT/在线/`boot_id`）、启动 shim↔SQLite 双向对账、`reply_outbox` 重试协程与 **Dispatch Watchdog 监督协程**（目标退出即主动 Push 告警 RPC，M4 内置最小进程/输出门禁观察能力）。
  2. `axon-cli`（`clap`）：`daemon`、`shim`（正式接入 M2 `axon-shim` 入口）、`peers`、`panes`、`run <cmd>`（CLI 相对目标自动展开绝对 `PaneKey`）、`new`、`split <pane>`、`attach <target>`（`Ctrl+]` 无损 detach）、`kill`、`dispatch`（客户端预生成 `dispatchId`）、`reply`、`channel create|read|append`。
  3. **3 节点端到端集成测试**（至少 3 个隔离实例 A/B/C）：分别验证 ① 断开无关第三节点 C，A↔B 派单/读文档/回信不受影响；② 断开 Owner A 时 B 回信入 `reply_outbox` 返回 `pending_owner`，A 恢复后自动补达且不重复；③ 目标崩溃主动秒报、发起方 `waiting` 暂存 inbox、主 daemon 重启后 `axon-shim` 存活且高 `control_gen` 无损接管。
  4. 提供 `scripts/dispatch-compat.sh`（按目标格式与 `axon.sock` 智能分流，绝不把旧 `%12` 错送给 `axon`）。
- **验收标准**：`cargo clippy --all-targets -- -D warnings && cargo test` 全绿；3 节点 E2E 实跑通过。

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
  1. 完整 SQLite 表（`sessions`/`timeline_items`/`approvals` 原子抢占/`questions`/`devices` 字段版本与墓碑/`media` 带 Owner 前缀）+ `devices` 轻量跨 peer 同步。
  2. SiliGo v1 全部 REST 端点（含 `/v1/machines/{id}/tmux/**` 仅映射 `axon` 托管原生对象）与 `/v1/ws`（`client.state`、15s/5s ping、先订 live 再分页 `after_seq` 补发/`resync.required`、旧 JSON `terminal.*` 适配、以及 `host.status`/`topology.delta`/`pane.state`/`pane.layout`/`pane.exited`/`pane.read`/`pane.meta`）。
  3. **Nekox Control Plane**：`GET /v1/topology`（含向量游标 `cursors` 与 `snapshotComplete`）、`POST /v1/panes/{key}/read`（基于 `doneRev`/`readThrough`）、`createSession`/`createWindow`、`renameSession`/`renameWindow`、`splitPane`/`closeSplitPane`/`focusPane`、`sendInterrupt`、`inspectPaneProcesses`、`killPaneTree`、`peekCapture`。
  4. **Nekox Data Plane（`/v1/ws/term` 二进制帧，支持 Unix Socket & WSS）**：`Subscribe`/`Unsubscribe`/`Pause`/`Resume`/`Resize`/`Input`/`HydrateSnapshot`/`Output`/`StreamState`（含租约 ACK）；严格执行零闪屏原子切点水合与 Owner 独占尺寸权。
  5. Owner 路由聚合网关（离线或快照不完整主机保留 Tab，切换入口重 `bootstrap`）；`POST /internal/{hook,send,session}` + `axon join|leave|send|rename`（将 `join`/`leave` 与终端交互接管 `attach` 明确区分）。
  6. Git Diff、切片文件预览、目录浏览/创建与带 Owner 前缀的 Media Range 转发（远端保存失败绝不回退写网关路径）。
- **验收标准**：对照 `SiliGo/PROTOCOL.md` v1 与 `DESIGN.md` §7 完成契约 E2E 测试（含二进制流 DEC 2026 水合、pause/resume 不堵其他流、跨端 `markRead` 同步、离线主机不误发 `removedPaneKeys`）。

---

### M8 — TLS 热重载、独立推送、系统服务与跨平台发布

- **目标**：达到生产级无人值守替换标准。
- **允许修改范围**：`crates/axon-dispatch/**`（仅 `push_dedup` 迁移，如 M3 已预留则不改）、`crates/axon-mesh/**`、`crates/axon-cli/**`、`deploy/**`、`scripts/**`
- **依赖前置**：M7
- **参考路径（只读）**：
  - Go: `/home/finger/code/mycode/siligod/internal/api/tls.go`、`internal/push/*`、`internal/service/*`、`install.sh`
- **交付物清单**：
  1. `rustls` TLS 监听与零停机证书热重载。
  2. 每节点独立推送：APNs HTTP/2（含 `DeviceTokenNotForTopic` 自动清理）+ Push Relay + Bark，按 `(agentSessionId, eventKey, deviceId)` 去重并同步短 TTL 前台租约。
  3. `axon service install|uninstall|start|stop|restart|status`（Linux `systemd --user` **必须配置 `KillMode=process`**，macOS `launchd`）。
  4. `axon pair` 输出 `siligo://pair?url=...&token=...&name=...`。
  5. 跨平台构建脚本（`x86_64-unknown-linux-musl`、`aarch64-unknown-linux-musl`、`aarch64-apple-darwin`）与从 `siligod` 双跑切换手册。
- **验收标准**：TLS 热重载单测通过、推送 Mock HTTP/2 测试通过、**Linux/macOS 真实服务 `restart` 后 `axon-shim` 存活重连验收**、发布二进制 < 10 MB 且空载 daemon RSS < 10 MB（附多 pane 满环总占用基准）。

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
