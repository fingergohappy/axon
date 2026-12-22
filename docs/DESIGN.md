# axon 架构与协议设计文档

> **状态**：v2 设计草案（Phase 0 冻结，已纳入 Nekox 6 大后端下沉需求与 `NativePtyBackend` / `axon-shim` 主力架构）  
> **参考基线**：
> - `ffl:/home/finger/code/mycode/siligod`（Go 1.26.5，commit `23816e6`，共 **27,905 LOC** 生产代码）
> - `mini:/Users/finger/code/mycode/macos/Nekox`（Swift 6 / AppKit / `libghostty`，commit `21c8117`，104/104 单测全绿）
> - `mini:/Users/finger/code/mycode/ios/SiliGo/PROTOCOL.md`（SiliGo Protocol v1 契约）  
> **定位**：用 Rust 重写并去中心化升级 `siligod`，内置专为 Coding Agent 设计的原生 PTY 宿主（`axon-shim`）与低层跨机派单总线，同时作为 **SiliGo (iOS)** 与 **Nekox (macOS)** 的统一后端底座。

---

## 1. 现有 Go 版 `siligod` 审计总结（27,905 LOC）

### 1.1 现网已验证的核心资产（迁移时必须完整保留）

基于对 `/home/finger/code/mycode/siligod` 的全量盘点：

- **依赖精简**：仅 4 个直接依赖（`coder/websocket`、`fsnotify`、`sideshow/apns2`、`modernc.org/sqlite`）。
- **API 契约成熟**（`internal/api/server.go`）：
  - 公开健康探测：`GET /v1/health`
  - 客户端 REST（34 个端点）：`/v1/bootstrap`、`/v1/events`、`/v1/sessions/**`（timeline / prompt / send-now / queue / approve / answer / models / model / commands / keys / diff / file / attachments）、`/v1/media/{id}`（含 Range）、`/v1/agent/send`、`/v1/agent/session`、`/v1/devices/apns`、`/v1/machines/{machineId}/dirs`、`/v1/machines/{machineId}/tmux/**`
  - 客户端实时流：`GET /v1/ws`（含 `client.state` 前后台感知、15s/5s ping、`after_seq` 补发、按需终端流）
  - 本机 loopback HMAC 内部入口：`POST /internal/hook`、`POST /internal/send`、`POST /internal/session`
  - 集群通道：`GET /ws/node`（将被 `axon` Peer Mesh 取代）
- **SQLite WAL 持久化**（`internal/store/sqlite.go`，单连接消除 `SQLITE_BUSY`）：
  - 7 张核心表：`events`（自增 `seq`）、`sessions`、`timeline_items`、`approvals`、`questions`、`devices`、`media`
- **多路复用抽象**（`internal/mux/`）：
  - `Multiplexer` + 可选 `Capturer` / `RichTextSender` / `RawInputSender` / `TerminalSnapshotter` / `PaneResizer` / `PaneResizeRestorer` / `TmuxAdmin`
  - `tmux` 控制模式（`control.go`, 556 LOC）、完整进程树回收（`reap*.go`）、OS `boot_id` 重启检测清脏（`internal/proc/`）
- **4 家 Provider 与周边能力**（`internal/provider/`、`internal/usage/`、`internal/watcher/`）：
  - `agy` / `claude` / `codex` / `pi` 全支持（含 JSONL transcript watcher、动态 model catalog、slash commands、questions、background tasks、5h/7d 配额解析、per-turn diff）
- **周边与运维**：
  - Git diff（`internal/gitdiff`）、切片文件预览与目录浏览（`internal/filepreview`）、媒体收发（`internal/hub/media.go`）、TLS 证书热加载（`internal/api/tls.go`）、APNs HTTP/2 + Push Relay + Bark + `DeviceTokenNotForTopic` 清理（`internal/push/`）、`systemd`/`launchd` 托管（`internal/service/`）、`siligo://pair` QR URI。

### 1.2 现有架构的三大痛点（`axon` 要根治的问题）

1. **Hub-and-Spoke 强单点依赖**：`worker` 只能连向唯一的 `Hub`（`/ws/node`）；一旦 `Hub` 所在主机关机/重启，全网监控、推送、跨机控制全部瘫痪，节点之间也无法直连。
2. **核心状态机过重且紧耦合**：`internal/hub/hub.go`（2,356 LOC）与 `internal/hub/runtime.go`（2,976 LOC）合计超过 5,300 行，把 Hub 编排、远程 RPC 转发、本地会话状态、终端流和审批回答揉在了一起。
3. **强制套壳人类终端复用器 & 缺乏一等公民派单总线**：
   - `tmux` / `rmux` 是为人类分屏/状态栏/快捷键设计的，导致双层 VT 模拟、`tmux -C` 八进制转义、查询应答误伤 `Esc`、`copy-mode`、paste-buffer 污染、以及 `rmux` 0.11 的 300–400MB 内存滞留（`#276`）和 Linux `pane_current_command` 报空（`#277`）。
   - `Nekox.app` 客户端不得不在 Swift 里重复维护 1500ms SSH 轮询、`ps` 进程树识别、`TmuxCCConnection` 和 `TmuxLayoutParser`。
   - 现有 `tmux-dispatch` / `remote-dispatch` 只能靠外部 Shell 拼 `load-buffer → paste-buffer` + 写死 `sleep` + 双向免密 SSH + 远端 `ssh cat >>` 写文档。

---

## 2. `axon` 核心架构原则

### 2.1 Owner-Authoritative 去中心化（无 Raft / 无共识协议）

- **每台机器运行完全相同的 `axon daemon`**，取消 `hub` 与 `node` 角色区分。
- **真相源铁律**：哪个节点承载了某台机器的会话 / 某条发起的 channel 文档，哪个节点就是它的**唯一权威写入者（Owner）**。
- **无脑裂、无选举**：节点间只交换元数据快照、健康状态（含 `boot_id`）和定向 RPC，不做多主状态复制。
- **故障隔离**：任意节点离线（如 `mini` 或 `ffl` 关机），其余在线节点之间的派单、回信、文档托管、会话监控与推送 **100% 正常运行**。

### 2.2 三平面分层 + 可选本地适配器

```text
┌──────────────────────────────────────────────────────────────────────┐
│ Client Plane (SiliGo v1 /v1/* + /v1/ws + Nekox /v1/topology,/ws/term)│
│  任意在线节点作为无状态聚合网关：并行汇总在线 peers + 按 owner 转发请求 │
├──────────────────────────────────────────────────────────────────────┤
│ Dispatch & Channel Plane (/v1/dispatch, /v1/channels/*)              │
│  保留 docs/tmux-channel/ 协议；发起节点托管文档；目标节点状态感知投递   │
├──────────────────────────────────────────────────────────────────────┤
│ Peer Mesh Plane (/peer/v1/*)                                         │
│  Tailscale HTTP/WS + HMAC 互认 · 心跳 & boot_id · 定向转发 · 聚合快照  │
├──────────────────────────────────────────────────────────────────────┤
│ Local Execution & State                                              │
│  axon-mux (NativePtyBackend / axon-shim；不自动接管用户 tmux)         │
│  axon-providers (agy / claude / codex / pi / opencode + 进程树打分)  │
│  SQLite WAL (事件/会话/channel/dispatch/device token/unreadDone/pin) │
│  Unix Socket /internal/adapter (可选：Nekox.app 本地 ⌘T Tab 桥接)    │
└──────────────────────────────────────────────────────────────────────┘
```

#### 平面 A：Peer Mesh 平面（`/peer/v1/*`）
- 节点清单来自共享的 `~/.config/axon/peers.toml`（Tailscale DNS/IP + 端口 + `cluster_secret` HMAC）。
- **心跳与 `boot_id`**：节点周期性探测（默认 15s）并缓存各 peer 的在线状态、RTT、OS `boot_id`、版本号；发现远端 `boot_id` 变化时自动清理对应陈旧会话缓存。
- **Owner 路由**：`GET /v1/bootstrap` 与 `GET /v1/topology` 并行聚合所有在线 peer（单节点超时快返，绝不被离线机器拖慢）；写操作根据 `hostId` / `sessionId` / `channelId` 的 Owner 字段直接定向转发。
- **命名与引用兼容**：延续 `siligod` 的 `SanitizeNodeName` 规范（小写 `[a-z0-9_-]`，最长 24 字符）。

#### 平面 B：Dispatch & Channel 总线平面（`/v1/dispatch`、`/v1/channels/*`）
保留 `docs/tmux-channel/` 已经证明极好用的**文档契约**（文档即消息、append-only、`## Task` / `## Report` / `## Follow-up` 标题校验、`DONE:` / `BLOCKED:` / `QUESTION:` 单行状态头），只将**传输与投递层**彻底下沉：

1. **发起节点托管权威文档**：
   - `POST /v1/channels` 创建（或登记已有本地 `docs/tmux-channel/*.md`）channel 文档，返回全局唯一 `channelId`（格式：`<ownerNode>/<slug-or-uuid>`）。
   - `GET /peer/v1/channels/{id}` 读取全文；`POST /peer/v1/channels/{id}/append` 追加 `## Report` / `## Follow-up`（强制校验标题规范，服务端同步落盘到发起机 `docs/tmux-channel/*.md` 并记录 SQLite）。
   - 远端 Agent 通过本地 CLI `axon channel read` / `axon reply` 操作，**零 SSH、零转义坑、单副本不漂移**。
2. **目标节点底层注入与防误触门禁**：
   - **安全门禁（投递前必检）**：
     - 校验目标会话/pane 存活且不等于发送方自身（防自发自收）。
     - 读取 Hook 状态（原生 hook 状态机）：是否处于 `waiting`（权限确认框或 `Enter to select` 交互菜单）。
     - 投递决策 `deliveryMode`：`safe`（默认，`waiting` 拒绝敲 Enter 返回 `blocked`）/ `auto` / `queue` / `cut_in` / `interrupt`。
   - **底层注入**：直接向 `axon-shim` 持有的 PTY `master_fd` 写入 bracketed paste（`\x1b[200~<pointer>\x1b[201~`）+ 延迟 `\r`，**无 997 字节限制、无 `copy-mode`、零 paste-buffer 污染**。
   - **回执**：返回真实状态（`delivered` / `queued` / `blocked_waiting` / `pane_not_found` / `peer_offline`）+ `dispatchId` + 目标状态快照。
3. **无双向 SSH 依赖的对称回信**：
   - `axon reply <target> <channelId|doc_path> "DONE: ..."` 先校验文档末尾是否为 `## Report` / `## 回报`，再经目标节点 Peer API 直投回发起方，无需 `--reply-host`。
4. **Dispatch Watchdog（防卡死傻等监督器）**：
   - 发起方依然 **0 轮询、0 token 浪费**；由两端常驻 `axon` 联合监测 5 类异常并自动回敲 `BLOCKED: [watchdog] ...`（附带 `peekCapture` 最后 20 行现场）：
     1. **进程崩溃 / OOM / 退回裸 shell**：`axon-shim` 毫秒级上报退出码（或进程识别退回 `shell`）→ 立即唤醒发起方。
     2. **干完忘调 `reply`**：状态由 `running` 回到 `idle` 超过宽限期（默认 `--idle-grace 30` 秒）且 channel 文档末尾仍无 `## Report` → 自动唤醒发起方 `BLOCKED: [watchdog] target idle without report`（可选先发轻量催办）。
     3. **卡在权限确认框 / 提问弹窗**：停留 `waiting` 超过阈值（默认 3 分钟）→ 推送 SiliGo iOS / Nekox 提醒人工确认，并通知发起方正在等待审批。
     4. **API 假死 / 死循环无响应**：PTY 零字节输出且 transcript 零写入超过 `--stall-timeout`（默认 5 分钟），或超过总时长 `--timeout` → 自动唤醒并附最后 20 行现场。
     5. **远端离线 / 重启**：发起方本机 `axon` 通过 Peer 心跳超时或 `boot_id` 变更直接判定并唤醒发起方（不依赖已挂掉的对端）。
   - **防误报与去重铁律**：只要 PTY 或 transcript 仍有活动即持续续期，不误报慢思考任务；每条 `dispatch_id` 同一异常状态严格只唤醒一次（`watchdog_notified_state` 落库），绝不触发互叫死循环。

#### 平面 C：SiliGo v1 兼容客户端平面（`/v1/*` + `/v1/ws`）
- 严格遵守 `SiliGo/PROTOCOL.md` v1：
  - 所有 JSON 字段严格 `camelCase`，空数组返回 `[]`（不得为 `null` 或省略）。
  - 所有 Swift `Codable` 非可选字段始终显式输出。
  - 保留 `siligo://pair?url=...&token=...&name=...` 配对 URI。
- **多入口 failover**：客户端可配置 2–3 个在线 peer 地址作为入口；当前入口宕机时自动切到另一在线节点。
- **独立推送**：`devices`（APNs token 与偏好）通过 Peer 轻量同步至各在线节点；每个节点配置同一套 APNs `.p8` / Push Relay / Bark 凭据，**谁的会话触发 `waiting` / `done`，谁直接推送**，并自动清理 `DeviceTokenNotForTopic` 失效 token。

#### 可选适配器：Nekox 本地原生 Tab 桥接（`/internal/adapter` over Unix Socket）
- 后台 `axon daemon` 无法直接持有 `Nekox.app` 进程里 `⌘T` 纯本地临时 Tab（不经 `axon-shim`）的私有 PTY master fd。
- `Nekox.app` 启动后连接本机 Unix Socket，注册回调与当前存活的 `local:<surface_id>` 列表；GUI 退出自动注销，不影响无头集群运行。

### 2.3 `axon-mux` 纯原生架构（`NativePtyBackend` / `axon-shim`，与用户 `tmux` 完全隔离）

**产品边界决策（已拍板）**：`axon` **只管理自己拉起的 `axon-shim` 原生会话，绝不自动发现、不接管、不干涉用户在 `tmux` 里启动的任何会话**。`Mux` trait 保持干净可扩展（未来若需要 opt-in 兼容后端再以独立插件引入），但 Phase 1–2 不实现 `TmuxBackend`。

- **两大日常入口（零嵌套 `tmux` 冲突）**：
  - `axon run <cmd>`：在任意 shell 或 `tmux` 窗格内启动独立保活的 `axon-shim` 并自动 raw-mode `attach`；关窗格或按 `Ctrl+]` 后 Agent 继续存活。
  - `axon attach <target>`：在任意终端 / SSH / `tmux` 窗格里临时接手查看/操作任意 `axon` 会话，按 `Ctrl+]` 无损退出。
- **不在 `tmux` 里热迁移老进程**：用户自己在 `tmux` 里启动的既有会话保持原样留在 `tmux` 中，与 `axon` 完全隔离。

#### 逻辑层级与物理保活解耦：`Host → Session → Window → Pane`

为了在 macOS `Nekox.app` 与日常命令行中保持与 `tmux` 完全一致的组织心智，同时不让 `axon-shim` 变重，采用**逻辑树与物理 PTY 解耦**设计：

- **`Host`**：一台运行 `axon daemon` 的机器。
- **`Session`**：逻辑工作区/项目分组（对应 `Nekox` 侧边栏分组树与 `N` 新建 Session / `r` 重命名）。
- **`Window`**：逻辑标签页容器，持有一棵原生 `SplitTree`（对应 `Nekox` 顶栏 Tab 与 `n` 新建 Window / `⌘D` `⌘⇧D` 分屏）。
- **`Pane`**：原子执行单元，**严格 `1 Pane = 1 axon-shim + 1 PTY`**。

`Session` 与 `Window`（含 `SplitTree`）全部以轻量元数据持久化在 `axon daemon` 的 SQLite 中；`axon-shim` 始终只管自己那一个 PTY（保持 ~400–600 行零业务逻辑）。额外红利：以后甚至可以零成本把一个活着的 `Pane` 挪到另一个 `Window` 或 `Session` 下（只改 SQLite 父引用，进程纹丝不动）。

1. **`NativePtyBackend`（唯一主力后端）**：
   - 采用工业界成熟的 **`axon-shim` 单会话保活模式**（类似 `containerd-shim` / `shpool`）：
     - 每个会话对应一个极薄（零业务逻辑、极少变更）的 `axon-shim` 子进程，独自持有 POSIX PTY / Windows ConPTY（`portable-pty`）的 `master_fd`。
     - **主 `axon daemon` 升级、重启甚至崩溃拉起，所有正在工作的 Agent 毫秒级无感重连，绝不死亡。**
     - 内部维护**有界环形字节缓冲**（如上限 2–4 MB，会话退出立即归零释放，彻底杜绝外部复用器 300–400 MB 内存滞留）+ **轻量无头 `vt100` 屏幕快照**（仅几十 KB，随时产出干净普通屏/备选屏原子水合帧与 `peekCapture` 纯文本尾部）。
     - **原生优势**：直接掌握 `spawn` 的 PID、进程组（`killpg` 干净回收）、退出码、CWD、注入 `AXON_SESSION_ID`/`AXON_SOCK`；**原生直通 Kitty 图片与全部现代终端序列**；零八进制/hex 转义损耗。
     - **三个关键实现不变量（~400–600 行纯 Rust，零业务逻辑）**：
       1. **重连首屏模式还原**：从 `vt100` 导出 DEC 2026 原子帧与光标位置时，同时还原终端模式（alternate screen、bracketed paste、mouse tracking、application cursor）。
       2. **慢客户端背压防卡死**：采用有界 `broadcast` 通道；订阅者出现 `Lagged` 时绝不阻塞 PTY 读循环，而是向该客户端补发一帧最新 `HydrateSnapshot` 追平。
       3. **多客户端尺寸仲裁**：仅显式携带 `isOwner=true`（或当前活跃交互 owner）的客户端允许触发 `TIOCSWINSZ`，后台预览与手机观看端绝不抢占 PTY 尺寸。
     - **为何不直接修改 `tmux` C 源码**：小改（如改 `%output` 为二进制）仍甩不掉 `tmux` 内部的 `PTY → input_parse() → VT 状态机 → 再合成` 双层 VT 模拟及查询应答拦截；且会背上长期维护私有 C fork、每台机器手动编译分发自定义 `tmux` 的运维债。
2. **为什么不实现 `TmuxBackend` / 不耦合 `rmux-sdk 0.11.x`**：
   - 砍掉 `tmux -C`、DCS Kitty 解包、`TerminalQueryResponseFilter`、`TmuxLayoutParser`、`copy-mode` 门禁后，M2 复杂度骤降，彻底远离双层 VT 模拟与独立 `Esc` 被吞等历史坑。
   - 同样不强耦合 `rmux-sdk 0.11.x`（规避 `#276` 300–400MB 内存滞留、`#277` Linux `pane_current_command` 报空、`#272` 背压及 wire version 漂移）。
   - `Mux` trait 保留清晰抽象；若未来有外部需求要接管 `tmux`，可作为独立 opt-in 插件挂载而不影响主力代码。

---

## 3. Cargo Workspace 依赖 DAG 与技术栈

### 3.1 Crate 依赖关系（严格无环）

```text
axon-proto
   ▲
   ├── axon-mux        (NativePtyBackend/axon-shim + 原生 SplitTree + killpg + boot_id)
   ├── axon-providers  (5-provider 进程树打分 + transcript watcher + usage + setup)
   └── axon-dispatch   (SQLite WAL + 文档协议 + 投递队列 + unreadDone/pin/customName)
            ▲
            └── axon-mesh  (Peer Mesh + Nekox Control/Data Plane + SiliGo v1 REST/WS + TLS + Push)
                     ▲
                     └── axon-cli  (唯一二进制 `axon`：含 daemon / shim / 全部子命令)
```

### 3.2 拟引入的 Rust 核心依赖

| 用途 | 推荐 Crate | 说明 |
| :--- | :--- | :--- |
| 异步运行时 | `tokio` | `rt-multi-thread`, `net`, `process`, `io-util`, `sync`, `time`, `signal`, `fs` |
| 原生 PTY | `portable-pty` | 跨平台 POSIX `openpty` + Windows ConPTY（支撑 `axon-shim`） |
| 轻量无头 VT 快照 | `vt100` | 在 `axon-shim` / `axon-mux` 内维护数十 KB 单屏网格与备选屏快照 |
| HTTP / WS 服务 | `axum`（`ws`）+ `tower-http` | 轻量、与 `tokio` 原生契合，支持 REST + WebSocket (JSON/Binary) + Range |
| TLS 热重载 | `tokio-rustls` + `rustls` + `rustls-pemfile` | 纯 Rust TLS，无 OpenSSL 系统依赖，利于 musl 静态编译 |
| HTTP 客户端 | `reqwest`（`rustls-tls`, `json`） | Peer 间调用、APNs HTTP/2、Push Relay / Bark |
| 序列化 & 配置 | `serde`, `serde_json`, `toml` | 严格 `#[serde(rename_all = "camelCase")]` 契约 |
| 本地存储 | `rusqlite`（`bundled`） | 单连接/串行写线程 WAL，零外部 SQLite 库依赖 |
| 文件监听 | `notify` | 跨平台 JSONL transcript watcher & TLS 证书变更监听 |
| 鉴权加密 | `hmac`, `sha2`, `subtle`, `hex`, `base64` | 常量时间 Bearer / HMAC-SHA256 校验 |
| CLI & 日志 | `clap`（`derive`）, `tracing`, `tracing-subscriber` | 子命令参数解析与结构化日志 |
| 标识与时间 | `uuid`, `time`（或 `chrono`） | RFC 3339 UTC 时间与 ID 生成 |
| 错误处理 | `thiserror`, `anyhow` | lib crate 用 `thiserror`，bin crate 用 `anyhow` |

---

## 4. 配置、寻址与安全模型

### 4.1 配置文件

默认目录：`~/.config/axon/`

```toml
# ~/.config/axon/config.toml
node_id = "ffl"                      # 默认 hostname 规范化
listen = "127.0.0.1:7420"            # 默认端口避开 siligod 的 7392，便于双跑切换
unix_socket = "~/.local/state/axon/axon.sock"
db_path = "~/.local/state/axon/axon.db"
auth_token = "..."                   # Client Bearer Token
cluster_secret = "..."               # Peer Mesh HMAC 共享密钥
hook_secret = "..."                  # Loopback /internal/hook & /internal/adapter HMAC
# 注：axon 仅管理自身 axon-shim 原生会话，不自动发现或接管用户自有 tmux 会话
tls_cert = ""                        # 可选：启用原生 HTTPS/WSS + 热重载
tls_key = ""
public_url = ""                      # 可选：用于 siligo://pair 二维码
question_answer_mode = "native"      # native | escape
```

```toml
# ~/.config/axon/peers.toml（集群对等节点表，所有机器可同步同一份）
[[peers]]
id = "ffl"
url = "http://100.x.x.x:7420"

[[peers]]
id = "mini"
url = "http://100.y.y.y:7420"

[[peers]]
id = "mbp"
url = "http://100.z.z.z:7420"
```

### 4.2 统一寻址语法

| 格式 | 含义 | 示例 |
| :--- | :--- | :--- |
| `<id>` / `native:<id>` | 本机 `axon-shim` 原生会话 | `s-01hf...`、`native:s-01hf...` |
| `<node>:<id>` / `<node>:native:<id>` | 指定节点 `axon-shim` 原生会话 | `ffl:s-01hf...`、`mini:native:auth` |
| `local:<surface_id>` / `<node>:local:<surface_id>` | Nekox 纯本地 `⌘T` Tab（经 adapter） | `local:8f1c...` |

### 4.3 四类鉴权边界

| 路由范围 | 鉴权方式 | 说明 |
| :--- | :--- | :--- |
| `GET /v1/health` | 公开 | 连通性与 RTT 探测，不泄露会话数据 |
| `/v1/*`（含 `/v1/ws`、`/v1/ws/term`、`/v1/topology`、`/v1/dispatch`、`/v1/channels/*`） | `Authorization: Bearer <auth_token>` | 常量时间比对（`/v1/media/{id}` 与 WS 兼容 `?token=` 兜底） |
| `/peer/v1/*` | Peer HMAC-SHA256 | Header：`X-Axon-Node-ID`、`X-Axon-Timestamp`、`X-Axon-Signature: sha256=<hex>`，±5 分钟防重放 |
| `/internal/hook`、`/internal/send`、`/internal/session`、`/internal/adapter` | 仅限 Loopback / Unix Socket + HMAC | 签名原文带时间戳防重放 |

---

## 5. Go `siligod` → Rust `axon` 模块迁移对照表

| 原 Go 包（`ffl:/home/finger/code/mycode/siligod`） | 目标 Rust Crate | 重构要点 |
| :--- | :--- | :--- |
| `internal/protocol` | `axon-proto` | 严格 `camelCase` + 非空字段单测锁定 + Nekox 类型 |
| `internal/config` | `axon-proto` / `axon-mesh` | `config.toml` + `peers.toml`（兼容 env 兜底） |
| `internal/mux` + `internal/mux/tmux` | `axon-mux` | 重构为纯原生 `NativePtyBackend` (`axon-shim`)；不自动接管用户 `tmux` |
| `internal/proc` | `axon-mux` | 进程树快照、PID 复用防护、Linux/macOS `boot_id` |
| `internal/provider/*` + `internal/watcher` + `internal/usage` | `axon-providers` | 统一 `AgentProvider` trait，并入 `opencode` 与进程树打分 |
| `internal/store` | `axon-dispatch`（WAL 核心） | 原 7 表外新增 `workspace_sessions`、`windows`（含 `SplitTree`）、`channels`、`dispatches`（含 Watchdog 字段）、`delivery_queue`、`peers_cache`、`pane_meta`（`unreadDone`/`pin`/`customName`） |
| *(新增)* | `axon-dispatch` | 通道文档托管/校验、状态感知投递队列、回执 |
| `internal/cluster` + `internal/hub/{hub,runtime}.go` | `axon-mesh` | 废除 Hub/Node 拆分，改为 Owner-Authoritative Peer Mesh |
| `internal/api` + `internal/gitdiff` + `internal/filepreview` + `internal/hub/media.go` | `axon-mesh` | `axum` REST + `/v1/ws` + `/v1/ws/term` 二进制终端流 + Range |
| `internal/push` | `axon-mesh` | 每节点独立 APNs HTTP/2 + Relay + Bark |
| `internal/service` + `cmd/siligod/*` | `axon-cli` | 合并 daemon + shim + run/new/split/attach/kill + dispatch/reply/channel + join/leave/send/rename/setup/service |

---

## 6. 构建、交叉编译与平滑切换策略

1. **构建与目标平台**：
   - 开发机（`ffl`）：`cargo test` / `cargo clippy --all-targets -- -D warnings`
   - 发布产物：`x86_64-unknown-linux-musl`、`aarch64-unknown-linux-musl`、`aarch64-apple-darwin`（建议通过 `cargo-zigbuild` 出全平台包）
2. **双跑零中断切换**：
   - `axon` 默认监听 `:7420`（独立于 `siligod` 的 `:7392`）与独立目录 `~/.config/axon/`、`~/.local/state/axon/`。
   - 不改动现网运行中的用户 `tmux` 会话与 `~/.config/nekox/config.toml`。
   - `dispatch.sh` / `reply.sh` 兼容垫片优先探测本机 `axon.sock`，无则无缝回退原脚本。

---

## 7. Nekox 薄客户端下沉设计（模块映射 + 协议草案）

> 目标：让 `macos/Nekox` 瘦身为**纯 UI + `libghostty` Metal 渲染薄客户端**，与 `SiliGo (iOS)` 共享同一 `axon` 后端底座。对照基线：`mini:/Users/finger/code/mycode/macos/Nekox`（commit `21c8117`）。

### 7.1 模块映射表（Nekox Swift → `axon` Rust）

| 模块 | Nekox 现有 Swift 文件 | 下沉目标 Crate / 模块 | 关键设计要点 |
| :--- | :--- | :--- | :--- |
| **A. 多机拓扑发现 & 推送** | `Sources/Engine/DiscoveryScripts.swift`<br/>`Sources/Engine/DiscoveryEngine.swift`<br/>`Sources/Core/Models.swift` | `axon-mux`（发现）<br/>`axon-proto`（模型）<br/>`axon-mesh`（事件流） | 统一 `Host → Session → Window → Pane`；以 `seq`/`after_seq` 增量事件替代 1500ms SSH 轮询；严格区分 **`host.online == false`（客户端保留 Tab）** 与 **`host.online == true` 且 `pane` 消失（自动关闭死 Tab）** |
| **B. Agent 识别 & 状态机** | `Sources/Engine/DiscoveryEngine.swift`（L48–77 签名表，L250–300 打分）<br/>`Sources/Core/Models.swift`（`AgentProvider`/`AgentState`/`AgentItem`） | `axon-providers`（识别）<br/>`axon-dispatch`（状态与已读持久化） | 5 家签名：`agy`/`claude`/`codex`/`pi`/`opencode` + `shell`；穿透 wrapper（`node\|nodejs\|bun\|deno\|python3?\|bash\|sh\|\d+\.\d+\.\d+(?:[-+.\w]*)?`）；跳过 `T` 进程；仅匹配同 TTY 且前台进程组（`+`）；打分 `comm=0.95`、`args=0.92`、`depthPenalty=0.05`、`min=0.55`；状态优先级 **`waiting(0) > running(1) > done(2) > idle(3)`**；维护跨端共享 **`unreadDone` / `markRead(paneKey)`** |
| **C. 终端字节流 & 零闪屏水合** | `Sources/Engine/TmuxCCConnection.swift`<br/>`Sources/Engine/TmuxCCParser.swift`<br/>`Sources/Engine/TmuxCCSlot.swift` | `axon-mux`（`NativePtyBackend`）<br/>`axon-mesh`（`/v1/ws/term`） | 原始 PTY 字节流直喂 `libghostty` `InMemoryTerminalSession`，**原生透传 Kitty 图片与独立 `Esc(0x1B)`（彻底无需八进制解转义、DCS 解包或查询应答过滤）**；DEC 2026（`\x1b[?2026h`…`\x1b[?2026l`）原子快照（区分普通屏与备选屏 `\x1b[?1049h` + 光标 X/Y/显隐 + `vt100` 终端模式还原）；**严禁重放快照前旧输出**；仅 `isOwner=true` 触发 `TIOCSWINSZ` |
| **D. 多屏布局树 & 尺寸同步** | `Sources/Engine/TmuxLayoutParser.swift`<br/>`Sources/Core/SplitTree.swift` | `axon-mux::layout`<br/>`axon-proto::layout` | 后端原生维护并推送结构化 `SplitTree`：`leaf(paneId)` / `split(axis: horizontal\|vertical, ratio, first, second)` + `paneRects` + `activePaneId` + `windowWidth`/`windowHeight`（不再解析 tmux layout 串）；主 pane 关闭退回单屏时明确给出唯一存活 `paneId`，方便客户端保留存活 surface |
| **E. 生命周期 & 运维操作** | `Sources/Engine/DiscoveryScripts.swift`<br/>`Sources/Engine/DiscoveryEngine.swift`（L486–600） | `axon-mux`（执行）<br/>`axon-mesh`（REST RPC） | 覆盖 `createSession` / `createWindow`（对接 `⇧A` 预设）/ `renameSession` / `renameWindow` / `sendInterrupt` / `inspectPaneProcesses`（`⇧K` 预览）/ `killPaneTree`（严格校验 ID 防注入）/ `peekCapture`（`H` 偷看浮层）；外链元信息带 `source: localNative \| remote`，客户端仍强校验 `http`/`https`/`mailto` 白名单 |
| **F. 传输 & 双端同步** | `Sources/Engine/ShellRunner.swift`<br/>`Sources/Features/SiliGo/*` | `axon-mesh` | 本机 Unix Domain Socket（零 TCP 开销），远端 Tailscale HTTPS/WSS 或 SSH 转发；Nekox 与 SiliGo iOS 共连同一节点，双向同步拓扑、自定义命名、置顶、`unreadDone` 与审批/队列 |

### 7.2 Control Plane 接口草案（向后兼容 `SiliGo Protocol v1`）

在保留现有 `SiliGo Protocol v1` 全部端点不变的基础上，新增面向 Nekox 与统一后端的扩展端点（全部 `camelCase` JSON，空数组返回 `[]`）：

#### 拓扑、事件与跨端状态
- `GET /v1/topology`：返回 `{ latestSeq, hosts: [HostSummary], sessions: [SessionSummary], windows: [WindowSummary], panes: [PaneSummary] }`。
  - `HostSummary`: `id`, `label`, `os`, `online`, `rttMs`, `error`, `bootId`, `updatedAt`
  - `PaneSummary`: `key`（规范 `<hostId>:<paneId>`）, `backend`（`native | local`，区分 `axon-shim` 原生会话与 Nekox `/internal/adapter` 本地临时 Tab）, `paneId`, `session`, `windowId`, `windowIndex`, `windowName`, `paneIndex`, `windowPaneCount`, `panePid`, `paneTty`, `fgCommand`, `cwd`, `title`, `provider`, `state`（`waiting|running|done|idle`）, `unreadDone`, `hookMsg`, `displayName`, `dirName`, `summary`, `ctxPct`, `modelId`, `modelLabel`, `quotaText`, `quotaPct`, `pinned`, `attached`
- `GET /v1/events?after_seq=<seq>`：增量事件补拉；若 `after_seq > latestSeq` 或超出保留窗口则返回 `{ resync: true, latestSeq }`。
- `/v1/ws` 新增事件类型（兼容忽略未知类型的旧版 iOS 客户端）：
  - `host.status`（`online`, `rttMs`, `error`, `bootId`）
  - `topology.delta`（`upsertedPanes`, `removedPaneKeys`, `reason: "pane_closed" | "host_rebooted"`；**绝不对离线主机下发 `removedPaneKeys`**）
  - `pane.state`（`paneKey`, `provider`, `state`, `unreadDone`, `hookMsg`, `updatedAt`）
  - `pane.layout`（`hostId`, `windowId`, `splitTree`, `paneRects`, `activePaneId`, `windowWidth`, `windowHeight`）
  - `pane.exited`（`paneKey`, `exitCode`, `reason`）
  - `pane.read`（`paneKey`, `unreadDone: false`, `readAt`）
  - `pane.meta`（`paneKey`, `displayName`, `pinned`, `windowName`, `session`）
- `POST /v1/panes/{key}/read`：标记已读（跨端广播 `pane.read`）。

#### 生命周期与运维 RPC
| 接口 | 入参要点 | 说明 |
| :--- | :--- | :--- |
| `POST /v1/machines/{hostId}/sessions` | `{ name, command?, cwd?, windowName? }` | 创建 `NativePtyBackend`（`axon-shim`）原生会话 |
| `POST /v1/machines/{hostId}/sessions/{sessionId}/windows` | `{ name?, command?, cwd? }` | 对接 `⇧A` Agent 预设启动器 |
| `PATCH /v1/machines/{hostId}/sessions/{sessionId}` | `{ name }` | 重命名 Session（同步 Nekox + SiliGo） |
| `PATCH /v1/panes/{key}` | `{ windowName?, displayName?, pinned? }` | 重命名 Window / 自定义名 / 置顶（同步双端） |
| `POST /v1/panes/{key}/split` | `{ axis: "horizontal"\|"vertical", command?, cwd? }` | 在所属 Window 的原生 `SplitTree` 中创建新 `axon-shim` 分屏 Pane |
| `DELETE /v1/panes/{key}/split` | — | 关闭当前分屏 pane |
| `POST /v1/panes/{key}/focus` | — | 切换窗口内聚焦 pane |
| `POST /v1/panes/{key}/interrupt` | `{ kind: "esc"\|"ctrl_c" }` | 发送中断信号 |
| `GET /v1/panes/{key}/processes` | — | 返回 `{ panePid, paneTty, processes: [{ pid, ppid, stat, comm, args }] }` 供 `⇧K` 预览 |
| `DELETE /v1/panes/{key}` | `{ killTree: true }` | 严格校验 ID 格式后安全回收整个进程树并关闭 pane |
| `GET /v1/panes/{key}/peek?lines=40&ansi=1` | — | 轻量抓屏尾部，供 `H` 偷看浮层（无需分配 `libghostty` surface） |

### 7.3 Data Plane 二进制终端流帧格式（Unix Socket / WS Binary `/v1/ws/term`）

为彻底消灭 `tmux -C` 八进制转义与 JSON Base64 膨胀，数据面采用紧凑网络字节序二进制信封（大端 **Big-Endian**）：

```text
 0       1           2           4           8          12
┌───────┬───────────┬───────────┬───────────┬───────────┬──────────────────┐
│ ver=1 │ frameType │   flags   │ streamId  │ payloadLen│ payload bytes... │
│  u8   │    u8     │    u16    │    u32    │    u32    │    [u8; len]     │
└───────┴───────────┴───────────┴───────────┴───────────┴──────────────────┘
```

#### Client → Server 帧
| `frameType` | 名称 | Payload | 说明 |
| :---: | :--- | :--- | :--- |
| `0x01` | `Subscribe` | JSON `{ paneKey, cols, rows, isOwner }` | 订阅某个 pane；后端分配/复用 `streamId` |
| `0x02` | `Unsubscribe` | 空 | 取消订阅（不杀远端进程） |
| `0x03` | `Pause` | 空 | 后台隐藏 Tab 暂停下行推送，节省流量与解码开销 |
| `0x04` | `Resume` | 空 | 切回前台恢复推送（必要时下发最新 `HydrateSnapshot`） |
| `0x05` | `Resize` | `cols(u16) \| rows(u16)` | 通知后端防抖调整 PTY / 窗口尺寸 |
| `0x06` | `Input` | 原始按键 UTF-8 / VT 字节 | 原始透明直写 `axon-shim` 的 PTY `master_fd`（含独立 `Esc`，无需过滤） |

#### Server → Client 帧
| `frameType` | 名称 | Payload | 说明 |
| :---: | :--- | :--- | :--- |
| `0x10` | `HydrateSnapshot` | `cursorX(u16) \| cursorY(u16) \| cols(u16) \| rows(u16) \| rawBytes` | `flags`: `0x01 SYNC_FRAME`、`0x02 ALT_SCREEN`、`0x04 CURSOR_VISIBLE`、`0x08 ZSTD_COMPRESSED`（预留压缩位）；`rawBytes` 必以 `\x1b[?2026h`…`\x1b[?2026l` 原子包裹 |
| `0x11` | `Output` | 原始终端字节（原生透传 Kitty 图片等全部序列） | 直接喂给 `libghostty` `InMemoryTerminalSession.receive` |
| `0x12` | `StreamState` | JSON `{ state: "connected"\|"reconnecting"\|"exited", reason? }` | 明确区分瞬断重连与会话真退出 |
| `0x13` | `Error` | JSON `{ code, message }` | 单流错误（如 `pane_not_found`），不打断同连接其他流 |

#### 零闪屏原子水合不变量（必守）
1. **单屏/owner 预 resize**：仅当 `windowPaneCount <= 1` 或 `isOwner == true` 时，才在采集初始快照前对齐尺寸；多屏窗口非 owner 跳过预 resize，避免双重闪烁。
2. **禁止重复回放**：发出 `HydrateSnapshot` 之前，从 `vt100` 网格 + 当前写游标原子切出快照并清空该订阅者快照前的积压缓冲，**绝不在快照后重放快照前的历史 chunk**。
3. **全透明输入直通**：`NativePtyBackend` 下无需 `TerminalQueryResponseFilter`，所有按键（含独立 `Esc 0x1B`）与现代终端序列 100% 原始直通。
4. **背压保护**：单流在 `Pause` 或慢消费超过阈值时，暂停下发并在 `Resume` 时补发一次最新 `HydrateSnapshot`，绝不堵死同连接上的其他活跃 Tab。
5. **预留压缩位**：`flags` 的 `0x08 ZSTD_COMPRESSED` 用于大块 `HydrateSnapshot` 或高吞吐日志帧按需压缩，降低弱网跨机流量。

### 7.4 传输层演进（Unix Socket / WS Binary → Phase 3 可选 QUIC over Tailscale）

12 字节二进制帧本身与传输层解耦，按以下策略演进：

- **Phase 1–2 主力**：本机 **Unix Domain Socket**（零网络栈开销，~20–50µs）+ 远端 **HTTPS/WSS Binary**（原生兼容 `URLSession`、`tailscale serve` 与反向代理，配合 `Pause`/`Resume` 停流与可选 `zstd` 压缩）。
- **明确不选**：
  - **gRPC（HTTP/2）**：底层仍是单条 TCP，无法消除队头阻塞，且给 Swift 客户端引入重型 protobuf 依赖。
  - **Mosh（UDP SSP）**：面向单会话文本回显设计，会阉割 Kitty 图片、现代终端序列与完整滚屏。
- **Phase 3 可选涡轮增压（QUIC over Tailscale UDP）**：
  - **服务端**：Rust `quinn` + `rustls` 直接监听 Tailscale IP / MagicDNS UDP 端口（如 `:7421`，**不经过 `tailscale serve`**——后者仅反代 TCP/HTTP）。
  - **证书与 MTU**：直接加载 `tailscale cert` 签发的 `<host>.<tailnet>.ts.net` 受信任证书；显式将 `max_udp_payload_size` 锁在 `<= 1200` 字节以契合 WireGuard 默认 `1280` MTU。
  - **核心收益**：虽然 Tailscale WireGuard 已提供 L3 IP 漫游，QUIC 在上层叠加了**每 Tab 独立 QUIC Stream（零队头阻塞）**与 0-RTT 重连——后台 Tab 狂刷日志遇到 DERP 中继或 Wi-Fi 丢包时绝不卡住前台打字。
  - **无缝回退**：客户端（Apple `NWProtocolQUIC`）优先直连 QUIC，UDP 被拦截或不通时自动无感回退 WSS，上层 12 字节帧格式一行不改。
