# axon

**去中心化 Rust Agent Mesh 守护进程 · 原生 PTY 宿主 (`axon-shim`) · 底层跨机派单总线 · SiliGo & Nekox 统一后端**

`axon` 是一个**零单点、单二进制（daemon + CLI）**的常驻节点服务。每台机器运行完全对等的 `axon` 实例——不再区分中心 `hub` 与边缘 `node`。谁跑的会话，谁就是真相源；任何一台机器关机，其余机器之间仍可毫秒级直连派单、托管通道文档、监控会话并响应 **SiliGo (iOS)** 与 **Nekox (macOS)** 客户端。

> **现状**：当前处于 **Phase 1（M1 + M1.1 共享契约与设计评审收口中）**，`crates/axon-proto` 已完成核心协议模型与单测，即将按 Milestone 逐步推进 M2–M8。

---

## 核心特性

- **Owner-Authoritative 零单点 P2P Mesh**
  - 废除 Hub-and-Spoke 架构，不引入 Raft / 分布式共识，零脑裂风险。
  - 任意在线节点均可直连目标节点完成派单/回信，或作为 **SiliGo (iOS)** / **Nekox (macOS)** 的 Owner 路由聚合网关（多入口 failover：v2 用向量游标，旧 v1 切入口重新 `bootstrap`）。
- **纯原生 `axon-mux`（`NativePtyBackend` / `axon-shim`），不碰用户 `tmux`**
  - **明确边界**：`axon` **只管理自己拉起的 `axon-shim` 原生会话，绝不自动发现或接管用户在 `tmux` 里自己启动的会话**（完全隔离）。
  - 基于极薄单会话保活进程 **`axon-shim`** + 原生 POSIX PTY / Windows ConPTY（`portable-pty`）+ 有界环形字节缓冲 + 轻量无头 `vt100` 快照。主 daemon 重启/热升级绝不杀死正在运行的 Agent；原生直通 Kitty 图片与原始终端流给 **Nekox.app (`libghostty`)**，彻底告别双层 VT 模拟、`tmux -C` 八进制转义、查询应答过滤与内存滞留。
  - **无缝协作**：在任意 `tmux` 窗格或 shell 里敲 `axon run <cmd>` 原地起 shim 并自动进入；随时在任意 `tmux` 窗格敲 `axon attach <target>` 临时接手，按 `Ctrl+]` 无损退出。
- **状态感知底层投递（替代 `tmux-dispatch` / `remote-dispatch`）**
  - 直接向 `axon-shim` 持有的 PTY `master_fd` 写入原始 bracketed paste 字节流与 `\r`，**无 `copy-mode`、无 997 字节限制、完全不碰 tmux paste-buffer 栈**。
  - 基于 Hook 状态实现 **`waiting`（确认弹窗/菜单）防误触门禁**，支持 `safe` / `auto` / `queue` / `cut_in` / `interrupt` 投递策略。
  - **Dispatch Watchdog（防卡死傻等）**：自动监测目标崩溃/退出、完成忘回 `reply`、卡审批弹窗、API 假死无输出、远端离线/重启 5 类异常，按 `dispatch_id` 去重自动附带最后 20 行现场唤醒发起方，发起方零轮询。
  - 由发起节点托管权威 `docs/tmux-channel/` Markdown 文档，跨机读写追加走 Peer HTTP/HMAC，**彻底告别双向免密 SSH 与 `--reply-host`**。
- **完整 4 级心智模型（`Host → Session → Window → Pane`）**
  - 与 `tmux` / `Nekox.app` 保持完全一致的组织心智：`Session`（项目分组）→ `Window`（顶栏 Tab + `SplitTree`）→ `Pane`（1:1 绑定独立 `axon-shim`）。逻辑树存 daemon SQLite，物理保活保持单 PTY 极薄隔离，甚至支持跨 Window/Session 自由搬移 Pane。
- **Nekox 薄客户端下沉 & 100% 兼容 SiliGo (iOS)**
  - 将 `Nekox.app` 现网的 SSH 轮询、`ps` 进程树打分识别、`tmux -C` 解析、`SplitTree` 布局解析与终端运维脚本全部下沉到 `axon`，让 macOS `Nekox.app` 瘦身为纯 UI + `libghostty` Metal 渲染薄客户端。
  - 与 **SiliGo (iOS)** 共连同一后端实例，共享拓扑、自定义命名、置顶、`unreadDone` 已读状态与审批/队列（兼容 `SiliGo Protocol v1` `camelCase` + Swift `Codable` 非空字段保障）。
- **传输无关数据面（Unix Socket / WS Binary + 可选 Phase 3 QUIC）**
  - 本机直连 Unix Domain Socket，远端默认走 HTTPS/WSS 二进制帧（预留 `ZSTD_COMPRESSED` 压缩位）；Phase 3 支持直接走 **QUIC over Tailscale UDP**（`quinn` ↔ Apple `NWProtocolQUIC`，每 Tab 独立 Stream 零队头阻塞），不通自动回退 WSS。
- **极轻常驻**
  - Rust 单静态二进制（`lto` + `strip`），空载 daemon 目标常驻内存 **~3–6 MB RSS**（每个活跃 `axon-shim` 另占可配置有界 2–4 MB 环形缓冲，退出即释放），零 GC，CLI 冷启动 **~1–2 ms**。

---

## 架构拓扑

```text
  [linux · axon] <────── Tailscale HTTP/WS + HMAC ──────> [laptop · axon]
        ▲                                                        ▲
        └────────────────── Tailscale HTTP/WS ───────────────────┘
                                    │
                              [mini · axon]    (任一节点离线不影响其他节点互通)
                              │           │
          Unix Socket / WS    │           │  axon-shim (per-session PTY keepalive)
          /v1/ws/term         ▼           ▼
                    [Nekox.app]    [claude / codex / agy / pi / opencode]
                  (libghostty 薄客)  (与用户自有 tmux 会话完全隔离)

  [SiliGo iOS] ── HTTPS/WSS ──> 任意在线节点（Owner 路由聚合，多入口 failover 重 bootstrap）
```

---

## CLI 预览（规划）

```bash
# 守护进程与集群状态
axon daemon [--config ~/.config/axon/config.toml]
axon peers                                     # 查看对等节点在线状态、RTT、boot_id
axon panes [--host <id>] [--json]              # 列出原生会话与状态，WINDOW 和 NAME 分别显示窗口名和 pane 自定义名
axon rename <target> "<newName>"               # 别名 rename-pane，单 pane 窗口同步改名，分屏保留共享窗口名
axon rename <target> --clear                   # 清除自定义名，保留窗口名
axon rename-window <target> "<newName>"        # 单 pane 窗口同步更新 pane 名和 SiliGo 标题
axon run <cmd> [--session <s>] [--window <w>] [--cwd <p>]  # 在任意 shell / tmux pane 中起 axon-shim 并原地自动 attach
axon new [--session <s>] [--window <w>] [--cwd <p>] [--cmd <c>]  # 后台拉起原生 PTY 会话（遵循 Session → Window → Pane）
axon split <pane> [--axis horizontal|vertical] [--cmd <c>] # 在所属 Window 的 SplitTree 内新增分屏 Pane
axon attach <target>                                       # 在任意终端 / tmux pane 中临时 raw-mode 接手（Ctrl+] 无损 detach，无嵌套 prefix 冲突）
axon kill <target>                                         # 干净回收进程组（killpg）

# 底层跨机派单与回信（Phase 1，直接替代 tmux-dispatch / remote-dispatch）
axon dispatch <node:pane_id> <doc_path> [headline] [--mode safe|auto|queue|cut_in|interrupt] [--stall-timeout 300] [--timeout 0]
axon reply <target> <channel_id|doc_path> "<DONE:|BLOCKED:|QUESTION: ...>"
axon channel read <channel_id>
axon channel append <channel_id> --kind report --file <path>

# SiliGo 生态与运维（Phase 2，兼容现有 siligod CLI）
axon join [--name "<alias>"] [--task "<summary>"] [--pin]  # 将当前 pane 注册到 SiliGo 工作台（避免与终端接管 attach 混淆）
axon send [files...] [--text "<msg>"] [--name "<alias>"]
axon rename "<newName>" [--task "<summary>"]
axon leave                                                  # 从 SiliGo 工作台注销当前 pane（不杀进程）
axon setup [--provider all|agy|claude|codex|pi|opencode] [--uninstall]
axon service <install|uninstall|start|stop|restart|status>
```

---

## Workspace 结构

| Crate | 职责 |
| :--- | :--- |
| `crates/axon-proto` | 共享协议模型：SiliGo v1 `camelCase` 契约 + `axon` v2 Peer / Dispatch + Nekox `Topology` / `SplitTree` / 二进制终端流帧 |
| `crates/axon-mux` | 可扩展 `Mux` trait + 纯原生 **`NativePtyBackend`**（`axon-shim` + `portable-pty` + 有界 RingBuffer + `vt100` 快照 + 原生 `SplitTree` + `killpg` + `boot_id`）；不自动接管用户 `tmux` |
| `crates/axon-providers` | `AgentProvider` trait、5 家前台进程树打分识别（`agy`/`claude`/`codex`/`pi`/`opencode` + `shell`）、JSONL transcript watcher、`usage` 配额与 `setup` Hook 安装 |
| `crates/axon-dispatch` | SQLite WAL 存储（含跨端共享 `unreadDone`/`pin`/`customName`）、通道文档 Markdown 协议校验与托管追加、状态感知投递队列与回执 |
| `crates/axon-mesh` | 去中心化 Peer Mesh（`peers.toml` / HMAC / 心跳）、Owner 路由与无状态聚合、Nekox Control/Data Plane（`/v1/topology`、`/v1/ws/term`）、`/internal/adapter` 桥接、SiliGo v1 API/WS、TLS 热重载与独立推送 |
| `crates/axon-cli` | 单一 `axon` 二进制入口（`daemon`、`shim` 与全部 CLI 子命令） |

---

## 文档导航

- **[docs/DESIGN.md](./docs/DESIGN.md)** — 现有 Go 版 `siligod` 审计结论、`axon` 去中心化架构、`axon-mux` 纯原生 `NativePtyBackend` (`axon-shim`) 与 `tmux` 隔离边界、**Nekox 6 大薄客户端下沉设计（模块映射 + Control/Data Plane 协议草案）**、依赖 DAG 与平滑切换方案。
- **[docs/PLAN.md](./docs/PLAN.md)** — **分阶段开发计划（M1–M8）与 Agent 派单手册**，包含并行依赖图、每个 Milestone 的边界、Go/Swift 双端参考源码路径、交付物清单、验收标准及 **Nekox 分阶段切换矩阵**。

---

## 快速验证当前骨架

```bash
cargo test
cargo run --quiet --bin axon
```
