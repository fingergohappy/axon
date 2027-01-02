# axon 架构与协议设计文档

> **状态**：v2.1 设计冻结（已完成架构评审收口，纳入跨节点游标、shim 生存隔离、幂等/离线 outbox、安全默认边界与 M1.1 共享契约）  
> **参考基线**：
> - `ffl:/home/finger/code/mycode/siligod`（Go 1.26.5，commit `23816e6`，共 **27,905 LOC** 生产代码）
> - `mini:/Users/finger/code/mycode/macos/Nekox`（Swift 6 / AppKit / `libghostty`，commit `21c8117`，104/104 单测全绿）
> - `mini:/Users/finger/code/mycode/ios/SiliGo/PROTOCOL.md`（Nekox Protocol v1 契约）  
> **定位**：用 Rust 重写并去中心化升级 `siligod`，内置专为 Coding Agent 设计的原生 PTY 宿主（`axon-shim`）与低层跨机派单总线，同时作为 **Nekox（iOS 与 macOS）** 的统一后端底座。

---

## 1. 现有 Go 版 `siligod` 审计总结（27,905 LOC）

### 1.1 现网已验证的核心资产（迁移时必须完整保留）

基于对 `/home/finger/code/mycode/siligod` 的全量盘点：

- **依赖精简**：仅 4 个直接依赖（`coder/websocket`、`fsnotify`、`sideshow/apns2`、`modernc.org/sqlite`）。
- **API 契约成熟**（`internal/api/server.go`）：
  - 公开健康探测：`GET /v1/health`
  - 客户端 REST（34 个端点）：`/v1/bootstrap`、`/v1/events`、`/v1/sessions/**`（timeline / prompt / send-now / queue / approve / answer / models / model / commands / keys / diff / file / attachments）、`/v1/media/{id}`（含 Range）、`/v1/agent/send`、`/v1/agent/session`、`/v1/devices/apns`、`/v1/machines/{machineId}/dirs`、`/v1/machines/{machineId}/tmux/**`
  - 客户端实时流：`GET /v1/ws`（含 `client.state` 前后台感知、15s/5s ping、`after_seq` 补发、`events.focus` 只订阅打开的会话、按需终端流）
  - 本机 loopback HMAC 内部入口：`POST /internal/hook`、`POST /internal/send`、`POST /internal/session`
  - 集群通道：`GET /ws/node`（将被 `axon` Peer Mesh 取代）
- **SQLite WAL 持久化**（`internal/store/sqlite.go`，单连接消除 `SQLITE_BUSY`）：
  - 7 张核心表：`events`（自增 `seq`，按连续前缀保留最近 24 小时）、`sessions`、`timeline_items`（仅存 Axon 自产条目：`axon send`、手机端带 `origin`/附件的输入、审批与提问，会话关闭 7 天后由 `AXON_TIMELINE_RETENTION_SECS` 清理；Agent 对话正文直接按确定性 ID `jsonl:<sessionId>:<sourceId>` 分块逆向读各 provider JSONL，不落库）、`approvals`、`questions`、`devices`、`media`（文件在 `media/`，裸 shell 收到的在 `media/panes/<paneId>/`；窗口关闭后几秒内连同记录一起删除。agent 退出但 shell 还开着、已设持久化、或同一对话在别的窗口里继续时保留；因重启或进程丢失而消失的窗口保留 7 天；对话按收图当时的算，`/clear` 之后也认得）
- **多路复用抽象**（`internal/mux/`）：
  - `Multiplexer` + 可选 `Capturer` / `RichTextSender` / `RawInputSender` / `TerminalSnapshotter` / `PaneResizer` / `PaneResizeRestorer` / `TmuxAdmin`
  - `tmux` 控制模式（`control.go`, 556 LOC）、完整进程树回收（`reap*.go`）、OS `boot_id` 重启检测清脏（`internal/proc/`）
- **4 家 Provider 与周边能力**（`internal/provider/`、`internal/usage/`、`internal/watcher/`）：
  - `agy` / `claude` / `codex` / `pi` 全支持（含 JSONL transcript watcher、动态 model catalog、slash commands、questions、background tasks、5h/7d 配额解析、per-turn diff）
- **周边与运维**：
  - Git diff（`internal/gitdiff`）、切片文件预览与目录浏览（`internal/filepreview`）、媒体收发（`internal/hub/media.go`）、TLS 证书热加载（`internal/api/tls.go`）、APNs HTTP/2 + Push Relay + Bark + `DeviceTokenNotForTopic` 清理（`internal/push/`）、`systemd`/`launchd` 托管（`internal/service/`）、`siligo://pair` QR URI。
  - 附件的固定文字（`files/media.rs`、`commands.rs`，客户端也照此解析，不随语言变）：agent 收到的每个附件一行 `Image: <绝对路径>` 或 `File: <绝对路径>`，在用户的文字之前；没有文字的消息显示 `[Image] 名字`、`[File] 名字`、`[N images] 第一个名字, …`、`[N files] 第一个名字, …`（不全是图片时）；历史里直接贴进终端的图片是文字后面单独一行 `[Image]` 或 `[N images]`。旧版写的是中文（`图片在: `、`文件在: `、`[图片] `、`[文件] `、`[N 张图片] … 等`、`[N 个附件] … 等`、`[图片]`、`[图片 ×N]`），旧对话、旧队列和旧节点里还有，读的一方两种都要认。
  - Markdown 文档（`files/document.rs`，供 Nekox 阅读和编辑）：`GET /v1/machines/{hostId}/doc?path=<绝对路径或 ~/…>&known=<version>` 返回 `{hostId,path,size,modifiedAt,version,content,lossy}`，`version` 是内容的 SHA-256，与 `known` 相同时不带 `content`；`GET /v1/machines/{hostId}/docs?dir=` 按修改时间列出目录下的文档（最多 500 个，跳过隐藏目录和 `node_modules` 等）。两者都经节点间签名通道转发到文件所在节点。只读 `.md` / `.markdown` 普通文件，上限 4 MiB；请求的名字和符号链接的真实目标都要是 Markdown，配置了 `allowed_workspaces` 时真实路径必须在其中，打开时逐级 `O_NOFOLLOW`，防止检查之后被替换。`axon send` 发送文档时附件带 `source: {hostId, path}`，客户端据此读原文件而不是发送时的副本。
    - 写回：`PUT /v1/machines/{hostId}/doc?path=&version=<读到的版本>`，正文是 UTF-8 原文。路径检查与读取相同，不新建文件。磁盘上的版本不符时返回 409 `conflict`，`details.version` 是当前版本（文件已不在时为空），覆盖就是带着它再写一次；内容已经相同则直接成功，所以响应丢失后可以重发。新内容先写到同目录的 `.axon-*.tmp` 并 `fsync`，带上原文件的属主、权限位、ACL 和扩展属性，再用 `RENAME_EXCHANGE` 换上去，换下来的不是预期版本就换回去（换不回去时的做法见下面「文本文件」），因此任何时刻都有一份完整的文件。只读文件、有其他硬链接的文件、属主保不住、文件系统不支持这种交换时返回 403 `document_not_writable`，磁盘满返回 507 `disk_full`，不是 UTF-8 的文档不能写。
    - 图片：`GET /v1/machines/{hostId}/doc/picture?path=<文档>&src=<文档里写的相对路径>`。这是唯一能读到非 Markdown 文件的口子，所以由服务端重新读一遍文档，只有正文（Markdown 图片语法或 `<img>`，代码块和只是提到的不算）确实显示这张图才返回；路径必须是相对的，名字、符号链接的真实目标和文件内容都要是 PNG、JPEG、GIF、WebP 或 SVG，真实路径受 `allowed_workspaces` 限制，上限 10 MiB。能写文档的客户端可以自己加一条引用，所以它防的是文档误引出别的文件，不是防持有 token 的人。
    - Neovim：`POST /v1/machines/{hostId}/doc/nvim?path=`，正文可带 `sessionId`，在新窗口里用用户自己的 shell 运行 `nvim -- <文档>`，nvim 退出窗口就关。没有 nvim 返回 404 `editor_not_found`。路径经环境变量传入，不出现在 shell 的命令行里，不会被认成 agent。
  - 文本文件（`files/text.rs`，供 MarkPad 编辑远程文件）：不依赖会话，经节点间签名通道转发到文件所在节点。范围是 `allowed_workspaces`（没有配置时是 HOME），工作区以下任何一级是符号链接都拒绝，不跟过去。打开时只用配置里写的那个根路径，客户端的写法只用来逐级比较，所以经由别处的符号链接指进来的路径算在工作区外。读写只看内容是不是 UTF-8，不看扩展名；单个文件上限 20 MiB。hash 都是对原始字节的 SHA-256。查询串里的 `+` 就是加号，空格写 `%20`；值为空的参数等于没有。
    - 读：`GET /v1/machines/{hostId}/files?path=&offset=&limit=&sha256=`，正文是原始字节，响应头 `X-Axon-Sha256`、`X-Axon-Size` 说的是整个文件，`X-Axon-Offset` 是本段起点。分段读时带上第一段的 hash，文件变了返回 409。隐藏文件可以读，与会话的 `file` 相同。每一段都要把整个文件读一遍、算一遍 hash，所以 20 MiB 以内一次读完更快。
    - 补丁：`PATCH /v1/machines/{hostId}/files`，正文 `{path,baseSha256,edits:[{offset,length,text}],sha256}`，最大 41 MiB，`offset`、`length` 是原文件的字节，要递增、不重叠、不越界，`sha256` 是写完后的 hash。`baseSha256` 为空表示文件必须不存在。磁盘上的版本不符时返回 409，`details.sha256` 是当前 hash；已经是目标内容而且请求本身没有错则直接成功，响应丢失后可以重发。
    - 覆盖：`PUT /v1/machines/{hostId}/files?path=&sha256=`，正文是整个文件，不比较旧内容，没有就新建。
    - 不开放的：`~/.ssh`、`~/.gnupg`、Axon 的配置和数据库所在目录、配置里写的密钥文件，读、写、列都返回 403 `protected_path`；macOS 的 `~/Library` 只能读（把其中某个目录写进 `allowed_workspaces` 就能写）。按 inode 比较，换大小写、换写法都绕不过；还不存在的也按目录加名字拦住，不能新建。密钥路径与真正读取它时用同一个函数展开。有一个受保护路径查不了（不存在除外）就全部拒绝，并记一条 warn。受保护的目录自己就是工作区时，只有 `allowed_workspaces` 里写的正是这个路径才开放，经符号链接指过去的不算，没有配置工作区时的 HOME 也不算。工作区里如果有硬链接指向 `~/.ssh`、`~/.gnupg` 等目录里的文件，仍然读得到（写会被拒绝）：能建这种链接的人本来就能读那个文件。工作区以下的隐藏文件和任何一级隐藏目录里的文件不写，工作区自己在隐藏目录里则不算。
    - 写入与文档写回共用 `files/replace.rs`。替换前再确认路径上还是同一个 inode 且没有变过，然后用 `RENAME_EXCHANGE` 换上去。换下来的不是预期的那个，说明有人刚写过：正式位置上还是我们的内容就换回去，否则原地留着，换下来的那份改名为 `<名字> (axon <8 位>).<扩展名>`，在 409 的 `details.kept` 里给出路径。不支持 `RENAME_EXCHANGE` 的文件系统上不替换，返回 403。新建用 `RENAME_NOREPLACE`，不会盖掉别人刚建的文件，也不自动建父目录。
    - 中途停止：收到停止信号后不再开始新的替换，进行中的换完或放弃，退出前等它，最多到总期限前。每次写入先在数据库旁的 `file-writes/` 记下涉及的文件名和 inode（没有内容），新内容写完后再补一个 `ready`，它落盘之后才交换。被强杀或断电后，下次启动据此删掉半成品、换回别人的内容，或者把它留成上面那种名字并记一条 warn。只有确定没交换过的，或者 hash 与我们写的一致的，才会删；`ready` 不完整也当作交换过。目录落盘之后才删这条记录，只读、I/O 错误、目录不在时留着，下次启动再试，30 天后放弃（只删记录，不动文件）。
    - 不拖慢打字：主线程只收发小块。读写、hash、校验在单独的低优先级线程上，读最多同时 2 个，写一个一个来。所有请求的正文合计最多占 128 MiB，先占名额再收正文；对端请求的头里有正文的 hash（`X-Axon-Body-Sha256`），先验签名再收正文。排队超过 10 秒返回 503 `busy`，60 秒没有进展的连接断开。
    - 列目录：`GET /v1/machines/{hostId}/files/list?path=&showHidden=1`，文件夹在前，文件只列常见文本扩展名和没有扩展名但像文本的，最多 1000 项，更多或 5 秒没看完时 `truncated` 为 true。符号链接不列。
    - 文件所在节点没有这些接口时返回 501 `peer_too_old`。转发的写入发出后没有等到结果，返回 504 `write_uncertain`：可能已经写入，先读一次再决定。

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
│ Client Plane (iOS: /v1/* + /v1/ws, macOS: /v1/topology,/ws/term)     │
│  任意在线节点作为 Owner 路由聚合网关（v2 向量游标；v1 切入口重 bootstrap）│
├──────────────────────────────────────────────────────────────────────┤
│ Dispatch & Channel Plane (/v1/dispatch, /v1/channels/*)              │
│  保留 docs/axon-channel/ 协议；发起节点托管文档；目标节点状态感知投递   │
├──────────────────────────────────────────────────────────────────────┤
│ Peer Mesh Plane (/peer/v1/*)                                         │
│  Tailscale HTTP/WS + HMAC 互认 · 心跳 & boot_id · 定向转发 · 聚合快照  │
├──────────────────────────────────────────────────────────────────────┤
│ Local Execution & State                                              │
│  axon-mux (NativePtyBackend / axon-shim；不自动接管用户 tmux)         │
│  axon-providers (agy / claude / codex / pi / opencode + 进程树打分)  │
│  SQLite WAL (会话/channel/dispatch/device token/unreadDone/pin)      │
│  Unix Socket /internal/adapter (可选：Nekox.app 本地 ⌘T Tab 桥接)    │
└──────────────────────────────────────────────────────────────────────┘
```

#### 平面 A：Peer Mesh 平面（`/peer/v1/*`）
- 节点清单来自共享的 `~/.config/axon/peers.toml`（Tailscale DNS/IP + 端口 + `cluster_secret` HMAC）。
- **连不上时说明原因**（`refusal.rs`）：`/peer/v1/health` 的 401 带上理由（密钥不同、名字不符、不认识对方、时钟相差太多）。名字和时钟只告诉签名能证明持有同一个 `cluster_secret` 的一方，其他人只知道密钥不同。放行仍只由 `auth::peer` 决定。
- **监听等地址**（`listen.rs`）：`listen` 或 `quic_listen` 绑不上时 daemon 照常运行，每 3 秒重试；绑上之后每 3 秒看一次地址还在不在，不在就关掉旧的监听，等它回来重新绑定，不依赖各系统对旧套接字的处理。先拿到运行目录的锁才绑端口。原因在私有 socket 的 `/internal/listeners` 上。只有同一个运行目录里已有另一个 daemon 时才退出。
- **心跳与 `boot_id`**：节点周期性探测（默认 15s）并缓存各 peer 的在线状态、RTT、OS `boot_id`、版本号；发现远端 `boot_id` 变化时自动对账清理对应陈旧会话缓存。
- **Owner 事件日志与跨节点游标**：每个 Owner 节点在本地 SQLite 同事务提交状态与单调事件 `(owner_node, log_epoch, seq)`（数据库重建时递增 `log_epoch`，独立于 OS `boot_id`）。Peer 只提供本地视图快照与增量拉取（`/peer/v1/snapshot`、`/peer/v1/events?after_seq=...&epoch=...`，**禁止递归扇出**）。
  - **事件只在内存**：事件是发给在线客户端与 Peer 的队列，不是记录；对话在各 agent 自己的 JSONL 里，其余状态在各自的表里。它放在 SQLite 临时表，最多 5000 条、32 MB、24 小时，只有状态和游标落盘。
  - **内存用完就还**（`axon-mesh/src/heap.rs`，只在 Linux glibc 上）：堆限制为 8 个（4 个时几个搜索同时跑会互相等，慢一倍）；守护进程的一个小线程每秒看一次占用，比上次归还以来的最低值（启动时从 0 算起）多出 16 MB 就归还，两次至少隔 5 秒。归还时可能正读到一半，读完释放的内存从占用上看不出来，所以之后隔 10、20、40……秒再各试一次，到 640 秒为止。
  - **停止有上限**：收到停止信号后各步依次限时，最后不等还卡着的线程；另有一个独立线程计时，Linux 40 秒、macOS 4.6 秒一到就直接退出，连运行时自己卡住也一样。要短于 systemd（Fedora 45 秒）和 launchd（macOS 27 实测 5 秒）的强杀时间。macOS 上 `axon service install` / `restart` 需要换 plist 时先卸载再装回：最多等 60 秒，中途任何一步失败都继续试；launchd 不收新文件就换回旧文件；仍装不回去则报错并给出可直接运行的命令。
  - **数据库只用一个线程**（`database.rs`）：调用本来就一次一个，却每秒约十次轮流叫醒 tokio 的阻塞线程，忙时开出来的线程因此一个也闲不满 10 秒，都不退出，各自扣着用过的内存。扫描 transcript 和屏幕的那个运行时同理，固定最多 4 个阻塞线程。
  - **读历史按用途分开排队**（`runtime/pages.rs`）：打开聊天最多同时读 4 个，搜索 8 个，互不等待；同一个文件最多占 2 个名额；派单前的检查不排队。请求方走了，已经开始的读取照样占着名额直到读完。
  - **丢了就明说**：`event_log` 记住从哪个 `seq` 起是完整的，客户端（收全部事件）与 Peer（只收本节点事件）各记一个。游标落在它之前就返回 `resync.required`，由对方重读当前状态。守护进程启动时也前移一次，因为停机前后的变化可能没有事件。Peer 断档时，网关同样让自己的客户端重读。
  - **新客户端（Nekox / v2）**：使用按节点向量游标 `cursors: Map<hostId, { logEpoch, seq }>`，消除跨节点取 `max(seq)` 导致的静默漏事件。
  - **旧版 Nekox v1（单整数 `seq`）**：每个接入网关维护本入口的连续投影序号供 `/v1/bootstrap`、`/v1/events`、`/v1/ws` 共用；客户端切换入口时必须重新执行 `GET /v1/bootstrap` 并重订阅（不承诺跨入口复用同一整数 `seq`）。
- **Owner 路由**：`GET /v1/bootstrap` 与 `GET /v1/topology` 并行聚合所有在线 peer（单节点超时快返，绝不被离线机器拖慢；聚合部分失败时保留该节点旧视图并标陈旧，绝不误发 `removedPaneKeys`）；写操作根据 `hostId` / `sessionId` / `channelId` 的 Owner 字段直接定向转发。
- **命名与引用规范**：延续 `SanitizeNodeName` 规范（小写 `[a-z0-9_-]`，连续 `-` 折叠、截断至 24 字符后再去尾 `-`，空则回退 `"node"`）；**禁用保留节点名 `local` 与 `native`**，启动时校验本机 `node_id` 与 `peers.toml` 无别名冲突。数据库归第一次启动时的名字所有；只有还没用过时（除 `meta`、peer 缓存和手机登记外每张表都是空的），写上新的 `node_id` 启动才会改名，同时清掉 peer 缓存并换新的 `log_epoch`。用过以后改名会拒绝启动，因为名字已经写进各处的编号、文档和别的机器里。

#### 平面 B：Dispatch & Channel 总线平面（`/v1/dispatch`、`/v1/channels/*`）
保留 `docs/axon-channel/` 已经证明极好用的**文档契约**（文档即消息、append-only、`## Task` / `## Report` / `## Follow-up` 标题校验、`DONE:` / `BLOCKED:` / `QUESTION:` 单行状态头），只将**传输与投递层**彻底下沉：

1. **发起节点托管权威文档与离线 Outbox**：
   - `POST /v1/channels` 仅允许在本机授权工作区根目录下创建/登记 `docs/axon-channel/*.md`（逐段打开校验，拒绝路径穿越、符号链接与非普通文件），返回结构化 **`ChannelId`（`ownerNodeId` + 不可复用 `channelUuid`）**。
   - Peer 路由统一采用显式双段路径：`GET /peer/v1/channels/{owner}/{id}` 读取全文，`POST /peer/v1/channels/{owner}/{id}/append` 追加 `## Report` / `## Follow-up`（**绝不向远端传递或解释本机绝对 `docPath`**）。Owner 按 `(channelId, dispatchId, round, sectionId)` 幂等去重，以 SQLite 追加日志为事实源原子物化 Markdown 文件。
   - **发起节点离线兜底**：若目标方跑完调用 `axon reply` 时发起节点离线，目标机将 Report 正文与通知意图持久化到本地 SQLite `reply_outbox` 并立即返回 `pending_owner`，后台重试投递直至发起机落盘确认 ACK，彻底杜绝丢报告。
2. **目标节点幂等投递、统一写队列与防误触门禁**：
   - **调用方预分配 `dispatchId`（UUID）与部分写入恢复表**：目标机持久化 `(dispatchId, requestHash, targetInstanceId, status)`；同 ID 同参重试直接返回缓存回执，同 ID 异参拒绝。执行前 M3 先原子落库 `queued → applying`（严禁跨 PTY 持 SQLite 事务）；M2 将 bracketed paste + 提交合为单个串行队列项——**确认零写入**才可回队或报 `blocked_waiting`，完整提交才记 `delivered`，**粘贴已写后发 `\r` 前中止**或**重启遗留 `applying`** 一律转 `unknown`（查证前严格禁止自动重投）。审批/提问同样采用 `(agentSessionId, runId, permId/askId)` 原子抢占 `pending → applying` 后再串行注键。
   - **统一单写队列 & 门禁二次复核**：同一 pane 的交互输入、v1 prompt、v2 dispatch 与审批全部进入**唯一串行写队列**。门禁观察值 `GateObservation { instanceId, runId, state, source, observedAt }` 显式包含 **`unknown`** 态（与 4 态 UI `AgentState` 分离）。自动注入在「粘贴前」与「发 `\r` 前」二次复核门禁与 `instanceId`，一旦切到 `waiting`/退回 shell/实例变更则立即中止自动提交；生成的指针文本强制剔除换行、控制字符与 `\x1b[201~`。
   - **v1 与 v2 投递模式分离**：Nekox v1 `prompt` 保持原 4 种模式（`auto` 默认 / `queue` / `cut_in` / `interrupt`）；axon v2 `dispatch` 默认 **`safe`**（`safe` / `auto` / `queue` / `cut_in` / `interrupt`），避免污染旧端排队语义。`safe` 与 `auto` 含义相同：前台是 agent、输入框为空、没有等待选择的弹窗时立即送达并提交，**对方正在运行也送**；只有确认过会保留运行中输入的 agent 才这样做（目前是 Claude），其余的等回合结束。不满足时排队，条件满足后自动送达。`queue` 总是等回合结束。`cut_in` 与 `interrupt` 在回合中也送。派单、回报和告警都不按 `Esc`，所以派单的 `interrupt` 不打断回合，等同 `cut_in`；daemon 只在用户点「打断并发送」/「立即发送」，或从手机发来新消息而菜单确定是手机上的命令打开时才按 `Esc`（`way_out.rs`）；`queue` 消息不按，不认识的命令（如自定义命令）打开的菜单也不自动关。按完重新判断一次：这期间有新的批准、提问或按键，就什么都不清，消息转为排队。有批准或提问开着时，只有「打断」（含手机上单独的 `Esc` 键）会按：一次 `Esc` 拒绝一个并让它过期，文字仍等菜单真的没了再送。要「`Esc` 再打字」的回答，先确认没有别的未决请求，有就拒绝，问题和弹窗原样留着。用户在终端按 `Esc` / `n` 拒绝的请求，在 agent 有新动作或状态表明不再等待时过期。会话没在工作而消息排队时，应答的 `refused` 带上原因（`menu_open` / `menu_unknown` / `agent_starting` / `conflict`）。`axon reply` 的回报、Axon 的提醒与 watchdog 告警都按 `safe` 投递，并越过排在前面、仍要等回合结束的派单。
   - **排队的原因**（`waitsFor`）：会话里 `queue` 的第一条带上它在等什么：`draft` 输入框里有没发出的字；`typing` 有字，而且 5 秒内有人按过键；`menu` 开着菜单或审批，或者拿不准；`turn` 等这一轮结束；`starting` agent 还在启动，或还没报告过状态；`other` 其他。没有这个字段表示不知道（旧版，或还没判断），不认识的值按 `other` 处理；后面的消息不写。第一条还可能带 `takesDraft: true`：现在就发，或者打断这一轮再发，只要有一种要经过输入框，而框里有没发出的字（包括被 `Esc` 退回去的提示词），就会连同一起发出去；暂停时也写。后面的消息只有点了「立即发送」、因为这个被拒以后才带上，客户端下次就能先问。没有这个字段表示不会，或不知道；正在等审批或回答时不写。走哪条路与真正发送时用同一个判断，只在状态变了或过了 30 秒时重新找一次。原因就是投递时拦下它的那个判断（`gate.rs` 的 `Refusal`），不另外猜，也不读屏幕；有别的路可走、只等回合结束的写 `turn`，即使输入框里有字。它只在内存里（`waits.rs` 的临时表），变了才推给客户端，daemon 重启后重新判断。用户的消息等了 5 秒以上，日志记一条面板、原因、没有直送的理由，送出时再记一条总共等了多久，都不含消息内容。
   - **状态来源**：agent 的运行 / 等待 / 空闲只来自它自己的 hook 与会话文件，输入框是否有未发出的字来自经过 daemon 的按键记录，**都不解析屏幕内容**。没有任何来源时为“未知”：不自动投递，并告知派单方原因。唯一靠推断的是被 `Esc` 停下的回合：agy 停下时不报告，但它干活时每秒重画约 10 次，跑工具时也一样，所以回合中按过 `Esc`、此后 3 秒什么都没画，才算停下。`Esc` 只关掉补全列表时它会接着画，这次 `Esc` 就作废；新回合开始也作废。别的 agent 干活时可能不画，只在输入框为空时这样判断。万一判断错了，之后报告的结束照样通知。
   - **hook 的安装**：`axon service install` 只放好 `axon-hook.sh`；daemon 启动时和之后每分钟检查一次，脚本与自己的数据库在同一目录才动手，给本机用过的 agent（含每个 claude 账号）补上缺少或过期的 hook。已经指向其他脚本的 hook 不碰。`axon setup --uninstall` 卸载的 agent 记在 `~/.local/state/axon/hooks-off.json`，daemon 不会再装，直到再次 `axon setup`。
   - **skill 的安装**（`skills.rs`）：`skills/` 编译进二进制，与 hook 同时安装和维护。每个 claude 账号一份，codex、agy、pi 共用 `~/.agents/skills`，各装一份会重名。写过的文件连同摘要记在 `~/.local/state/axon/skills.json`：摘要对得上才更新或删除；没有记录的同名文件夹、软链接、改过的 skill 都算用户的，不碰；有记录但文件夹没了，说明用户删了它，daemon 不再装。
   - **经过输入框的消息会带走框里的字**：回车写出去不等于框空了（可能只是换行，或选中了什么）。只有回车写出后 30 秒内，agent 报告收到的提示词以这条消息结尾、而且比它长（框里原来的字在前面），才把草稿记录清掉；刚好相等的是另一条同样文字的消息。从开始写到收到报告之间按过任何键，或有按键还在路上，就保持原样，等电脑上再按键。不报告正文的 agent（agy、pi）和没有 hook 的不清。
     - **说好直送却没送成**：点的是队列里的一条，框里有字，手机又没被告知会带走字时，不管直送是失败还是刚消失，都不改走输入框，消息留在队列里；「打断」照常生效。告知过的照发。直送失败后 60 秒内都算没有这条路，坏掉的插件反复重连也一样。
     - **客户端明说问没问过**（请求里的 `takesDraft`，可选）：用于队列里的 `send_now` / `cut_in` / `interrupt`、`send-now`，以及 `delivery` 为 `cut_in` / `interrupt` 的 `prompt` 和附件表单；其他投递方式本来就会等，不看它。`true`：用户同意了，一次请求就发。`false`：没问过，只要会经过输入框，而终端里有没发出的字（包括正在打的回答、被 `Esc` 退回的提示词），就拒绝，错误码 `unsent_text`，**一个键都不按**，也不打断；同时给这条记上 `takesDraft`。不经过输入框的照常直送，因为什么都带不走。按 `Esc` 前和粘贴前各再看一次，中间刚打进去的字和刚被退回的提示词也留下。直送失败后同样回 `unsent_text`。还有两个小缝，接受现状：`Esc` 之后、粘贴之前才打的字，拒绝时回合已经停了；agy 与 pi 按过 `Esc` 之后直送才失败的，也一样。「同意时的字」和「发送时的字」不同，不去发现：Axon 只看得到按键，不知道框里写着什么，最多能比最后一次按键的时间，现在不值得做。目标机器比网关旧时，它不认识这个字段，照旧客户端处理，不会报错，所以几台要一起升级。菜单之类怎样都发不出去的，先报那个原因。没有这个字段的是旧客户端：仍按记过的 `takesDraft` / `waitsFor` 推定它问过，两台手机或推送晚到时可能推错，所以新客户端每次都要带上。
   - **不经过输入框的投递**：agent 用 `axon hook --wait` 在 `POST /internal/inbox` 上长轮询，每个 `instanceId` 只留最新的一个等待者。有等待者时，消息直接交给它，不看输入框里有没有字。
     - **确认才算送达**：等待者先 `POST /internal/inbox/confirm`，得到 `ok` 才输出消息；3 秒内没有确认就退回队列。
     - **只认前台 agent 自己的 hook**：等待者与前台 agent 之间只允许有运行该 hook 的 shell，其他进程（可能是嵌套的 agent）一律拒绝。
     - **何时送**：状态未知、等待回答、有弹窗、正在提交审批或回答时不送。Claude 由 `SessionStart` / `Stop` 的 `asyncRewake` hook 等待，**只收回报、通知与看门狗提醒，且只在回合结束后**：它不把 hook 的内容当作用户的话，所以新任务仍走输入框。pi 由扩展等待，空闲时全部派单都可以收，干活中只收回报（中途插进来的任务它可能搁下不做）；前面有 `unknown` 时新任务仍要等。手机发来的消息是用户自己的话：Claude 的插件或 pi 的扩展在等时直接交给它们，agy 与 codex 用自带的命令；命令（`/`、`!` 开头）、没有连上插件的 Claude，以及刚被 `Esc` 停下、用户还没再发过话的 Claude 与 codex，仍走输入框。
     - **审批也不按键**（`asker.rs`）：Claude 弹出权限框的同时运行 `PermissionRequest` hook，谁先回答就听谁的。这个 hook 报告之后在 `POST /internal/approval` 上等，手机点了允许或拒绝就由它回答 Claude，不看终端屏幕；用户在终端里答了，它自己结束。用户可能比它更快：请求刚报告、进程还没连上来时，最多等到报告后 3 秒。没有等待者时（其他 agent、旧配置）才核对屏幕后按键。Claude 自己拦下的命令只出现在 `PostToolBatch` 里，所以也装这个 hook，据此撤掉手机上的卡片；它不能是 `async`，否则可能晚于下一个权限框到达。同时开着几个弹窗时按 id 各自处理，一个结束只撤它自己的卡片。
     - **派出去的 Claude 先问派单方**（`referral.rs`，默认关）：配置 `[approvals] ask` 列出的窗口，派出的 Claude 要权限或提问时先收到一行提示，走输入框之外的投递，送不进就算问不到。提示里只有窗格编号、请求编号、工具名和字数，没有被派的 agent 能改的文字。派单方用 `axon approval show` 看全文，再选 `deny`（带理由，被派的继续干活）、`answer`（答提问）或 `ask-user`（附不超过 300 字的判断转给用户，只能附一次）。**没有「允许」**：接口里没有这个动作，`approve` 对派单方的允许也会报错。
       - **派单方处理期间用户看得到，也可以直接点**：卡片照常进会话页和快照，谁先决定都算。只是不提醒：不发 `approval.requested` / `question.requested`，不推送，不计未读；对外的会话状态报 `running`，因为桌面端和手机端（收起来的子 agent）一见到 `waiting` 就会弹提醒。`referrals::as_told` 只改对外的说法，库里仍是 `waiting`，投递和按键判断照旧。转给用户时补上这些。
       - 派单方按未完成的派单认，不按谁开的窗口认：派单命令必须是在它自己的窗格里跑的（窗格外自报的不算），只有一个发出方，启动实例没变，它自己不在替别人干活、也没停在等用户的地方。没结清的旧派单不一定还在做（`present_work`）：下面三种都不再算：同一频道在它送达之后（同一秒不算）又有这个窗格的回报，不管写的是哪个编号，但发送失败的不算；看门狗报过空闲或退回 shell，从那时起已满 1 小时，不管之后有没有动静；送达已满 24 小时。没写编号的回报也不算，因为库里没有记它是哪个窗格发的。只有一个发出方时也按这个判断，去掉以后没有派单方可问，就直接告诉用户。刚报空闲的仍算在做，它可能在等自己派出去的 agent。宁可多问派单方一次，也不要一条旧派单让这个功能长期失效。看门狗不受影响：没通知到发出方的，照样看着。命令行按进程所在窗格认身份，跨机时由派单方所在节点担保。被派的一方或派单方的机器没有 `auth_token` 时不启用：那里任何 agent 都能调用用户的接口去允许。
       - 先确认 hook 进程在等，再写下「给谁」，然后才送提示，所以派单方收到就能动手。派单方的决定只经这个进程交回，**绝不按键**；进程不在了就报错，并马上告诉用户。
       - 到时间（默认 45 秒，最多 90）、派单方不在、对方节点太旧、没有等待回答的进程、内容超过 64 KiB、daemon 重启，都直接告诉用户，和没开这个功能时一样；那一刻用户正在提交的，提交没成就马上告诉，不等到时间。之后派单方仍可拒绝或回答，直到用户决定；还没附过判断的，也可以用 `ask-user` 补一次，加在同一张卡片上，用同一条 `timeline.append` 换掉旧的，不再发 `requested`，不再推送。Claude 2.1.281 起，跳过权限时危险 `rm` 的弹框自己有 2 分钟倒计时，到点就拒绝，派单方用掉的时间也算在里面，所以默认只等 45 秒。
       - 转交记录和请求写在同一个事务里，结果也和请求的结案同一个事务，按会话、运行、请求三个编号一起认。用户的任何决定，包括在终端里直接点的，都会发一行给派单方，没真正问到的派单方除外；`show` 也打印结果。终端里点的分不出允许还是拒绝，只说已在终端处理。有两个几十毫秒的窗口接受现状：终端里刚处理完、hook 刚结束而 Claude 还没上报时，派单方的决定会让用户多收到一次随即作废的提醒；终端里刚点了允许、hook 还没断开时，派单方的拒绝会记成结果，而实际执行的是用户点的允许。
       - 判断写进卡片现有的 `summary`（提问是 `title`），跟在工具名后面，写明是派单方的话；派单方拒绝或回答的，卡片标题也写明，手机端不用改。Write、Edit、MCP 这类工具的卡片带上内容，每项最多 2000 字、合计 6000 字，省了多少写在末尾；命令不截断。控制字符、双向字符和看不见的字符一律由 `visible()` 写成 `\u{…}`，提问的卡片也是；交回答案、核对屏幕时用 `as_put` 换回原文，因为 Claude 只认原文。
       - 派单方的回答用「拒绝」加说明交回，不用 `updatedInput.answers`：后者 Claude 会写成「The user answered」（2.1.358 实测），等于冒充用户。说明以 `[axon] dispatch=… from=…` 开头，和送任务的那一行相同，被派的能对上是谁在说话；写明是写任务文档的 agent、不是用户，并说出依据：是用户设置了先问派单方，它只能拒绝和回答，不能允许。同样的话还会以「Follow-up to your running task」再给一次：工具结果里替别人说话的字，agent 有理由不信。它不是提示词，而是**附注**：决定之前先交给 Claude 的插件（`inbox.ts`），插件在 `tool.call` 里等到含有那段说明的失败结果，再作为这次调用的 `context` 附上去；回合结束就丢掉。所以它只在同一回合里、紧跟着那条结果被读到，没法把已经停下的 agent 叫起来。daemon 先看回合，已经结束的（例如后台的子 agent 在问）不发。旧插件会把它当提示词，所以插件要用环境变量 `AXON_INBOX_NOTES` 说明自己认得，daemon 才交给它；用环境变量而不用参数，是因为插件比程序新时，旧程序会拒绝不认识的参数。附注写明不是新任务、做过的不再做、不用另外回报，`axon-dispatch` skill 里也写了。回答的文字按提问的顺序列出，带上问题，并经过 `visible()`，因为选项是被派的 agent 自己写的。附注送不到就算了，工具结果里已经全有。
       - `referrals` 表：请求全文和说过的话在有结果 7 天后删掉，谁问了谁、什么工具、结果怎样留 90 天，启动时和每小时清理，关掉功能后也清。`axon approval log` 本机谁都能看，只列后面这些；全文只有当事的派单方，和在没有 agent 的终端里的用户能 `show`。同一个系统用户的进程本来就能直接读数据库，这里防的是顺手看到，不是隔离。
       - 这张表和索引一样用 `IF NOT EXISTS` 建，不算迁移，旧版本仍能打开数据库。但旧版本不认识 `[approvals]`，退回去之前要先从配置里删掉，否则起不来。
     - **agy 与 codex 用自带的命令**（`courier.rs`），不需要等待者。agy：`agy agentapi send-message <会话> <消息>`，空闲时开始新回合，干活中只送回报。它需要的地址和令牌 agy 只给自己 agent 运行的命令，所以这时 `axon` 的任何子命令都会先 `POST /internal/inbox/agy` 报到。只认前台那个 agy 自己会话里运行的命令，地址必须是本机；令牌只在内存里，agy 或 daemon 重启后要重新报到。codex：在会话文件所在的 `CODEX_HOME` 下运行 `codex queue --thread <会话> --message <消息>`，只在空闲时送。
     - **不送进旧会话**：用户用 `/clear`、`/new` 离开的会话，两家仍照收不误，hook 也不会马上告诉我们。所以送之前先看那个进程此刻打开的文件（agy 的 `presence/*.lock`，codex 的会话文件和写锁），只有明确是同一个会话才送，否则走输入框。codex 会一直开着离开的会话，所以 `/new` 之后不再直送，直到它重启。
     - **codex 的共用进程**：codex 默认让所有终端共用一个 `codex app-server`，hook 由它运行，说不出是哪个终端的；它环境里的 `AXON_*` 只是碰巧启动它的那个面板。所以按父进程认出这种 hook 并忽略，面板没有状态，不去猜。要有状态，用 `codex --no-daemon` 启动。daemon 自己恢复的（重启后恢复、从历史恢复）会加上这个参数，本机的 codex 不认识时不加（`own_codex.rs`）；历史里显示的命令仍是 `codex resume <id>`，因为旧客户端和旧节点只认这一种，daemon 启动它时再加。用户或客户端自己写的命令不改。
     - **codex 的子代理**：它的 hook 带着主对话的 `session_id`，但 `transcript_path` 是它自己的文件，另有 `agent_id`（`Interrupt`、`Stop` 的格式里没有，改看文件头的 `session_meta`）。只收它的工具、审批和提问，用来开关弹窗；文件、目录、状态、预览都不取自它。旧版本写错的文件在 daemon 启动时改回，早于第一次读取。找不到主对话的文件就保持原样。每个 hook 只判断一次是不是子代理：先看 `agent_id`，再比文件名里的 id，都说明不了才读文件，读到的 id 补进 hook。子代理的工具只有关掉了它自己的弹窗，才让等待中的主对话继续；daemon 重启后不知道有哪些弹窗，那时不动状态和待审批。
     - **agy 的子代理**：每个子代理是单独的会话，所有 hook 都会运行，`conversationId` 是自己的，`rootConversationId` 是主对话的；`/new`、`/fork` 之后两者相同，所以照常跟过去。子代理的 hook 只改后台任务列表里它自己那一项，不改主对话的其他内容。
       - **谁说了算**：报告过的子代理在不在干活，只看它自己的 hook（`report_subagent`）。日志读得晚，子代理发来的消息也不一定是最后一句，所以日志只给它起名字；主对话明确说停掉它时除外。`Stop` 带 `fullyIdle: false` 是在等自己的命令，不算结束；出错或取消算结束。
       - **对外的状态**：agy 等子代理时先结束自己的回合（`Stop`，`fullyIdle: false`），完成压着（`deferred_done_at`），之后被消息叫醒。库里存它自己的状态 `idle`，所以消息马上送到，打断也和空闲时一样。有子代理在跑时**对外说** `running`（`axon-dispatch` 的 `subagents.rs`，做法同 `referrals::as_told`），只看库里的内容，不看时钟。
       - **结束**：子代理结束后仍算在跑 5 秒，因为它还可能叫醒主对话；最后一个也过了 5 秒，就推完成。只有主对话的 `Stop` 带 `fullyIdle: true` 时提前全部结清。它的其他 hook 不结清，被叫醒也不：它可能马上又以 `fullyIdle: false` 结束，那时会先显示 `idle`，完成要等 10 分钟。漏掉的结束：2 小时没有报告就放弃；daemon 重启后没报告过的，主对话等 10 分钟后放弃，不在等时也是 2 小时。
       - **晚读到的话**：步号早于最近一次模型调用的内容是晚读到的：回复不算结尾，用户的消息不会让已结束的会话又变成 `running`，不管那次调用结束没有。用户的消息总在它引发的调用之前。回退（rewind）之后，下一次调用的步号也退回去，所以仍然成立。
     - **不算用户的输入**：这样送到的消息也会触发 agent 的「收到提示词」报告，但输入框没有动过，所以不改动草稿和菜单的记录。
     - **没送成时**：只有命令自己说明没送出才退回队列，此后 60 秒这个进程改走输入框；超时、被杀掉或回答含糊都记为 `unknown`，不重发，并通知派单方。
     - **专用退出码**：Claude 见到退出码 2 就会醒来，而旧版 axon 遇到不认识的参数也返回 2。所以 `axon` 用 42 表示有消息，由 `axon-hook.sh.wait` 换成 2，其他一律换成 0。
     - **送出后先等它开工**：agent 空闲时收到消息后，要过一会儿才报告自己在干活。这段时间不再投递下一条，直到看到它动起来，最多 15 秒，否则 `queue` 模式的任务会插进刚开始的回合。
   - **`unknown` 的收尾**：领取编号是 UUIDv7，自带开始投递的时间，重启后仍可核对。此后若 agent 的 hook 或会话文件里出现原文，记为 `delivered`；若输入框里已发出别的内容，且 agent 此后连续空闲 5 秒（它自己的队列里不会再有），说明原文已被清掉，从队列移除并放行，回执仍是 `unknown`，**不重发**。看门狗提醒没有这种凭据，agent 空闲后再等 60 秒即放弃。
   - **底层注入**：直接向 `axon-shim` 持有的 PTY `master_fd` 写入 bracketed paste（`\x1b[200~<pointer>\x1b[201~`）+ 延迟 `\r`，**无 997 字节限制、无 `copy-mode`、零 paste-buffer 污染**。
   - **回执**：返回真实状态（`delivered` / `queued` / `pending_owner` / `blocked_waiting` / `pane_not_found` / `peer_offline` / `rejected_self` / `unknown`）+ `dispatchId` + `targetInstanceId` + 目标门禁快照。
3. **无双向 SSH 依赖的对称回信**：
   - `axon reply <target> <channelId|doc_path> "DONE: ..."` 先校验 `## Report` / `## 回报` 与状态头，经双段 Peer API 直投发起机（离线则入 `reply_outbox` 自动补送），无需 `--reply-host`。
4. **Dispatch Watchdog（防卡死傻等监督器）**：
   - 发起方依然 **0 轮询、0 token 浪费**；由两端常驻 `axon` 联合监测 5 类异常并自动回敲 `BLOCKED: [watchdog] ...`（附带限长脱敏的最后 20 行现场）：
     1. **进程崩溃 / OOM / 退回裸 shell**：`axon-shim` 退出即写入退出记录，目标机通过**主动 Push Watchdog 告警 RPC** 秒报发起方（不依赖 15s 心跳轮询）；退回裸 shell 做持续复核防短时子 shell 误报。
     2. **干完忘调 `reply`**：状态由 `running` 回到 `idle`/`done` 超过宽限期（默认 `--idle-grace 30` 秒）且本轮仍无已落盘确认的 `## Report`（回报已落盘但通知仍在排队时不再误报 `IdleWithoutReport`）→ 主动 Push 唤醒发起方。
     3. **卡在权限确认框 / 提问弹窗**：停留 `waiting` 超过阈值（默认 3 分钟）→ 推送到 Nekox（iOS / macOS）提醒人工确认，并通知发起方正在等待审批。
     4. **API 假死 / 死循环无响应**：投递后起算，PTY 零字节输出且 transcript 零写入超过 `--stall-timeout`（默认 5 分钟），或超过总时长 `--timeout`（总期限不被输出续期）→ 自动唤醒并附最后 20 行现场。
     5. **远端离线 / 重启**：发起方本机 `axon` 通过 Peer 心跳超时先标 `peer_unreachable`，待重连或 `boot_id` 变化对账确认后再触发告警。
   - **等自己的后台命令不算卡住**：回合已结束、但它启动的后台命令或子代理还在跑时，不报空闲也不报假死，命令结束后重新计时；`--timeout` 的总期限照常。连续等了 1 小时仍没结束，按假死提醒一次（可能是忘了关的服务，或漏记了结束）。同一发起方派给同一面板的几个任务，只有最新的、还没有回报的那个报空闲、假死、等待和退回 shell。回报会一并结清同一频道、同一收发双方更早的任务。
   - **防误报、去重与发起方保护**：按 `(dispatch_id, kind)` 持久化去重并单独跟踪送达 ACK（取代单一 `watchdog_notified_state`）；若发起方 pane 当时处于 `waiting` 或离线，告警先暂存发起方 inbox 待安全后投递，严禁递归派单死循环。

#### 平面 C：Nekox v1 兼容客户端平面（`/v1/*` + `/v1/ws`）
- 严格遵守 `SiliGo/PROTOCOL.md` v1：
  - 所有 JSON 字段严格 `camelCase`，空数组返回 `[]`（不得为 `null` 或省略），所有 Swift `Codable` 非可选字段始终显式输出。
  - `GET /v1/events?after_seq=<seq>` 返回 `{ events, latestSeq, minRetainedSeq, hasMore, resyncRequired }`；WS 补发遵循「先订 live → 启动 writer → 分页追赶至固定水位 → 去重切实时，溢出显式下发 `seq=0` 的 `resync.required`」。
  - `agentSessionId` 与 `mediaId` 均编码 Owner 节点前缀（如 `<owner>:<uuid>`），确保任意入口都能精确定位与转发；远端媒体保存失败绝不回退写网关本地路径。
  - 保留旧版 `/v1/ws` JSON 终端帧（`terminal.*`）与 `/v1/machines/{id}/tmux/**` 兼容路由，但**仅映射到 `axon` 托管的原生对象，绝不发现或接管用户自有 `tmux`**。
  - 配对 URI：`axon pair` 输出 `nekox://pair?url=...&token=...&name=...`，iOS 要 1.0.4 以上。Axon 自己不读配对 URI。推送给 Bark 的跳转仍是 `siligo://session/…`，因为 iOS 1.0.3 只登记了这个 scheme。
- **多入口 failover**：客户端可配置 2–3 个在线 peer 地址作为入口；当前入口宕机时切换入口并执行重新 `bootstrap` + 重订阅。
- **跨端状态与独立推送**：
  - `unreadDone` 由 Owner 维护单调 `done_rev` 与 `read_through` 比较派生，命名/置顶按字段版本补丁合并，防止离线重连吞掉新未读。
  - 一轮结束的推送正文是这一轮 agent 最后说的话。claude、codex、pi 用结束 hook 自带的 `last_assistant_message`；agy 的 hook 没有正文，但 `PreInvocation` 的 `initialNumSteps` 给出这次模型调用在会话文件里的起始步号，推送最多等 5 秒，直到 watcher 读到该步号之后的回复（丢了 `PreInvocation` 就取上一轮之后的下一条）。等待不读文件，不比较时间，只拖住同一会话的推送。没有或拿不准时是「已完成」，被打断是「已中断」，不会显示上一轮的话。
  - 每个结束 hook 就是一次结束，各推一次。只在会话文件里看到的结束是后备：最多等 5 秒，hook 来了就丢掉；后面又有文字或工具，说明 agent 还在干活，也丢掉；否则推送，下一轮已开始时立即推。hook 之后才读到的同一句不再推。拿不准是不是同一次结束时，推。这些在 `runtime/reply.rs`，只存内存，不参与会话状态的判断。会话空闲后的 `preview` 也是 agent 的话，只在有新内容时改。推送正文去掉 Markdown 标记，`preview` 保留。
  - 只有确定没发出去的推送（DNS、TCP、TLS 或连接超时）5 秒后补发一次，条件与第一次相同，另外请求要仍未处理，会话没有进入下一轮（数的是 hook 报告的提示，不数晚读到的会话文件）。结果不明、4xx、5xx 都不重发。
  - `devices` 按字段版本化 + 撤销墓碑跨 peer 同步；设备登记的 `muted` 是设备级静音，与会话的 `muted` 互不影响，登记的返回用 `mutedHosts` 列出已确认对该设备静音的节点（旧版节点不在其中，客户端对其会话仍需逐个静音）；每个节点配置同一套 APNs `.p8` / Push Relay / Bark 凭据，什么都没配时走项目的中转（`deploy/push-relay`，不带口令，`push_relay_url = "off"` 关闭），仅权威状态迁移按 `(agentSessionId, eventKey, deviceId)` 去重触发推送，并同步带短 TTL 的设备前台租约避免重复打扰，自动清理 `DeviceTokenNotForTopic` 失效 token。

#### 可选适配器：Nekox 本地原生 Tab 桥接（`/internal/adapter` 仅限私有 Unix Socket）
- 后台 `axon daemon` 无法直接持有 `Nekox.app` 进程里 `⌘T` 纯本地临时 Tab（不经 `axon-shim`）的私有 PTY master fd。
- `/internal/adapter` **仅监听私有 Unix Domain Socket**（目录 `0700`、socket `0600`，校验对端 UID），直接复用该已认证双工连接做双向控制（**取消任意路径 `callbackSocket`**）；注册携带连接代次 `leaseGen` 与每 surface 能力声明（`canInput`/`canPeek`/`canResize`，不支持 native 杀树），GUI 断开即自动撤销全部关联 surface。
- 登记时可带 `capabilities`（目前只有 `desktop`，一种能力同时只归一个 adapter）。`GET /v1/health` 的 `adapterCapabilities` 说明 daemon 支持哪些；旧 daemon 没有这个字段，见到 `capabilities` 会断开。登记后 daemon 可在同一条连接上发 `invoke` / `cancel`，adapter 回 `result`，单条消息上限从 1 MiB 放宽到 12 MiB。同一连接重新登记并去掉某种能力时，它的在途调用立即以 `disabled` 结束，迟到的 `result` 被忽略。待发消息有上限，满了回 `busy`；一条消息 10 秒写不进去就断开。Axon pane 和无头 worker 里的进程不能登记（403）。
- **调用路径**：`axon mac` → 本机 `/internal/invoke` →（跨机时）`/peer/v1/invoke` → adapter。发起节点按 PID 祖先链认出调用者的 pane，认不出就拒绝；`caller` 随已签名的正文过去，目标节点核对它属于发来请求的 peer。Axon 不解析也不保存内容，允许与否由 adapter 决定。
- **不重试**：调用一旦发出就不会再发。同一 `id` 只执行一次；连接断开、超时或 daemon 停止时回 `unknown`。调用方断开时，请求在沿途每个节点被丢弃，最后一个节点发出 `cancel`。

### 2.3 `axon-mux` 纯原生架构（`NativePtyBackend` / `axon-shim`，与用户 `tmux` 完全隔离）

**产品边界决策（已拍板）**：`axon` **只管理自己拉起的 `axon-shim` 原生会话，绝不自动发现、不接管、不干涉用户在 `tmux` 里启动的任何会话**。`Mux` trait 保持干净可扩展（未来若需要 opt-in 兼容后端再以独立插件引入），但 Phase 1–2 不实现 `TmuxBackend`。

- **两大日常入口（零嵌套 `tmux` 冲突）**：
  - `axon run <cmd>`：在任意 shell 或 `tmux` 窗格内启动独立保活的 `axon-shim` 并自动 raw-mode `attach`；关窗格或按 `Ctrl+]` 后 Agent 继续存活。
  - `axon attach <target>`：在任意终端 / SSH / `tmux` 窗格里临时接手查看/操作任意 `axon` 会话，按 `Ctrl+]` 无损退出。
- **不在 `tmux` 里热迁移老进程**：用户自己在 `tmux` 里启动的既有会话保持原样留在 `tmux` 中，与 `axon` 完全隔离。

#### 逻辑层级与物理保活解耦：`Host → Session → Window → Pane`

为了在 macOS `Nekox.app` 与日常命令行中保持与 `tmux` 完全一致的组织心智，同时不让 `axon-shim` 变重，采用**逻辑树与物理 PTY 解耦**设计：

- **`Host`**：一台运行 `axon daemon` 的机器（`node_id`，禁用 `local`/`native`）。
- **`Session`**：逻辑工作区/项目分组（`workspace_session_id`，对应 `Nekox` 侧边栏分组树）。
- **`Window`**：逻辑标签页容器（`window_id` + 乐观锁 `revision`），持有一棵原生 `SplitTree`。
- **`Pane`**：原子执行单元（`pane_id`），每次拉起绑定唯一不可复用的 **`instance_id`（UUID）**，严格 **`1 Live Pane = 1 axon-shim + 1 PTY`**（独立于 `agent_session_id` 与 `provider_run_id`，重命名/跨窗移动不改变身份）。

`Session`、`Window`（含 `SplitTree` 与 `revision`）及 `pane_instances`（`creating → live → closing → exited` + `operation_id`）全部持久化在 `axon daemon` 的 SQLite 中；先持久化意图再执行外部 spawn/kill，启动时与 shim 运行目录双向对账，关闭最后一个叶节点显式走关窗操作。`axon-shim` 始终只管自己那一个 PTY（保持 ~400–600 行零业务逻辑）。

**Session 随最后一个窗口结束**（与 `tmux` 相同）：关窗口、程序自己退出、关整个 session，都在同一个事务里让它从快照和拓扑中消失，并发出 `session.closed`。规则只有一条，写在 `tree.rs` 的 `IS_OPEN`：有没关的窗口，或有持久化的 agent（正在运行、等着恢复、恢复失败待重试），或还从没有过窗口，就算在；否则就是没了。

- 只看窗口有没有关，不看进程：daemon 刚启动、shim 还没连上时窗口没有关，所以 session 不会消失。机器重启时先结束所有窗格，再决定哪些 agent 要恢复；这两步之间靠持久化记录留住 session。
- **数据库的行不删**，也没有清理步骤：旧的空 session 按同一条规则直接不再列出。关掉的窗口用外键指着它，历史、未读和搜索还要用；误判也不丢东西，窗口一来它就回来；退回旧版 Axon 时，看到的和以前一样。
- 客户端拿着旧编号开窗口：同名的 session 只有一个开着，就进那一个；否则旧的回来，编号不变，并发出 `session.created`。用同一个名字新建时，也是最近关掉的那个回来，所以模板和客户端记住的编号一直有效。手机按名字操作，关掉之后和以前一样返回 404。
- `session.remove` 说的是 agent 的对话，不是这里的 session。
- 别的主机不自己解释 `session.closed`，收到后向它的主机现要一次（关窗口的事件本来就要问，同一批只问一次）。程序还没确认退出时对方的快照不完整，窗口和 session 一起保留，之后一起消失。所以客户端收到 `session.closed` 后马上读网关的拓扑，可能还看到它，同时 `snapshotComplete` 是 `false`；要以完整的快照为准。

1. **`NativePtyBackend`（唯一主力后端）**：
   - 采用 **`axon-shim` 单会话保活模式**（类似 `containerd-shim` / `shpool`）：
     - 每个会话对应一个极薄（零业务逻辑）的 `axon-shim` 子进程，自行 `setsid` 脱离控制终端与继承 FD，独自持有 POSIX PTY / Windows ConPTY（`portable-pty`）的 `master_fd`。
     - **服务重启生存保证**：Linux `systemd --user` 单元必须显式配置 **`KillMode=process`**（禁止默认 `control-group` 团灭同组 shim）；启动子进程前**强制清理外层 `TMUX`/`TMUX_PANE`/`SILIGOD_*` 环境变量**防止串台旧系统，并注入 `AXON_PANE_ID`/`AXON_INSTANCE_ID`/`AXON_SOCK`。
     - **私有运行目录与单控制代次握手**：shim 监听 `~/.local/state/axon/shims/`（`0700` 目录、`0600` socket），连接校验对端 UID（`SO_PEERCRED`/`getpeereid`）+ 凭据；握手交换 `(protocol_range, boot_id, pane_id, instance_id, child_pid, child_start_time, output_offset, control_gen)`。shim 只接受最新 `control_gen` 控制写入，旧连接自动淘汰；进程退出时持久化退出记录（含退出码与末水位）直至 daemon 确认 ACK。
     - 内部维护**有界环形字节缓冲**（默认 2–4 MB 上限，退出立即释放）+ **轻量无头 `vt100` 屏幕快照**。明确能力边界：**实时流原样透传 Kitty 图片、OSC 8/133 与全部现代终端序列；断线重连 `HydrateSnapshot` 负责恢复双屏文本、光标与终端模式，Kitty 图片重连降级且绝不重放带副作用的 OSC 52 剪贴板写入**。
     - **进程树安全回收**：Linux 结合进程组 + `/proc/<pid>/stat` 启动时间防 PID 复用，macOS 通过 `sysctl`/`ps` 获取进程启动时间复核，绝不凭陈旧数字 PID 盲杀。
     - **三个关键实现不变量（~400–600 行纯 Rust，零业务逻辑）**：
       1. **原子快照切点与模式还原**：shim 在单一串行循环中处理 PTY 读、`vt100` 更新与 resize，在完整 UTF-8 / CSI 解析边界同时取出 `(instance_id, geometry_rev, end_offset, screen)` 并挂接订阅者，仅放行 `offset >= end_offset` 的后继字节；导出 DEC 2026 原子帧时同步还原终端模式（alternate screen、bracketed paste、mouse tracking、application cursor）。
       2. **慢客户端背压防卡死**：采用有界通道；订阅者出现 `Lagged` 或环覆盖时绝不阻塞 PTY 读循环，而是置位 `needs_rehydrate` 并在排空后自动补发一帧最新 `HydrateSnapshot`（与用户主动 `Pause`/`Resume` 语义完全分离）。
       3. **Owner 统一尺寸、交互写与查询仲裁**：`isOwner` 只是客户端申请，由 Owner 节点统一仲裁单一交互租约 `(lease_gen, granted_owner)`——**交互 `Input`、终端查询应答与 `Resize` 均绑定 `(conn, streamId, instanceId, leaseGen)` 并在入队前与执行前二次校验**，`leaseGranted=false` 或失效 `leaseGen` 一律拒绝（零字节落盘 PTY）；**任何非 owner 客户端（含单屏旁观者）绝不触发 `TIOCSWINSZ`**；仅当前交互 owner 回送终端查询应答，无交互端时由 shim 保守代答，暂停或断线即释放租约。
     - **为何不直接修改 `tmux` C 源码**：小改（如改 `%output` 为二进制）仍甩不掉 `tmux` 内部的 `PTY → input_parse() → VT 状态机 → 再合成` 双层 VT 模拟及查询应答拦截；且会背上长期维护私有 C fork、每台机器手动编译分发自定义 `tmux` 的运维债。
2. **为什么不实现 `TmuxBackend` / 不耦合 `rmux-sdk 0.11.x`**：
   - 砍掉 `tmux -C`、DCS Kitty 解包、`TerminalQueryResponseFilter`、`TmuxLayoutParser`、`copy-mode` 门禁后，M2 复杂度骤降，彻底远离双层 VT 模拟与独立 `Esc` 被吞等历史坑。
   - 同样不强耦合 `rmux-sdk 0.11.x`（规避 `#276` 300–400MB 内存滞留、`#277` Linux `pane_current_command` 报空、`#272` 背压及 wire version 漂移）。
   - `Mux` trait 保留清晰抽象；若未来有外部需求要接管 `tmux`，可作为独立 opt-in 插件挂载而不影响主力代码。

### 2.4 休眠（`sleep.rs`）

休眠只结束 agent 的进程，窗口、最后一屏和对话都留着；打开窗口或来了消息就用原来的对话重新启动。`axon sleep` / `axon wake` 手动执行，`axon sleep --auto` 自动执行，默认关。

- **拿不准就不睡**：在干活、等回答、输入框里有字或不能确定是空的、有后台任务、有没做完的派单或排队的消息、正显示在某处、没有可靠的会话编号、看不出启动参数，都不睡。手动休眠被拒绝时说出原因。
- **入睡**：先记下「正在入睡」并通知所有客户端盖住终端，等 1 秒，再查一遍，然后才结束进程。这 1 秒里 agent 还活着，任何按键、消息、打开窗口都取消入睡，按键照常写给它。
- **在用和显示**：按键、消息、agent 在干活、有人正看着，都算在用，只是连着不算。是否正显示由每条终端连接自己报：订阅时带 `hidden: true`，之后变了就发 `Shown` 帧（见第 7 节的帧表）；服务端认不认这个帧，看 `StreamState` 的 `hearsShown`。没报过的（旧版 Nekox、`axon attach`）当作正在看。手动休眠的请求和这个帧走两条连接，请求可能先到，所以手动休眠最多等 1 秒，到时还有人看着才拒绝。
- **按键不等数据库**：会改变权限模式的键（Shift+Tab 等）先记在内存里，照常立刻写给终端，再到后台入库；入库之前不休眠。守护进程正常退出时留一个记号，启动时没有这个记号，就当作之前的模式都不确定。
- **agy 的模型和规划**：agy 的对话只记每次是哪个模型答的，Orchestrator 下那是规划和执行两个模型轮流。所以入睡前从这个进程自己的日志里读用户选的是哪个，按 `agy models` 的清单换成编号，唤醒时用 `--model` 给回；读不到、最后一行写乱了，或清单里没有，就不睡。同一秒启动的几个 agy 共用一份日志，后来的会清空它，之后互相覆盖；所以日志里写的进程编号不是它自己，或启动后 20 秒内说了不止三次选的是什么，也不睡。Axon 自己跑 `agy models` 时不写这份日志，因为它正好在有 agy 启动时跑。agy 刚起来、模型配置还没发给后端时，已经有输入框了；这时到的消息会由内置的 Orchestrator 来答，用的不是用户自选的规划和执行模型，界面上看不出来。所以醒来后等日志里说满三次、再过 1 秒才算就绪（日志少了一行时等 6 秒），最多等到启动后 20 秒。新开的 agy 也一样：启动不到 20 秒又没配好时算「还在启动」，消息留在队列里，经输入框和不经输入框的两条路都不送，配好后立刻送。超过 20 秒的不看日志。用户在终端里打字不经过这里。Orchestrator 每轮都自己用 `exit_plan_mode` / `enter_plan_mode` 交接，这不算用户改了模式，但只限这个进程从启动起选的一直是 Orchestrator、启动参数里又没有 `--mode plan`；其余情况见到这两个工具仍不睡。规划和执行各用哪个模型是 agy 的全局设置，休眠期间改了，醒来就用新的。
- **子进程**：只放行认得出的辅助进程，也就是 agent 自己的配置里写明的 MCP server 等。真实的参数要和配置逐个相同，不按空格拆；配置写了路径的要是同一个文件（相对路径按进程自己的目录化成绝对路径），只写了程序名的，第一个参数要正好是这个名字；配置里含变量的不算认得出。语言服务器也一样，只看名字不算。npm 版 Codex 的启动脚本再启动的本体，要在同一个发布者的包里、参数完全相同才算 agent 自己。Codex 跑代码用的 `codex-code-mode-host` 要就在正在运行的那个 Codex 旁边、由它直接启动、参数是固定的那一种；共用的 `codex app-server` 不算，别的终端可能在用。Axon 自己等消息的 hook 要参数都认得，脚本要是 `axon setup` 写的。改了自己标题的进程、启动器（`npx`、`uvx` 等）和 server 自己再启动的程序（例如浏览器）都不算，有它们就不睡。
- **环境**：唤醒前在 agent 的目录里重新读一次 shell 的环境，和休眠时比较。变了或读不到都不自动唤醒，界面写明变化；用户针对这次变化确认（`despite` 带上它的编号）才放行一次，又变了就要重新确认。不存校验值的变量，确认只在这次守护进程运行期间有效。
- **打的字**：Axon 不存。睡着时和刚醒、还没有输入框时，没有可以写的终端连接：连接等到输入框出现才接通；agent 醒来先问问题，或 20 秒还认不出输入框，也接通，让用户自己看。HTTP 按键接口唤醒它，并返回可以重试的 `agent_starting`，不假装成功。
  - 客户端把这段时间打的字留在自己这里，接通后先问 `POST /v1/panes/{key}/box`（带这条连接的 `instance` 和休眠时的 `conversation`），得到 `takesText: true` 才从同一条连接发。只有同一次启动、同一个对话、输入框是空的、上面没有问题时才是 `true`；有一处不能确定就是 `false`，没有对话编号的请求直接拒绝，字都留给用户自己处理。回答只代表那一刻，服务端不记任何东西。
  - 这些字用 `ConfirmedInput` 帧发，收到 `InputWritten` 回执客户端才删。断线，或从排队算起 10 秒没有回执，就标成「可能没有送到」留给用户，不自动重发。已经发出的那段单独记着，之后按的退格不会把它从留给用户的内容里删掉。
- **消息**：照常在数据库里排队，醒来后送达，不丢也不重复。醒来时还没有输入框、用户就把 agent 退出了，露出来的 shell 归用户，不结束它；等着的消息不写进去：派单的回执变成 `pane_not_found`，聊天消息发 `queue.status` 事件，并推送一条「没有送达」（几条一起只推一条，照样遵守静音）。
- **认对话**：凡是知道的当前会话编号都优先于启动参数，有一处不同就算换了对话。
- **更新与回退**：更新还可能退回旧版时，不休眠也不唤醒，发给睡着的 agent 的消息等更新结束才收下，这段时间也不接通睡着和正在唤醒的终端。有 agent 在休眠时，数据库的 `user_version` 加 1000，不认识休眠的旧版本会拒绝打开它，数据不会丢；全部唤醒后恢复原值。
- **已知限制**：
  - 密钥类变量（`*_API_KEY`、`*_TOKEN` 等）只比较有没有，值变了发现不了，因为连校验值也不存。决定账号和服务地址的变量存带密钥的校验值；本机没有配置任何密钥时，这些变量也只比较有没有。
  - MCP server 自己启动了子进程，这个 agent 就不会休眠。共用 `pi-intercom` broker 的 pi 也不会。
  - 读环境用的是没有终端的 shell。休眠期间新加的、只在交互终端里才生效的账号变量（例如写在 `[[ -t 0 ]]` 里），比较时发现不了。
  - 用 `npx`、`uvx` 等启动器启动 server 的 agent 不会休眠，手动也不行。
  - pi 启动后会盖掉自己的命令行，看不出带了哪些参数。Linux 上的 pi 都不会休眠；macOS 上只有不带参数的可以，醒来后不能再睡第二次。
  - 唤醒时打的字只在 Nekox 的内存里，关窗口或退出 Nekox 就没了。
  - 参数留不全就不睡：解释器带了自己的参数（如 `node --max-old-space-size=…`）、要带值的选项后面没有值。
  - 用 Node 写的语言服务器（如 pyright）在 Claude 插件里只写了程序名时认不出，开着它就不睡。
  - 直接敲 `codex` 启动、又不经过 npm 脚本的 Codex，命令行里没有路径，跑着 `codex-code-mode-host` 时认不出，就不睡。
  - 手机 1.0.4 的终端页会唤醒睡着的 agent（一次订阅最多启动它一次；别处正在唤醒就等那一次的结果，最多 40 秒，隔着电脑 10 秒），但在接通之前会丢掉按键，通常一两秒，最多约 20 秒。
  - 盖子超过 1 秒才到、而那时按键正在路上，按键会丢；它不会写给下一次启动的 agent。
  - `box` 的回答和写入之间有空隙：这时别的电脑打了字、弹出问题或 agent 退出，字会落在那里。
  - 用 `axon attach` 接上、只看不打字的窗口不会休眠。
  - 手动装回不认识休眠的旧版本之前，要先唤醒所有 agent，否则旧版本起不来。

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
            └── axon-mesh  (Peer Mesh + Nekox Control/Data Plane + Nekox v1 REST/WS + TLS + Push)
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
# 注：axon 仅管理自身 axon-shim 原生会话，不自动发现或接管用户自有 tmux 会话
tls_cert = ""                        # 可选：启用原生 HTTPS/WSS + 热重载
tls_key = ""
public_url = ""                      # 可选：用于 nekox://pair 二维码
question_answer_mode = "native"      # native | escape
allowed_workspaces = []              # 可选：限制本地 POST /v1/channels 与文件上传的工作区根目录（默认空 = 不限目录）
cpu_priority = true                  # 机器忙时先保证打字：面板里的命令让着终端（Linux 需由 systemd 启动；macOS 改完用 axon service restart 生效）
```

用户会看到的文字（推送、审批与提问的结果、命令和模型的说明、`WAIT:` / `BLOCKED:` 通知、headless 报告）有中英两种：

```toml
language = "zh"                      # "en" | "zh"；不写时按系统语言，以 zh 开头用中文，其他用英文
```

- 系统语言依次看 `LC_ALL`、`LC_MESSAGES`、`LANG` 里第一个非空的；macOS 上三个都没有时看 `AppleLanguages` 的第一项。daemon 启动时定下来，日志写一行，`axon service status` 会显示。
- 每台机器用自己的设置，发出去的是写好的文字，接口没有字段说明语言。
- 文字集中在 `crates/axon-proto/src/words.rs` 和 `words/commands.rs`，其他地方出现中文串测试就会失败。代码不按这些文字判断逻辑；只认不写的词（旧记录、agent 自己的输出）在 `words/known.rs`。
- 0.3.0 和更早的版本不认识 `language`，带着它不能启动，退回之前要先删掉。

无头 worker 的账号与并发也写在 `config.toml` 里，daemon 启动时读取，改完要重启：

```toml
max_headless_workers = 4             # 本机同时运行的无头 worker 上限，超出的排队

[worker_profiles.team2]              # axon worker spawn --profile team2
provider = "claude"                  # claude | codex | agy | pi
env = { CLAUDE_CONFIG_DIR = "~/.claude-team2" }   # 只接受该 provider 的配置目录变量，~ 由本机展开
```

`config.toml` 不接受未知字段：先升级 axon，再加这两项。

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

### 4.2 统一寻址语法（CLI 相对解析 → 线协议绝对 `PaneKey`）

- **保留节点名**：`local` 与 `native` 禁止作为 `node_id` 或 `PeerEntry.id`。
- **边界规则**：省略节点名的相对语法**仅用于 CLI 输入**，解析后必须立刻结合本机 `node_id` 展开为绝对 `PaneKey`；所有 HTTP/WS/Peer 线协议、SQLite 持久化与自发自收判定**一律只接受绝对 `PaneKey`**。

| 语法层级 | 格式 | 含义 | 示例 |
| :--- | :--- | :--- | :--- |
| CLI 相对输入 | `<id>` / `native:<id>` | 本机 `axon-shim` 原生会话（展开为 `<self>:<id>`） | `s-01hf...`、`native:s-01hf...` |
| CLI 相对输入 | `local:<surface_id>` | 本机 Nekox 临时 Tab（展开为 `<self>:local:<surface_id>`） | `local:8f1c...` |
| **线协议绝对 `PaneKey`** | `<node>:<id>` | 指定节点 `axon-shim` 原生会话 | `ffl:s-01hf...` |
| **线协议绝对 `PaneKey`** | `<node>:local:<surface_id>` | 指定节点 Nekox 纯本地 `⌘T` Tab（经 adapter） | `mini:local:8f1c...` |

无头 worker 的 key 是 `<node>:w-<16 位 hex>`。它没有终端，也不在拓扑树里：`dispatch`、`peek`、`kill` 接受它，其余 pane 操作明确拒绝。

### 4.3 四类鉴权与默认安全边界

| 路由范围 | 鉴权方式 | 说明 |
| :--- | :--- | :--- |
| `GET /v1/health` | 公开 | 连通性与 RTT 探测，不泄露会话数据 |
| `/v1/*`（含 `/v1/ws`、`/v1/ws/term`、`/v1/topology`、`/v1/dispatch`、`/v1/channels/*`） | `Authorization: Bearer <auth_token>` | 常量时间比对（`/v1/media/{id}` 与 WS 兼容 `?token=` 兜底并在日志脱敏）；**`NodeConfig::validate()` 强制非 loopback 监听必须配置非空 `auth_token`**，空令牌仅允许本机回环 / UDS 开发模式 |
| `/peer/v1/*` | Peer 规范化 HMAC-SHA256 | Header：`X-Axon-Node-ID`、`X-Axon-Timestamp`、`X-Axon-Nonce`、`X-Axon-Signature: sha256=<hex>`；签名原文对 9 字段（`version`、`purpose`、`sender`、`target`、`method`、`path_query`、`body_sha256`、`ts`、`nonce`）逐项按 `<utf8_byte_len>:<val>` 长度前缀拼接（消除分隔符歧义），±5 分钟防重放 + 接收端轻量 TTL Nonce 去重表（Tailscale 个人集群沿用共享 `cluster_secret`） |
| `/internal/hook`、`/internal/send`、`/internal/session`、`/internal/adapter`、`/internal/invoke` | 私有 Unix Socket（`0700`/`0600` + UID 校验）或 Loopback HMAC | `/internal/adapter` 仅限私有 UDS 双工连接，不暴露 TCP；`/internal/invoke` 还要求调用进程在某个 pane 里 |

---

### 4.4 无头 Worker

一个 worker 固定绑定一份 channel 文档、一个工作目录和一个账号。每次派单跑一轮，一轮一个进程：

1. 首轮喂整份文档；之后用各家自己的恢复参数（`--resume` 等）接上会话，只喂上次之后新增的段落。
2. 进程的 stdin / stdout / stderr 都是 `<db 目录>/workers/<id>/` 下的文件，进程自成一个 session。daemon 重启后按 pid + 启动时间 + boot id 认回进程，从上次读到的位置继续。
3. 进程退出后，Axon 从最终输出里找 `QUESTION:` / `BLOCKED:` / `DONE:`，写入 `## Report` 并通知派单方。没有正常结果一律报 `BLOCKED`，附退出原因和脱敏后的最后几行报错。worker 自己 `axon reply` 过，就不再写第二份。
4. 静默只提醒、不结束：等模型超过 `--stall-timeout`（默认 5 分钟），或工具运行超过 30 分钟。只有显式 `--timeout` 会结束进程。
5. worker 不能再派单，也不能再起 worker 或开窗口。这是防模型误用，不是安全隔离：worker 与 daemon 是同一个用户，刻意绕开是拦不住的。
6. daemon 环境里各家的账号目录、API key、自定义接口地址，以及 `AXON_*` / `CLAUDE_CODE_*` 等身份变量不会传给 worker。例外是 pi，它靠 API key 连接各个模型服务，key 和接口地址会保留。
7. `axon peek` 的步骤和静默提醒会遮住命名的凭据、Bearer token 和 URL 里的密码；目录里的原始输出不遮，权限为 `0700`，只留最近一轮。agy 只能从命令行参数收任务，同机其他用户可以用 `ps` 看到文档内容。

接口（`/v1`、`/peer/v1` 和 CLI 私有 socket 相同，字段为 camelCase）：

| 路由 | 说明 |
| :--- | :--- |
| `POST /v1/machines/{host}/workers` | 创建。`profile` 与 `provider`（可带 `configDir`）二选一，另需 `cwd`、`channelId` |
| `GET /v1/workers[?local=true]` | 列出全网或本机的 worker：`workerKey`、`state`、`provider`、`profile`、`channelId`、`parentPaneKey`、`queued`、`lastError` 等；`missing` 是没有应答的在线节点 |
| `POST /v1/dispatch` | `target` 为 worker key 时追加一轮；`cut_in` / `interrupt` 会被拒绝 |
| `GET /v1/panes/{key}/peek`、`DELETE /v1/panes/{key}` | 与 pane 相同（结束时 body 为 `{"killTree":true}`）；`peek` 返回步骤记录 |

`state`：`starting`（已创建，还没有跑过）、`idle_cold`（可继续派）、`running`、`waiting_lead`（等回答）、`failed`（可重试）、`stopped`；`promoted` 预留给转成终端窗口的功能。

---

## 5. Go `siligod` → Rust `axon` 模块迁移对照表

| 原 Go 包（`ffl:/home/finger/code/mycode/siligod`） | 目标 Rust Crate | 重构要点 |
| :--- | :--- | :--- |
| `internal/protocol` | `axon-proto` | 严格 `camelCase` + 非空字段单测锁定 + Nekox 类型 |
| `internal/config` | `axon-proto` / `axon-mesh` | `config.toml` + `peers.toml`（兼容 env 兜底） |
| `internal/mux` + `internal/mux/tmux` | `axon-mux` | 重构为纯原生 `NativePtyBackend` (`axon-shim`)；不自动接管用户 `tmux` |
| `internal/proc` | `axon-mux` | 进程树快照、PID 复用防护、Linux/macOS `boot_id` |
| `internal/provider/*` + `internal/watcher` + `internal/usage` | `axon-providers` | 统一 `AgentProvider` trait，并入 `opencode` 与进程树打分 |
| `internal/store` | `axon-dispatch`（WAL 核心） | 原 7 表外新增 `workspace_sessions`、`windows`（含 `SplitTree`）、`channels`、`dispatches`（含 Watchdog 字段，目标窗口关闭且回报/告警送完后自动清理，失联兜底 7 天）、`delivery_queue`、`peers_cache`、`pane_meta`（`unreadDone`/`pin`/`customName`）；`events` 只在内存，`timeline_items` 仅留 Axon 自产条目（会话关闭 7 天后清理），对话历史直读 JSONL |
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

> 目标：让 `macos/Nekox` 瘦身为**纯 UI + `libghostty` Metal 渲染薄客户端**，与 `Nekox (iOS)` 共享同一 `axon` 后端底座。对照基线：`mini:/Users/finger/code/mycode/macos/Nekox`（commit `21c8117`）。

### 7.1 模块映射表（Nekox Swift → `axon` Rust）

| 模块 | Nekox 现有 Swift 文件 | 下沉目标 Crate / 模块 | 关键设计要点 |
| :--- | :--- | :--- | :--- |
| **A. 多机拓扑发现 & 推送** | `Sources/Engine/DiscoveryScripts.swift`<br/>`Sources/Engine/DiscoveryEngine.swift`<br/>`Sources/Core/Models.swift` | `axon-mux`（发现）<br/>`axon-proto`（模型）<br/>`axon-mesh`（事件流） | 统一 `Host → Session → Window → Pane`；以 `seq`/`after_seq` 增量事件替代 1500ms SSH 轮询；严格区分 **`host.online == false`（客户端保留 Tab）** 与 **`host.online == true` 且 `pane` 消失（自动关闭死 Tab）** |
| **B. Agent 识别 & 状态机** | `Sources/Engine/DiscoveryEngine.swift`（L48–77 签名表，L250–300 打分）<br/>`Sources/Core/Models.swift`（`AgentProvider`/`AgentState`/`AgentItem`） | `axon-providers`（识别）<br/>`axon-dispatch`（状态与已读持久化） | 5 家签名：`agy`/`claude`/`codex`/`pi`/`opencode` + `shell`；穿透 wrapper（`node\|nodejs\|bun\|deno\|python3?\|bash\|sh\|\d+\.\d+\.\d+(?:[-+.\w]*)?`）；跳过 `T` 进程；仅匹配同 TTY 且前台进程组（`+`）；打分 `comm=0.95`、`args=0.92`、`depthPenalty=0.05`、`min=0.55`；状态优先级 **`waiting(0) > running(1) > done(2) > idle(3)`**；维护跨端共享 **`unreadDone` / `markRead(paneKey)`** |
| **C. 终端字节流 & 零闪屏水合** | `Sources/Engine/TmuxCCConnection.swift`<br/>`Sources/Engine/TmuxCCParser.swift`<br/>`Sources/Engine/TmuxCCSlot.swift` | `axon-mux`（`NativePtyBackend`）<br/>`axon-mesh`（`/v1/ws/term`） | 原始 PTY 字节流直喂 `libghostty` `InMemoryTerminalSession`，**原生透传 Kitty 图片与独立 `Esc(0x1B)`（彻底无需八进制解转义、DCS 解包或查询应答过滤）**；DEC 2026（`\x1b[?2026h`…`\x1b[?2026l`）原子快照（区分普通屏与备选屏 `\x1b[?1049h` + 光标 X/Y/显隐 + `vt100` 终端模式还原）；**严禁重放快照前旧输出**；仅 `isOwner=true` 触发 `TIOCSWINSZ` |
| **D. 多屏布局树 & 尺寸同步** | `Sources/Engine/TmuxLayoutParser.swift`<br/>`Sources/Core/SplitTree.swift` | `axon-mux::layout`<br/>`axon-proto::layout` | 后端原生维护并推送结构化 `SplitTree`：`leaf(paneId)` / `split(axis: horizontal\|vertical, ratio, first, second)` + `paneRects` + `activePaneId` + `windowWidth`/`windowHeight`（不再解析 tmux layout 串）；主 pane 关闭退回单屏时明确给出唯一存活 `paneId`，方便客户端保留存活 surface |
| **E. 生命周期 & 运维操作** | `Sources/Engine/DiscoveryScripts.swift`<br/>`Sources/Engine/DiscoveryEngine.swift`（L486–600） | `axon-mux`（执行）<br/>`axon-mesh`（REST RPC） | 覆盖 `createSession` / `createWindow`（对接 `⇧A` 预设）/ `renameSession` / `renameWindow` / `sendInterrupt` / `inspectPaneProcesses`（`⇧K` 预览）/ `killPaneTree`（严格校验 ID 防注入）/ `peekCapture`（`H` 偷看浮层）；外链元信息带 `source: localNative \| remote`，客户端仍强校验 `http`/`https`/`mailto` 白名单 |
| **F. 传输 & 双端同步** | `Sources/Engine/ShellRunner.swift`<br/>`Sources/Features/SiliGo/*` | `axon-mesh` | 本机 Unix Domain Socket（零 TCP 开销），远端 Tailscale HTTPS/WSS 或 SSH 转发；Nekox 的 macOS 与 iOS 版共连同一节点，双向同步拓扑、自定义命名、置顶、`unreadDone` 与审批/队列 |

### 7.2 Control Plane 接口草案（向后兼容 `Nekox Protocol v1`）

在保留现有 `Nekox Protocol v1` 全部端点不变的基础上，新增面向 Nekox 与统一后端的扩展端点（全部 `camelCase` JSON，空数组返回 `[]`）：

#### 拓扑、事件与跨端状态
- `GET /v1/topology`：返回 `{ latestSeq, cursors: Map<hostId, { logEpoch, seq }>, hosts: [HostSummary], sessions: [SessionSummary], windows: [WindowSummary], panes: [PaneSummary] }`。
  - `HostSummary`: `id`, `label`, `os`, `online`, `snapshotComplete`, `snapshotRev`, `logEpoch`, `latestSeq`, `rttMs`, `error`, `bootId`, `updatedAt`
  - `PaneSummary`: `key`（绝对 `PaneKey`：`<hostId>:<paneId>` 或 `<hostId>:local:<paneId>`）, `backend`（`native | local`）, `paneId`, `instanceId?`, `session`, `windowId`, `windowIndex`, `windowName`, `paneIndex`, `windowPaneCount`, `panePid`, `paneTty`, `fgCommand`, `launchCommand?`（用户启动 Agent 时敲的命令名，由 `axon shell-init` 上报）, `startedAt?`（Agent 的启动时间，没有 Agent 时为 shell 的）, `cwd`, `title`, `provider`, `state`（`waiting|running|done|idle`）, `unreadDone`, `doneRev`, `readThrough`, `hookMsg`, `displayName`, `dirName`, `summary`, `ctxPct`, `modelId`, `modelLabel`, `quotaText`, `quotaPct`, `pinned`, `attached`
- `GET /v1/events?after_seq=<seq>`：增量事件补拉，返回 `{ events, latestSeq, minRetainedSeq, hasMore, resyncRequired }`（严格对齐 Nekox v1，空数组为 `[]`）。
- `/v1/ws` 新增事件类型（兼容忽略未知类型的旧版 iOS 客户端）：
  - `host.status`（`online`, `snapshotComplete`, `rttMs`, `error`, `bootId`）
  - `topology.delta`（`upsertedPanes`, `removedPaneKeys`, `reason: "pane_closed" | "host_rebooted"`；**绝不对离线或快照不完整主机下发 `removedPaneKeys`**）
  - `pane.state`（`paneKey`, `provider`, `state`, `unreadDone`, `hookMsg`, `updatedAt`）
  - `pane.layout`（`hostId`, `windowId`, `splitTree`, `paneRects`, `activePaneId`, `windowWidth`, `windowHeight`）
  - `pane.exited`（`paneKey`, `exitCode`, `reason`）
  - `session.created`、`session.closed`（`hostId`, `sessionId`, `name`）：新的或重新出现的 session；最后一个窗口没了。只由它自己的主机发出，网关转给客户端
  - `pane.read`（`paneKey`, `unreadDone: false`, `readAt`）
  - `pane.meta`（`paneKey`, `displayName`, `pinned`, `windowName`, `session`）
- `POST /v1/panes/{key}/read`：标记已读（跨端广播 `pane.read`）。

#### 生命周期与运维 RPC
| 接口 | 入参要点 | 说明 |
| :--- | :--- | :--- |
| `POST /v1/machines/{hostId}/sessions` | `{ name, command?, cwd?, windowName? }` | 创建 `NativePtyBackend`（`axon-shim`）原生会话 |
| `POST /v1/machines/{hostId}/sessions/{sessionId}/windows` | `{ name?, command?, cwd? }` | 对接 `⇧A` Agent 预设启动器 |
| `PATCH /v1/machines/{hostId}/sessions/{sessionId}` | `{ name }` | 重命名 Session（同步 Nekox 的 macOS 与 iOS 版） |
| `PATCH /v1/panes/{key}` | `{ windowName?, displayName?, pinned? }` | 重命名 Window / 自定义名 / 置顶（同步双端） |
| `POST /v1/panes/{key}/split` | `{ axis: "horizontal"\|"vertical", command?, cwd? }` | 在所属 Window 的原生 `SplitTree` 中创建新 `axon-shim` 分屏 Pane |
| `DELETE /v1/panes/{key}/split` | — | 关闭当前分屏 pane |
| `POST /v1/panes/{key}/focus` | — | 切换窗口内聚焦 pane |
| `POST /v1/panes/{key}/interrupt` | `{ kind: "esc"\|"ctrl_c" }` | 发送中断信号 |
| `GET /v1/panes/{key}/processes` | — | 返回 `{ panePid, paneTty, processes: [{ pid, ppid, stat, comm, args }] }` 供 `⇧K` 预览 |
| `GET /v1/panes/{key}/early-end` | — | 新窗口的程序在约半秒内结束时返回 `{ exitCode, exitReason, lastOutput }`，仍在运行则返回 `null`。供 `axon new` 报出原因 |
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

#### Client → Server 帧（`streamId` 由客户端分配非零单调值且连接内不复用）
| `frameType` | 名称 | Payload | 说明 |
| :---: | :--- | :--- | :--- |
| `0x01` | `Subscribe` | JSON `{ paneKey, cols, rows, isOwner, hidden? }` | 订阅绝对 `paneKey`；`cols`/`rows` 限 `1..=512`；`isOwner` 为租约申请 |
| `0x02` | `Unsubscribe` | 空 | 取消订阅（不杀远端进程） |
| `0x03` | `Pause` | 空 | 后台隐藏 Tab 主动暂停下行推送（独立于慢流 `Lagged`） |
| `0x04` | `Resume` | 空 | 切回前台恢复推送并补发一次最新 `HydrateSnapshot` |
| `0x05` | `Resize` | `cols(u16) \| rows(u16)` | `1..=512`；仅持有有效交互租约时生效，否则拒绝/忽略 |
| `0x06` | `Input` | 原始按键 UTF-8 / VT 字节 | 必须已获 `StreamState(connected, leaseGranted=true)` 且未过期；入队前与执行前均校验 `(streamId, instanceId, leaseGen)`，`leaseGranted=false` 或 `exited` 后零字节写入；原样直写 `master_fd`（含独立 `Esc`） |
| `0x07` | `Shown` | 1 字节：`1` 正显示，`0` 没有显示 | 不需要租约；只给休眠用。服务端的 `StreamState.hearsShown` 为 `true` 才能发 |
| `0x08` | `ConfirmedInput` | `number(u32) \| 按键字节` | 和 `Input` 一样写入，写进终端后回一次 `InputWritten`；没写成就没有回执。服务端的 `StreamState.confirmsInput` 为 `true` 才能发 |

#### Server → Client 帧
| `frameType` | 名称 | Payload | 说明 |
| :---: | :--- | :--- | :--- |
| `0x10` | `HydrateSnapshot` | `cursorX(u16) \| cursorY(u16) \| cols(u16) \| rows(u16) \| rawBytes` | `flags` 必含 `0x01 SYNC_FRAME`，可选 `0x02 ALT_SCREEN`、`0x04 CURSOR_VISIBLE`（`0x08 ZSTD_COMPRESSED` 预留）；校验 `cols/rows ∈ 1..=512`、光标不越界且 `rawBytes` 仅含单一 `\x1b[?2026h`…`\x1b[?2026l` 原子同步区 |
| `0x11` | `Output` | 原始终端字节（原生透传 Kitty 图片等全部序列） | `flags` 必须为 0（启用压缩前）；直接喂给 `libghostty` `InMemoryTerminalSession.receive` |
| `0x12` | `StreamState` | JSON `{ state: "connected"\|"reconnecting"\|"exited", paneKey?, instanceId?, leaseGranted?, leaseGen?, hearsShown?, confirmsInput?, reason? }` | 作为 `Subscribe` ACK 及状态切换通知，明确区分瞬断重连与实例确认退出 |
| `0x13` | `Error` | JSON `{ code, message }` | 单流错误（如 `pane_not_found`），不打断同连接其他流 |
| `0x14` | `InputWritten` | `number(u32)` | 这个编号的 `ConfirmedInput` 已经写进终端 |

#### 零闪屏原子水合与流控不变量（必守）
1. **Owner 独占尺寸权**：`isOwner` 仅作申请；仅获授有效 `leaseGen` 的交互客户端可触发 `TIOCSWINSZ`，**任何非 owner 客户端（含单屏旁观者）一律禁止预 resize 或改尺寸**。
2. **原子切点、禁止重放旧字节**：shim 在串行循环内的安全 UTF-8/CSI 解析边界原子取 `(instanceId, endOffset, screen)` 并挂接订阅者，仅放行 `offset >= endOffset` 的后继字节，**绝不在快照后重放快照前的历史 chunk**。
3. **全透明输入直通**：`NativePtyBackend` 下无需 `TerminalQueryResponseFilter`，所有按键（含独立 `Esc 0x1B`）与现代终端序列 100% 原始直通。
4. **背压与分帧隔离**：WS 一消息一帧；UDS 与 QUIC 字节流按「先读 12 字节头再限长读体」分帧。慢流只置 `needs_rehydrate` 并在排空后自动补发新快照（不与用户 `Pause` 混用），绝不堵死同连接上的其他活跃 Tab；跨机代理断链立即停写并发 `reconnecting`。
5. **预留压缩位与安全边界**：解码即校验单帧上限（4 MiB）、每帧合法 flags、正尺寸与总格数上限（`512×512`）；`0x08 ZSTD_COMPRESSED` 启用前 fail-closed 拒绝。

### 7.4 传输层演进（Unix Socket / WS Binary → Phase 3 可选 QUIC over Tailscale）

12 字节二进制帧本身与传输层解耦，按以下策略演进：

- **Phase 1–2 主力**：本机 **Unix Domain Socket**（零网络栈开销，~20–50µs）+ 远端 **HTTPS/WSS Binary**（原生兼容 `URLSession`、`tailscale serve` 与反向代理，配合 `Pause`/`Resume` 停流与可选 `zstd` 压缩）。
- **明确不选**：
  - **gRPC（HTTP/2）**：底层仍是单条 TCP，无法消除队头阻塞，且给 Swift 客户端引入重型 protobuf 依赖。
  - **Mosh（UDP SSP）**：面向单会话文本回显设计，会阉割 Kitty 图片、现代终端序列与完整滚屏。
- **Phase 3 可选涡轮增压（QUIC over Tailscale UDP）**：
  - **服务端**：Rust `quinn` + `rustls` 直接监听 Tailscale IP / MagicDNS UDP 端口（如 `:7421`，**不经过 `tailscale serve`**——后者仅反代 TCP/HTTP）。
  - **证书与 MTU**：直接加载 `tailscale cert` 签发的 `<host>.<tailnet>.ts.net` 受信任证书；显式将 `max_udp_payload_size` 锁在 `<= 1200` 字节以契合 WireGuard 默认 `1280` MTU。
  - **核心收益**：虽然 Tailscale WireGuard 已提供 L3 IP 漫游，QUIC 在上层叠加了**每订阅独立双向 QUIC Stream（零队头阻塞）**与快速重连——后台 Tab 狂刷日志遇到 DERP 中继或 Wi-Fi 丢包时绝不卡住前台打字（**严禁在 0-RTT 上执行写操作或回退重放**）。
  - **无缝回退**：客户端（Apple `NWProtocolQUIC`）优先直连 QUIC，UDP 被拦截或不通时自动无感回退 WSS，上层 12 字节帧格式一行不改。
