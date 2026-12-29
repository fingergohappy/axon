# 从 siligod 双跑切换到 Axon

切换期间让 siligod 继续监听 `:7392`，Axon 单独使用 `:7420`。旧会话保留在原服务，新会话分批进入 Axon。全程不探测、不接管、不重启用户的 `tmux`，不修改 `~/.config/nekox/config.toml`。两个服务不共用数据库、Unix socket、凭据或 hook。

## 1. 准备发布文件

在仓库根目录执行 `scripts/build-release.sh` 构建本机版。脚本用 Cargo 的目标工具链 strip 符号，输出文件路径及字节数。默认产物为 `target/release/axon`。

交叉编译可传入一个或多个目标，例如

```sh
rustup target add x86_64-unknown-linux-musl aarch64-unknown-linux-musl aarch64-apple-darwin
scripts/build-release.sh x86_64-unknown-linux-musl aarch64-unknown-linux-musl
scripts/build-release.sh aarch64-apple-darwin
```

`--all` 构建上述三个目标。目标与本机 Rust host triple 一致时，脚本直接执行原生 Cargo 构建。交叉编译优先使用 cargo-zigbuild 和 Zig，缺少 cargo-zigbuild 时走 Cargo 已配置的目标编译器、链接器。Darwin 目标需可用的 Apple SDK，可在 Apple Silicon 主机原生构建。按目标从 `target/<triple>/release/axon` 取文件，传到对应节点的固定可执行路径。确保登录用户能在 PATH 中找到它，并先执行 `axon --version`。升级时在同一文件系统先写新文件，再用 rename 原子替换，保留上一个版本用于回退。

## 2. 建立独立配置

首次部署时，以将运行 Axon 的普通用户建目录并复制模板。若已存在配置，先备份，在原文件中合并新字段。

```sh
umask 077
mkdir -p "$HOME/.config/axon" "$HOME/.local/state/axon"
chmod 700 "$HOME/.config/axon" "$HOME/.local/state/axon"
test -e "$HOME/.config/axon/config.toml" || cp deploy/config.example.toml "$HOME/.config/axon/config.toml"
chmod 600 "$HOME/.config/axon/config.toml"
```

- 每台机器指定唯一 `node_id`。为 `auth_token`、`cluster_secret`、`hook_secret` 分别生成独立随机值。仅同一集群的节点共享 `cluster_secret`。初期保留回环监听，单机可省略 `peers.toml`。需要派工文档时，把已存在、可信的工作区绝对路径加入 `allowed_workspaces`。
- 对外开放前，设置非空 `auth_token`、成对的 PEM 文件路径 `tls_cert` 与 `tls_key`，仅绑定需要的接口。将客户端能访问且匹配证书的 HTTPS 地址写入 `public_url`。续期时在同目录写临时文件并依次原子替换证书链和私钥，新握手加载匹配的新证书。
- 组网时将 `peers.example.toml` 中的域名和 ID 换成实际值，再保存为同目录的 `peers.toml`。私有 CA 可在 **daemon 进程环境** 设置 `AXON_TLS_CA_FILE=/absolute/path/to/root-bundle.pem`，作为出站 HTTPS、WSS 和推送的额外根证书。修改根证书后需重启 daemon。服务托管时用 systemd 用户单元的 drop-in 环境变量或 launchd 的 `EnvironmentVariables`，重新加载对应单元。安装命令不会复制交互式 shell 的环境。
- 双跑期间先把 `push_relay_url` 改成 `"off"`，不配 APNs 和 Bark。留空不等于关闭：Axon 会改走项目的默认中转，和旧服务重复推送。切换时改掉它：按节点配置 APNs 的私钥路径、Key ID、Team ID、Bundle ID 和沙盒开关，或配置 Relay 的 HTTPS 基址与 Bearer token。Relay 客户端追加 `/v1/notify`。同时启用两条路径可能重复投递。Bark 使用管理员配置的全局 `bark_url`，同一事件只推一次，忽略设备上报的 URL。保护配置、私钥及含密钥的 URL，不要上传或写入日志。

## 3. 并行上线并验证

1. 用固定路径下的 `axon service install` 安装并启动用户服务。非默认配置可用 `axon --config /absolute/path/config.toml service install`，后续 CLI 命令也需选择同一配置。Linux 用户单元位于 `~/.config/systemd/user/axon.service`，保留 `KillMode=process`。macOS 用户代理位于 `~/Library/LaunchAgents/com.axon.daemon.plist`，保留 `AbandonProcessGroup`。安装时自动创建日志目录，标准输出和错误均写入 `~/.local/state/axon/daemon.log`。若手工使用 plist 样例，先把两处 `/Users/example` 换成用户主目录的绝对路径。重装会等待旧服务卸载，5 秒超时后停止安装，请检查状态和日志再重试。确认已满足无人值守所需的用户会话条件，Linux 检查用户管理器退出登录后能否继续运行，macOS LaunchAgent 需要图形登录会话。
2. 查看 `axon service status`。初始回环明文配置用 `curl -fsS http://127.0.0.1:7420/v1/health`，启用 TLS 后改为带证书域名的 HTTPS 地址，私有 CA 使用 curl 的 `--cacert`。确认旧服务仍可访问。用 `axon peers --json`、`axon panes --json` 检查节点和会话。
3. 用 `axon pair` 或 `axon pair --url https://alpha.example.org:7420 --name Alpha --json` 单独添加测试客户端。输出含凭据，仅在可信终端展示。验证 REST、事件流、终端双向输入与推送。新建测试 pane，记录其 ID 和屏幕内容，执行 `axon service restart` 后用 `axon attach <pane>` 检查原会话及新输入，完成后仅清理测试 pane。
4. 先切换少量新任务。保留原派工链路，仅为 Axon 原生目标选择 `axon dispatch` 与 `axon reply`。共用 `scripts/dispatch-compat.sh` 时注意显式 `native:` 或 `local:` 目标在 socket 不可用时会报错。确认设备、消息和回执正常后再逐批扩大。让旧任务在原服务自然结束，避免两个服务同时处理同一 hook 或推送。

## 4. 回退

若健康检查失败、会话丢失或出现重复通知，立即把新流量切回原先的 siligod 地址和凭据，停止新增 Axon 任务。保留 Axon 配置与状态目录，检查用户服务日志。仍有 Axon 会话时保持原服务可访问，待任务安全结束或准备好恢复后再执行 `axon service stop`。修复配置或恢复兼容当前数据库的二进制，执行 `axon service start` 并重做验证。确认不再需要托管时用 `axon service uninstall`，它保留数据。全程不批量终止 shim 或终端进程。
