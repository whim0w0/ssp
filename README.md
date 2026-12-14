# ssp

ssp 通过 SSH 的交互式 shell 和 `exec` 通道承载 SOCKS5 TCP 代理。客户端登录后提供远端交互 shell；用户在服务器手动运行 `ssp server`，然后在客户端按 `Ctrl+]` 启用本地 SOCKS5 接口。按 `Ctrl+C` 停止远端服务并返回 SSH shell。

代理数据使用自定义多路复用帧封装。默认所有 SOCKS5 TCP 连接共享 **1 条 SSH exec 通道**；可通过配置 `channels` 增加通道数。通道数量包含代理承载通道，不包含交互式 SSH shell。程序不使用 `-L`、`-D` 或 `direct-tcpip` 端口转发。

客户端交互式 shell 本身还占用一个 SSH session，因此 `channels` 也计入服务器的 `MaxSessions` 限制。例如 `MaxSessions 10` 时，代理通道最多可配置为 9。客户端和服务器都需要更新到支持多路复用的新版 `ssp`。

灵感来源kitty图形协议

## 编译

需要 Go 1.23 或更高版本：

```sh
go mod tidy
go build -o ssp .
```

## 配置

创建 `config.yaml`：

```yaml
host: your-server             # SSH 主机名或 IP，可带端口
user: your-user               # SSH 用户名
key: ~/.ssh/id_ed25519        # 私钥路径；默认使用此路径，不存在时提示密码
password: false               # true 时始终提示输入 SSH 密码
socks5: ""                    # 可选：连接 SSH 服务器所经过的无认证 SOCKS5 代理 host:port
trust_host_key: false         # true 会跳过服务器主机密钥校验，存在中间人风险
listen: 127.0.0.1:1080        # 本机 SOCKS5 监听地址
remote_bin: ssp               # 服务器上 ssp 可执行文件路径
channels: 1                   # SSH exec 复用通道数，范围 1 到 256
keepalive: 30s                # SSH 保活间隔；0s 关闭
```

启动客户端：

```sh
ssp -c config.yaml
```

客户端只需 `-c` 配置文件参数。路径中的 `~` 会按普通文本处理，请在 YAML 中使用绝对路径，或写出完整路径（例如 `/home/alice/.ssh/id_ed25519`）。

服务器主机密钥默认严格按 `~/.ssh/known_hosts` 验证。可用 `ssh-keyscan -H your-server >> ~/.ssh/known_hosts` 添加主机密钥；只有在明确接受风险时才设置 `trust_host_key: true`。

## 使用

服务器上手动运行：

```sh
/绝对路径/ssp server
```

客户端看到 `SSP_READY:<端口>` 后按 `Ctrl+]`，再把应用的代理设置为配置里的 SOCKS5 `listen` 地址。默认是 `127.0.0.1:1080`。代理期间按 `Ctrl+C` 会停止服务端并恢复 SSH shell。

远端服务只在服务器 `127.0.0.1` 的临时端口监听。每条 SOCKS5 CONNECT 流由远端解析域名并连接目标地址；SSH 服务器需要允许执行命令，但不需要开放 SSH TCP 转发权限。

## 源码结构

- `main.go`：命令入口及服务端内部子命令分发。
- `config.go`：配置加载、默认值与参数校验，不建立网络连接。
- `client.go`：SSH 认证及客户端会话编排。
- `terminal.go`：交互式 SSH shell、热键处理和就绪标记识别。
- `proxy.go`：本地 SOCKS5 监听及代理会话管理。
- `mux_protocol.go`：客户端和服务端共用的帧协议编解码及校验。
- `mux_client.go`：SSH 复用通道池与客户端逻辑流管理。
- `mux_server.go`：服务端复用帧处理与逻辑流管理。
- `server.go`：远端 loopback 服务生命周期及 pipe-client 桥接。
- `socks5.go`：SOCKS5 CONNECT 握手与目标转发。
- `ssh_transport.go`：SSH/SOCKS5 建连、私钥解析和可取消的保活。

保持单个 `main` 包，按职责拆分文件；现有命令、配置格式与多路复用帧格式不变。

## 测试

```sh
go test ./...
go test -race ./...
go vet ./...
```

测试不需要真实 SSH 账号。跨真实 SSH 的终端交互、快捷键和代理转发仍需联调验证。

依赖暂不可下载时，可以先运行仅使用标准库的协议与服务退出测试：

```sh
go test mux_protocol.go mux_protocol_test.go mux_server.go mux_server_test.go server.go server_test.go socks5.go socks5_test.go
```

这只是子集验证，不能代替全项目测试和构建。

## 当前范围

- SOCKS5 CONNECT，支持 IPv4、IPv6 和域名；域名由服务器解析。
- SSH 上游可选通过无认证 SOCKS5 CONNECT。
- 支持 SSH 密钥或密码认证。
- `channels` 个 SSH exec 通道承载并发代理 TCP 流，默认 1。
- 不支持 SOCKS5 UDP ASSOCIATE；加密私钥口令未实现。
