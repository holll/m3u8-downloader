# AGENTS.md

本文件面向维护本仓库的编码代理。面向使用者的安装、参数和排障说明见 [README.md](README.md)。

## 项目概览

- **模块**：`m3u8-downloader`，Go 1.27.4；默认不开启 CGO，Linux、Windows、macOS 交叉编译。
- **功能**：CLI 下载直播 M3U8（TS / fMP4、AES-128 解密）、aria2 兼容的 JSON-RPC Server（可配合 AriaNg）、断点续传与会话持久化、`sprite` 雪碧图生成。
- **约束**：不引入不必要的新依赖；改动涉及下载并发、任务状态或网络请求时，必须补回归测试并跑 `-race`。RPC 兼容性以 aria2 官方契约、AriaNg 实际调用和 `rpc/compat_test.go` 的回归断言为准。

## 代码地图

| 要改什么 | 从哪里开始 |
| --- | --- |
| 程序入口、CLI 参数、Server/CLI 模式选择、sprite 子命令 | [main.go](main.go) |
| aria2 风格配置文件（读入后映射为 `M3U8_*` 环境变量） | [config/config.go](config/config.go)、[m3u8.conf.example](m3u8.conf.example) |
| M3U8 解析、TS/fMP4 下载、AES-128 解密、合并与分片校验 | [dl/parser.go](dl/parser.go)、[dl/dl.go](dl/dl.go)、[dl/download.go](dl/download.go)、[dl/types.go](dl/types.go) |
| 任务状态、会话、进度、队列并发、全局限速与任务选项 | [task/status.go](task/status.go)、[task/task.go](task/task.go)、[task/manager.go](task/manager.go) |
| aria2 JSON-RPC、HTTP/GET/WebSocket、鉴权、multicall、通知 | [rpc/server.go](rpc/server.go)、[rpc/methods.go](rpc/methods.go)、[rpc/types.go](rpc/types.go) |
| 雪碧图（依赖系统 `ffmpeg`） | [sprite/sprite.go](sprite/sprite.go) |
| AES 与通用工具 | [crypto/crypto.go](crypto/crypto.go)、[util/util.go](util/util.go) |
| 早期 RPC 设计说明（可能落后于当前实现） | [docs/aria2-rpc-tech-spec.md](docs/aria2-rpc-tech-spec.md) |

包之间的主调用链：

```text
main
  ├─ CLI 模式  ──► dl.Downloader（解析 → 并发下载分片 → 校验/解密 → 合并）
  ├─ Server 模式 ─► rpc.Server ─► rpc/methods ─► task.Manager ─► task.Task ─► dl.Downloader
  └─ sprite 子命令 ─► sprite.Run ─► dl / ffmpeg
```

`docs/aria2-rpc-tech-spec.md` 是历史设计文档；当它与当前代码、测试或 aria2/AriaNg 实测行为冲突时，以代码、测试和实测为准。

## 开发与验证

在仓库根目录运行。Go 代码改动后先格式化：

```bash
gofmt -w <修改的 .go 文件>
```

提交前至少运行：

```bash
go test ./... -count=1
go vet ./...
go fix -diff ./...
git diff --check
```

- `go test ./... -count=1` 必须通过；RPC、任务状态、限速、关闭与合并逻辑优先跑相关包的定向测试。
- 涉及并发、锁、goroutine 关闭、WebSocket 或共享限速器时，必须加跑 `go test -race ./... -count=1`。
- `go fix -diff ./...` 应无输出；Go 1.27 的 modernizer 建议需要逐条确认语义后再落入代码。
- `gofmt -l <目录>` 不应列出本次修改的文件；`git diff --check` 应无输出。
- 单元测试使用 `httptest`、临时目录和本地文件，不要依赖真实的外部 M3U8 链接、真实 AriaNg 实例或网络下载；需要联调时使用本地临时服务和隔离目录。
- 编译并交叉验证发布目标：

```bash
CGO_ENABLED=0 go build -o m3u8-downloader .
# 发布使用 linux/windows/darwin × amd64/arm64/386（darwin/386 排除）
```

## 必须守住的行为

### 入口、配置与 Server

- 配置在 `app.Run()` 前由 `--conf-path` 预加载，转换为 `M3U8_*` 环境变量；优先级为命令行参数 > 配置文件/环境变量 > 默认值。不要在参数解析之后才读配置。
- `--rpc-listen-port` 为 0 时走 CLI 单任务模式，非 0 时走 RPC Server；`--rpc-listen-all` 默认只监听回环地址。`proxy` 配置映射为 `HTTP_PROXY`/`HTTPS_PROXY`，对 CLI 和 RPC 动态创建的任务都生效。
- 优雅关闭要保存会话并释放监听端口；不要破坏现有跨平台监听实现（`rpc/listener_unix.go`、`rpc/listener_windows.go`）。

### 下载器 `dl`

- 所有 HTTP 请求（M3U8、分片、key、init segment）都经 `Downloader.fetch`；自定义请求头、代理、Cookie、TLS 设置和限速都应在该入口统一生效，不要为某类请求另建客户端绕过它。
- 自定义 Header 支持 AriaNg 的字符串数组和换行分隔格式；重复同名头通过 `RequestOptions.BeforeRequest` 保留顺序和全部值。`User-Agent` 在 `net/http` 中只能发送一个值，重复时取最后一个，这是有意保留的限制。
- 全局限速由 `task.Manager` 共享同一个 `dl.RateLimiter`，按读取字节计费；限速是当前进程状态，不跨重启持久化。不要把限速器替换成每任务独立限速。
- 分片并发、最大重试、inflight 统计、I/O 读写错误处理和 `SegmentError` 语义已有测试覆盖；优化性能前先加 benchmark/回归验证，不要削弱 fMP4 box 校验、TS sync 字节处理或分片完整性校验。
- 输出文件已存在时跳过下载是既有行为；修改命名逻辑时注意 `AutoName`、显式 `out` 和 `.mp4` 后缀的组合。

### 任务、会话与状态 `task`

- 状态集合为 `waiting`、`active`、`paused`、`error`、`complete`、`removed`。任务的 `activeCount`、任务顺序、完成通知和 stopped 列表由 `Manager` 统一维护；不要在调用方直接改状态字段来绕过队列/槽位计数。
- 会话文件（默认 `m3u8.session`）只保存未完成任务；单任务进度文件为 `<输出路径>.progress`。修改 `SessionEntry` 或恢复流程时保持旧会话可读，缺省字段要有兼容回退（例如 `maxRetry <= 0` 使用默认重试次数），并保留 Header/MaxRetry 等选项。
- `Pause`/`Unpause`、任务槽位分配与完成回写属于并发敏感的生命周期逻辑。除非需求明确要求，不要顺带重构；若必须修改，先设计状态转换并补充并发/race 回归，避免快速暂停后恢复导致重复 worker 或槽位漂移。
- 未知的任务/全局选项当前按 aria2 行为静默忽略，不要擅自改成报错；不支持的选项属于覆盖范围说明。保留既有测试对 `max-download-limit` 不报错的兼容断言。

### RPC 与 AriaNg 兼容

- 鉴权采用 aria2 的 per-call token 契约：普通方法从 `params[0]` 读取精确的 `token:<secret>`；`system.listMethods`、`system.listNotifications` 免 token；`system.multicall` 外层不带 token，但每个子调用单独校验，缺失/错误只让该子项返回 `{"code":1,"message":"Unauthorized"}`。不要恢复整体请求只校验任意一个 token 的旧逻辑，也不要重新引入 query/Bearer/裸 secret 鉴权。
- HTTP 状态需贴合 AriaNg/aria2：单请求鉴权、解析、未知方法等错误返回 HTTP 400 并保留请求 id；合法 batch 顶层返回 HTTP 200、每个子项独立错误；JSONP 错误同样返回 HTTP 400，但 body 仍为 `callback(...)` 包装。WebSocket 逐请求鉴权，错误返回带原 id 的错误帧并保持连接，ping 始终可响应；只有鉴权成功的消息才注册通知接收者。
- 兼容行为包括前导空白 batch、GET 官方 batch（无 method/id，`params` 为 base64 JSON 数组）、`jsoncallback` 合法回调名校验、Std/Raw base64、`tellStatus`/`tellActive`/`tellWaiting`/`tellStopped` 的 keys 投影和 GID 唯一前缀查询。新增方法应同时更新方法表和 `rpc/compat_test.go`。
- WebSocket 通知使用无 id 的 JSON-RPC 通知帧，`params` 为 `[{"gid":"..."}]`；AriaNg 按 `id`/`method` 区分响应和通知。通知在 dispatch 前按鉴权结果注册，避免客户端收到响应后立刻创建任务时漏掉事件。
- 全局限速通过 `changeGlobalOption` 的 `max-overall-download-limit` 生效，支持纯数字及 K/M/G（1024 进制）；`getGlobalOption` 返回真实值。`getOption` 会回传 `dir`、`out`、`max-connection-per-server`、`split`、`cookie`、`header`、`max-retry` 等重试所需选项，不要只返回最小子集。
- `getTask` 先精确匹配完整 GID，再唯一前缀匹配；前缀歧义必须报错。`system.listMethods` 列表保持稳定排序，避免测试和客户端顺序漂移。

## 测试约定

- RPC 协议行为优先放在 `rpc/compat_test.go`（HTTP 状态、鉴权、batch、GET/JSONP、multicall、keys/GID、WebSocket 逐调用鉴权）；方法层直接调用测试在 `rpc/methods_test.go`；通知测试在 `rpc/ws_notify_test.go`。
- 下载器测试覆盖 fMP4 校验（`dl/download_test.go`）、解析与 host 策略（`dl/parser_test.go`、`dl/resolveurl_test.go`）、分片错误、限速与自定义请求头（`dl/ratelimit_test.go`）、inflight/速度统计和基准（`dl/validate_bench_test.go`）。
- 任务测试覆盖会话恢复、全局选项、限速、Header/MaxRetry 往返（`task/rpc_options_test.go`、`task/manager_change_test.go`、`task/progress_report_test.go`、`task/errcode_test.go`）。
- 修改并发实现或新增网络行为时，先写最小可复现测试，再改实现；时序相关断言避免只依赖较长 `sleep`，必要时用同步原语或让重试次数和超时可控。
- 与 aria2/AriaNg 的联调可以使用隔离的临时目录和本地 HTTP 服务；不要提交下载产物、session/progress 文件、测试日志或真实 Cookie/token。

## 提交与发布

- 未经用户要求，不提交、不推送、不打标签。用户明确要求提交时，先检查 `git status` 和 diff，确认包含的是本次任务改动及工作区已有但明确属于本任务的改动，不要把无关修改、临时产物或本机配置一起带入。
- 仓库默认分支为 `master`，远端为 `origin`（`https://github.com/holll/m3u8-downloader.git`）。普通提交直接推送到当前跟踪分支；不要强推或改写远端历史。
- 提交信息使用简短、可检索的中文或英文摘要，延续仓库 `fix`、`feature`、`docs` 等前缀习惯；例如 `fix 修复 RPC JSONP 错误状态`、`docs: 添加 AGENTS.md`。
- GitHub Actions 的 Release 工作流只在推送 tag 时触发，以 `CGO_ENABLED=0` 构建 8 个目标并生成 SHA256SUMS；没有明确需求不要创建或推送版本 tag。发布前确认工作区、测试、提交和远端 tag 指向一致。
