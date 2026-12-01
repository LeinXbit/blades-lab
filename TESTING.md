# 怎么测这套网关

全部命令在仓库根目录（`blades-lab` 那一层）执行。不需要 `make`，不需要 API key。

> 一条命令跑完下面大部分检查：`.\verify.ps1`。它会先补齐同级 `blades` 依赖，再转给 `demo.ps1`。

**两种 shell 都能跑**：

| shell | 怎么进 | 注意 |
| --- | --- | --- |
| Windows PowerShell 5.1（系统自带） | 直接开 PowerShell，`$PSVersionTable.PSVersion` 显示 5.1.x | 脚本已做兼容；中文要 `chcp 65001` |
| PowerShell 7（`pwsh`） | `pwsh` | 推荐，UTF-8 默认 |

先确认你在哪个 shell 里：

```powershell
$PSVersionTable.PSVersion
```

脚本 `demo.ps1` 两种都支持。用 5.1 且遇到执行策略报错时，这样跑：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\demo.ps1
```

---

## 0. 前置检查

```powershell
go version                        # 期望 go1.26.x windows/amd64
go env GOPROXY                    # 期望 https://goproxy.cn,direct
```

如果 `go env GOPROXY` 是空的，先 `go env -w GOPROXY=https://goproxy.cn,direct`，否则拉依赖会超时。

---

## 1. 静态检查（10 秒）

```powershell
gofmt -l .        # 期望：没有任何输出（有输出=格式不合规）
go vet ./...      # 期望：无输出，$LASTEXITCODE = 0
```

`gofmt -l` 会把**不合规的文件名**列出来，空输出才是通过。这一条比 `go build` 更早发现问题，也正好是上游 CI 的第一步。

---

## 2. 单元测试

```powershell
go test -race ./...                          # 全量，约 6 秒
go test -race ./internal/gateway/ -v          # 看每个 test 的名字和耗时
go test -race ./internal/gateway/ -run TestToolWaveOrdering -v   # 只跑一个
```

14 个用例，各自守住一件事——**失败信息会直接告诉你是哪条契约破了**：

| 用例 | 断言什么 | 失败通常意味着 |
| --- | --- | --- |
| `TestChatStreamsSSEAndPersists` | 流里有 `delta`/`turn_end`/`done`，且历史能读回 | 帧没 flush，或没写盘 |
| `TestFramesCarryIDsAndEventNames` | 首帧是 `meta`，之后 id 严格 +1，末尾 `done` | `writeFrame`/seq 分配错了 |
| `TestStreamResumesFromLastEventID` | 断线后带 `Last-Event-ID` 续传：不重复、不丢、以 done 收尾 | journal 的 `subscribe` 与 `publish` 不同步 |
| `TestClientDisconnectDoesNotCancelRun` | 断线后 run 仍跑完，历史完整，会话可复用 | run 还绑在 `r.Context()` 上 |
| `TestRestartReplaysHistory` | 换进程后第一次请求的 prompt 里含第一轮问答 | `Store.Open` 没重放 / contextBuilder 没拿到历史 |
| `TestMessagesReplayAfterRestart` | 重启后 `GET /messages` 直接有数据 | `Exists` 判断写反了 |
| `TestIdleSessionsEvicted` | 空闲会话被摘除，重新访问历史仍在 | refs/淘汰条件写错，或淘汰时把文件关了却又读不到 |
| `TestCloseDrainsInFlightRun` | 有 run 在飞时 `Close()` 不挂死，之后请求 503 | 关闭顺序错（先关文件后等 run） |
| `TestBusySessionAndControlEndpoints` | 忙时第二个 chat=409、空闲 steer/abort=409 | `conversation.start` 的锁没生效 |
| `TestSteerReachesNextTurn` | steer 文本真的出现在第二轮的 prompt 里 | `closeInput` 关得太早，或 channel 没被 drain |
| `TestToolWaveOrdering` | `tool_start < tool_end < assistant_end < turn_end`，且 turn_end 出现 2 次 | `encodeEvent` 映射漏了某个事件 |
| `TestMetricsExposeRunCounters` | `/metrics` 有 runs/events/first-token 直方图 | 计数点没埋对 |
| `TestUsageAccumulatesAcrossTurns` | 两轮之后 `usage.total` = 20 | usage 只写内存没进 state，或读回时类型没兼容 |
| `TestBadRequests` | 空 prompt/坏 JSON=400、未知会话=404、非法 id=400 | 参数校验被删了 |

刻意加 `-race`：网关里三层锁 + 每请求两个 goroutine（handler、drive），不加 `-race` 等于没测并发。

---

## 3. 一键脚本（推荐先跑这个）

```powershell
.\demo.ps1                    # echo 模式，端口 18080
.\demo.ps1 -Mode tool         # 工具波次模式，能看到 tool_start/tool_end
.\demo.ps1 -Port 18090 -DelayMs 200
```

它做 8 件事，每段都有独立标题，**每段都必须有输出才算过**：

| 段 | 做什么 | 通过标准 |
| --- | --- | --- |
| 1/8 | `go build` 出 `bin\gateway.exe` | 打印"已生成" |
| 2/8 | 起服务并轮询 `/healthz` | 打印"网关已就绪 pid=…" |
| 3/8 | 一次 chat | 一串 `event: delta` + `data: {"text":…}`，最后 `event: done` |
| 4/8 | 读历史 + 打印磁盘上的 jsonl | `/messages` 有 user+assistant 两条 + `usage`；文件里有 `{"t":"meta"}`、两条 `{"t":"msg"}` |
| 5/8 | 一边 chat 一边 steer | `{"status":"queued"}`，且 `turn_end` 出现 **2 次** |
| 6/8 | 掐掉 chat，再用 `Last-Event-ID` 续传 | `from` = 断线前 id + 1；续传以 `event: done` 收尾 |
| 7/8 | 杀进程、重启、读历史、继续聊 | 重启后历史还在；新对话能正常流式返回 |
| 8/8 | 收尾 | 打印"完成" |

脚本结束会自动杀掉所有进程。中间产物在 `demo-tmp/`（日志）和 `demo-sessions/`（会话文件），都已 gitignore。

---

## 4. 手工验收（想看清每一步就开 3 个窗口）

> 下面的 curl 用内联 `-d '{"...":...}'`，这在 pwsh 7 没问题。如果你在 **Windows PowerShell 5.1** 里跑，遇到 `{"error":"invalid JSON body"}` 就改用「窗口 B 的写法 1」（body 落文件，UTF-8 无 BOM），后面所有例子同理。

### 窗口 A：起服务

```powershell
cd <blades-lab 所在目录>
$env:BLADES_MOCK='1'
$env:BLADES_ADDR=':18080'
$env:BLADES_SESSION_DIR=(Join-Path (Get-Location) 'sessions')
$env:BLADES_MOCK_DELAY_MS='300'      # 让流变慢，方便观察和插话
go run ./cmd/gateway
```

看到 `listening on :18080 (sessions: …)` 就是起来了。

### 窗口 B：健康检查 + 一次对话

```powershell
curl.exe -s http://localhost:18080/healthz
# {"status":"ok"}
```

```powershell
# 写法 1：body 落文件（最稳，两个 shell 都能用；注意必须"不带 BOM"）
[IO.File]::WriteAllText("$PWD\body.json", '{"prompt":"你好，我叫GJH"}', (New-Object System.Text.UTF8Encoding($false)))
curl.exe -s -N -X POST http://localhost:18080/v1/sessions/demo/chat `
  -H "Content-Type: application/json" --data-binary "@body.json"
```

```powershell
# 写法 2：pwsh 7 内联也行，注意单引号里不要再加反斜杠
curl.exe -s -N -X POST http://localhost:18080/v1/sessions/demo/chat -H "Content-Type: application/json" -d '{"prompt":"你好"}'
```

> 三个实测结论：
> 1. `-d '{"prompt":"你好"}'` 在 pwsh 7 正常；写成 `-d '{\"prompt\":\"你好\"}'`（cmd.exe 时代的老习惯）反而会 400，因为反斜杠被原样送进 body。
> 2. Windows PowerShell 5.1 下内联容易被吃引号，直接用写法 1。
> 3. 5.1 里**不要**用 `Set-Content -Encoding utf8`：它会给文件加 BOM，body 开头多三个字节，服务端就报 `{"error":"invalid JSON body"}`。上面的 `WriteAllText(... UTF8Encoding($false))` 才是无 BOM。

`-N` 关掉 curl 的输出缓冲，否则你会看到"等半天、一次性刷出全部"。

预期输出：

```
data: {"text":"(moc","type":"delta"}
data: {"text":"k) 收","type":"delta"}
data: {"text":"到：你好","type":"delta"}
...
data: {"stop_reason":"end","type":"assistant_end","usage":{}}
data: {"stop_reason":"end","type":"turn_end","usage":{}}
data: {"type":"done"}
```

**要盯的三点**：`delta` 是逐块到达（不是一次性）、`turn_end` 在 `done` 之前、`done` 之后连接闭合（curl 自己退出）。

### 窗口 B：看历史 + 看磁盘

```powershell
curl.exe -s http://localhost:18080/v1/sessions/demo/messages
Get-Content .\sessions\demo.jsonl
```

磁盘上应该是 append-only 的三行：`meta` → `user` → `assistant`。**注意 `parts` 里的 `{"kind":"text","data":{"Text":…}}` 信封**——这就是上游 `content.Part` 缺 JSON 编解码、必须自己补一层的原因。

### 窗口 C：中途插话

窗口 B 发一个"说久一点"的请求（别等它结束）：

```powershell
'{"prompt":"请用一句话介绍你自己，然后等我补充要求，先说慢一点"}' | Set-Content -Encoding utf8 body.json
curl.exe -s -N -X POST http://localhost:18080/v1/sessions/demo2/chat -H "Content-Type: application/json" --data-binary "@body.json"
```

趁着流还在打，立刻在窗口 C：

```powershell
curl.exe -s -X POST http://localhost:18080/v1/sessions/demo2/steer -H "Content-Type: application/json" -d '{"text":"改用英文，只答一句"}'
# {"status":"queued"}   ← 202
```

回到窗口 B：应该看到**第二轮** `delta`，并且 `turn_end` 出现两次。

> 这一步失败最常见的原因是"插话太晚"——50ms 内就答完了。所以窗口 A 里把 `BLADES_MOCK_DELAY_MS` 调大（300~800）。这个窗口本身就是上游 agent loop 的语义：steer 只在 turn 边界被 drain。

### 窗口 C：中断

```powershell
curl.exe -s -X POST http://localhost:18080/v1/sessions/demo2/abort
# {"status":"aborting"}  ← 202
```

窗口 B 的流会在当前 turn 结束后收尾（不会立刻掐断进行中的 model call，这是上游行为）。

### 窗口 B + C：验证"一个会话只能有一个 run"

窗口 B 发一个慢请求，别等它结束；同时窗口 C 对**同一个 session id** 再发一次 chat：

```powershell
curl.exe -s -o - -w "\nHTTP %{http_code}\n" -X POST http://localhost:18080/v1/sessions/demo2/chat -H "Content-Type: application/json" -d '{"prompt":"再来一次"}'
# {"error":"gateway: a run is already in progress for this session"}
# HTTP 409
```

`-w "\nHTTP %{http_code}\n"` 是 curl 打印状态码的写法，**验收状态码必须看它**，不要只看 body。

### 窗口 A：重启恢复

`Ctrl+C` 停掉网关（应该打印 `shutting down`），然后**原样再起一次**：

```powershell
go run ./cmd/gateway
```

```powershell
curl.exe -s http://localhost:18080/v1/sessions/demo/messages     # 历史还在
curl.exe -s -N -X POST http://localhost:18080/v1/sessions/demo/chat -H "Content-Type: application/json" -d '{"prompt":"我叫什么？"}'
```

这就是"重启安全"：`demo.jsonl` 被重放，历史进了新 prompt。用真模型时问"我叫什么"能答对，是最有说服力的演示。

### 边界输入

```powershell
# 空 prompt → 400
curl.exe -s -w "\nHTTP %{http_code}\n" -X POST http://localhost:18080/v1/sessions/demo/chat -H "Content-Type: application/json" -d '{"prompt":""}'
# 未知会话 → 404
curl.exe -s -w "\nHTTP %{http_code}\n" http://localhost:18080/v1/sessions/nobody/messages
# 非法 id（空格）→ 400
curl.exe -s -w "\nHTTP %{http_code}\n" http://localhost:18080/v1/sessions/bad%20id/messages
# 错误方法 → 405（路由只认 POST）
curl.exe -s -w "\nHTTP %{http_code}\n" http://localhost:18080/v1/sessions/demo/chat
```

### 接真模型（可选，验证不是"只能跑 mock"）

```powershell
$env:BLADES_MOCK=''                                  # 关掉 mock
$env:BLADES_API_KEY='sk-...'
$env:BLADES_BASE_URL='https://api.deepseek.com/v1'
$env:BLADES_MODEL='deepseek-chat'
go run ./cmd/gateway
```

然后重复上面的对话 + 重启恢复，问"我叫什么，上一轮我说了什么"。

---

### 断线续传（Last-Event-ID）

这是新增的核心能力，必须亲手断一次才算验过。

窗口 B 发一个慢请求，看到 3~4 个 `event: delta` 后 **Ctrl+C 掐掉**（模拟断网）：

```powershell
curl.exe -s -N -X POST http://localhost:18080/v1/sessions/rs/chat -H "Content-Type: application/json" -d '{"prompt":"请慢慢说，我要中途断线"}'
```

趁 run 还在跑（窗口 A 里 `BLADES_MOCK_DELAY_MS=300` 能给你十几秒），另一个窗口续传：

```powershell
curl.exe -s -N http://localhost:18080/v1/sessions/rs/stream -H "Last-Event-ID: 3"
```

预期：

```
event: meta
data: {"from":4,"gap":false,"head":5,"run":"rs#1","session":"rs","type":"meta"}

id: 4
event: delta
data: {"text":"慢说，我","type":"delta"}

id: 5
...
event: done
```

判定三点：

1. `from` 等于你给的 id + 1（不是 1，说明真的从断点开始）；
2. 第一帧的 `id > 3`（没有重复推送已收到的帧）；
3. 最后仍以 `event: done` 收尾（断线没有让生成提前结束）。

如果 `gap:true`，说明客户端落后超过 512 帧，需要用 `/messages` 补齐——这也是设计上的边界，不是 bug。

> run 跑完后再请求 `/stream` 会得到 `409 {"error":"gateway: no active run for this session"}`，这是预期的：历史请走 `/messages`。

### 指标与压测

```powershell
curl.exe -s http://localhost:18080/metrics | Select-String -Pattern 'runs_|first_token|sessions_open'
```

重点看四个：`blades_runs_started_total`、`blades_runs_failed_total`、`blades_runs_active`、`blades_first_token_seconds_bucket{le="+Inf"}`。

压测（网关自身开销，mock provider）：

```powershell
go run ./cmd/loadtest -base http://localhost:18080 -sessions 20 -turns 5
```

本机实测输出：

```
turns=100 sessions=20 failures=0 wall=724ms throughput=138.1 turns/s
first-token  p50=6ms p95=77ms max=86ms
turn total   p50=130ms p95=199ms max=209ms
```

用真模型跑时，同样的命令能测出"模型首 token 延迟 vs 网关开销"的差值——把 `-turns` 调小、`-sessions` 调大，观察 first-token p95 是否随并发上涨。

---
## 5. 判定标准：测过了能说明什么

| 你验证到的 | 简历/面试能说的一句 |
| --- | --- |
| SSE 逐帧到达、`done` 收尾 | 把 `Provider.Stream` 的 token 事件映射成 SSE 帧，客户端可增量渲染 |
| steer 在流中途生效 | 用带缓冲 channel + 会话级锁实现运行中插话，满队列 429、空闲 409 |
| 两个 chat 撞 409 | 会话级互斥，单会话单 run |
| 杀进程后历史还在、还能接着聊 | append-only JSONL 日志重放，会话跨进程可恢复 |
| `-race` 全绿 | 并发路径经过 race detector 校验 |
| 磁盘格式 `{kind,data}` 信封 | 处理了上游 `content.Part` 无 JSON 编解码的问题 |

---

## 6. 常见问题

| 现象 | 原因 / 处理 |
| --- | --- |
| `无法运行脚本 demo.ps1，因为该脚本包含用于 Windows PowerShell 7.0 的 "#requires" 语句` | 你用的是系统自带 5.1。脚本现已去掉 `#Requires` 并兼容 5.1，重新拿最新 `demo.ps1` 即可；或改用 `pwsh -File .\demo.ps1`（用 7 跑） |
| `无法加载文件 demo.ps1，因为在此系统上禁止运行脚本` | 执行策略问题：`powershell -NoProfile -ExecutionPolicy Bypass -File .\demo.ps1`，或 `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
| 中文变乱码（`浣犲ソ`） | 5.1 默认 GBK。`chcp 65001`，读文件时显式 `Get-Content -Encoding UTF8`；脚本里已自动设 `[Console]::OutputEncoding` |
| `{"error":"invalid JSON body"}` | PowerShell 把引号/反斜杠吃掉了：用 body 落文件的写法，且必须是 UTF-8 **无 BOM**（`Set-Content -Encoding utf8` 在 5.1 会加 BOM） |
| `curl: option --data-binary: error encountered when reading a file` | 脚本里写 `'@' + $path` 时 PowerShell 会拆成两个参数，先赋给变量再传（见 `demo.ps1`） |
| 端口被占：`bind: Only one usage of each socket address` | `Get-NetTCPConnection -LocalPort 18080 \| Select OwningProcess`，杀掉或用 `-Port` 换一个 |
| 插话总是 `no active run` | 回复太快，窗口已关。把 `BLADES_MOCK_DELAY_MS` 调到 300+，或换更长的 prompt |
| `Get-ChildItem` 看到 jsonl 大小是 0 | Windows 目录元数据缓存，`Get-Content` 能读到内容就正常 |
| 中文乱码 | `chcp 65001`，或 `[Console]::OutputEncoding = [Text.Encoding]::UTF8` |
| `go: module … not found` | `go.mod` 里的 `replace` 指向的 `../blades/contrib/session/jsonl` 不存在，确认 A 阶段的模块还在 |
| `go run` 起来就退出并打印 `BLADES_API_KEY is required` | 没设 `BLADES_MOCK=1`，且没给 key |

---

## 7. 想看更底层的事件流（不走 HTTP）

```powershell
go run ./cmd/offline    # 打印 hook 生命周期 + 工具波次 + 每个事件，逐行带标签
```

这个是纯内存版，最适合对照 `agent_loop.go` 读代码：它把 `[hook] BeforeTurn` / `[tool] start` / `[turn] ended` 直接打出来，和源码里的调用顺序一一对应。
