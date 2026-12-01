# blades-lab

[![ci](https://github.com/LeinXbit/blades-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/LeinXbit/blades-lab/actions/workflows/ci.yml)

把一个 `go-kratos/blades` Agent 包成 **HTTP + SSE 网关**：会话可跨进程重启续聊，流断了能接着推。

它只做四件事，每件都对应 blades 的一个扩展点：

| 能力 | 依赖的上游机制 |
| --- | --- |
| `POST /v1/sessions/{id}/chat` 流式返回，逐 token 输出 | `Provider.Stream` → `event.TextDelta` |
| `POST /v1/sessions/{id}/steer` 中途插话、`/abort` 中断 | agent loop 在 turn 边界非阻塞 drain 输入 channel |
| `GET /v1/sessions/{id}/stream` 断线续传（`Last-Event-ID`） | 自己维护的事件 journal（run 与 HTTP 请求解耦） |
| 重启后历史还在、继续对话 | `session.Session` 接口 + `contrib/session/jsonl` |

## 依赖：一条命令准备好

本仓库依赖 `contrib/session/jsonl`，它还没合并进上游，所以 `go.mod` 用 `replace` 指向**同级目录**：

```
<任意目录>/
├── blades/        # fork 的 feat/session-jsonl 分支（含 contrib/session）
└── blades-lab/    # 本仓库
```

克隆本仓库后，在仓库根目录执行：

```powershell
.\verify.ps1
```

它会检查工具链 → 同级没有 `blades` 就自动浅克隆 → 校验版本 → 编译 → 交给 `demo.ps1` 跑 8 段验收。只想准备依赖、自己动手验证，加 `-SkipDemo`。

不想用脚本就手动来：

```powershell
git clone --depth 1 -b feat/session-jsonl https://github.com/LeinXbit/blades ../blades
go test -race ./...
```

上游合并后，把 `go.mod` 里的 `replace` 换成正式版本即可；`contrib/openai` 同理。

---
## 目录

```
blades-lab/
├── cmd/
│   ├── offline/           # 纯离线 demo：dummy provider + 本地工具
│   ├── online/            # 接 OpenAI 兼容端点（DeepSeek 等）
│   ├── gateway/           # 本网关的 main：env 配置、两种 mock、优雅退出
│   └── loadtest/          # 并发压测，输出 first-token p50/p95
├── internal/gateway/
│   ├── server.go          # 路由、会话注册表、run 生命周期、锁、优雅退出
│   ├── hub.go             # 事件 journal + 订阅者（续传的基础）
│   ├── sse.go             # event.Output → (SSE 事件名, JSON)
│   ├── metrics.go         # 零依赖 Prometheus 文本格式
│   └── server_test.go     # 14 个用例
├── Dockerfile
└── .github/workflows/ci.yml
```

会话持久化直接用上游 `contrib/session/jsonl`（独立 module，`go.mod` 里 replace 到 `../blades/contrib/session/jsonl`）。

## 一次请求发生了什么

```mermaid
sequenceDiagram
    participant C as Client
    participant H as handleChat
    participant D as drive(goroutine)
    participant J as journal
    participant P as Provider
    participant S as jsonl.Session

    C->>H: POST /chat {prompt}
    H->>H: acquire + start（忙则 409）
    H->>D: go drive(run)（run 从此归服务器所有）
    H->>J: subscribe(from=1)
    D->>S: Append(user)
    D->>P: Stream(messages)
    loop 每个 chunk
        P-->>D: text
        D->>J: publish("delta", seq++)
        J-->>H: frame
        H-->>C: id: 7 / event: delta / data: {...}
    end
    D->>S: Append(assistant)
    D->>J: publish("turn_end")、closeInput
    D->>J: publish("done")、finish
    J-->>H: done
    H-->>C: event: done（连接闭合）
```

关键差别：**run 属于服务器，不属于这次 HTTP 请求**。所以客户端断线不会终止生成，帧留在 journal 里，重连带 `Last-Event-ID` 就能从断点续推。

## 端点

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | `{status, sessions, closing}` |
| GET | `/metrics` | Prometheus 文本格式 |
| POST | `/v1/sessions/{id}/chat` | 发起一次 run 并订阅 SSE |
| GET | `/v1/sessions/{id}/stream` | 订阅进行中的 run，支持 `Last-Event-ID` / `?from=` |
| POST | `/v1/sessions/{id}/steer` | 向运行中的 loop 插话，满队列 429 |
| POST | `/v1/sessions/{id}/abort` | 在当前 turn 边界中断 |
| GET | `/v1/sessions/{id}/messages` | 历史 + `running` + 累计 `usage` |

状态码：`409` 会话正忙/无活动 run、`429` steer 队列满、`400` id 非法或 body 不合法、`404` 未知会话、`503` 正在关闭。

## 五个设计决策，以及为什么

**1. SSE 而不是 WebSocket**
事件单向、只追加（delta / tool_start / turn_end / done），没有客户端→服务器的帧需求；"中途插话"用普通 POST 打同一会话即可。SSE 走 HTTP/1.1 就够，`flusher.Flush()` 一行实现，curl 能直连。

**2. run 与 HTTP 请求解耦**
如果 run 用 `r.Context()`，客户端一断线生成就没了，也无法续传。现在 `drive` 跑在自己的 goroutine 里，用服务器生命周期 context；`handleChat` 只是"发起 + 订阅"。代价是：断线不再自动中断生成，要显式中断请调 `/abort`。

**3. 事件先进 journal，再出网**
`journal` 是每个 run 一个、容量 512 帧的环形缓冲 + 订阅者集合。`subscribe(from)` 与 `publish` 在同一把锁下，所以重连既不会重复也不会丢帧；落后超过 512 帧则置 `gap:true`，让客户端知道该用 `/messages` 补齐。

**4. 第一个 `TurnEnd` 就关 input channel**
不关的话 loop 会阻塞等下一个 Prompt，连接永挂。关掉之后 loop 看到 `ok=false` 走正常退出，已排队的 steer 仍会在这一轮的 turn 边界被 drain 到。上游顺序是 `Append → drain → endTurn`，所以 TurnEnd 到达客户端时历史必定已经落盘。

**5. 关闭顺序：先取消、再等、最后关文件**
`Close()` 先停接收、取消所有 run 的 context、`WaitGroup` 等在跑的 turn 结束（超时可配），**最后**才关会话文件。反过来会让还在 append 的 loop 撞上已关闭的句柄，丢掉刚生成的那一轮。

## 并发模型

三层状态，各自一把锁，都不锁 I/O：

- `Server.mu`：保护 `convs`。会话带 `refs` 引用计数，请求期间 `refs>0`；淘汰只看 `refs==0 && 空闲超过 TTL`，因此不可能在有人用的时候把文件关掉。
- `conversation.mu`：保护 `run`。`send` / `closeInput` / `finish` 都在这把锁下；`closed` 布尔必须有，`close(ch)` 两次直接 panic。
- `stream.mu`：保护 journal 与订阅者集合。

`agent` 实例被所有会话共享：blades 的 `Agent` 构造完就不可变，`RunLive` 每次新建 loop，只读共享安全。会话隔离靠 `session.NewContext(ctx, sess)`。

空闲会话默认 30 分钟（`WithSessionTTL`）由 janitor 关闭并从表里摘除；否则一天就是几万个打开的句柄。

## 重启安全

历史存在 `<dir>/<id>.jsonl`，一行一条记录（`meta` / `msg` / `merge` / `state`）。

- 重启后 `GET /messages` 用 `Store.Exists` 探测，存在才 `Open` 并重放，不会为拼错的 id 建空文件。
- 重启后 `/chat` 走同一路径，`contextBuilder` 把历史塞进 prompt，模型看到的是完整上下文。
- token 用量存在 session state 里（`SetState("usage", …)`），跟着日志一起回来。

实测（`BLADES_MOCK=1`，两个进程）：

```
$ curl -s -N -X POST localhost:8080/v1/sessions/demo/chat -d '{"prompt":"你好，我叫GJH"}'
event: delta
data: {"text":"(moc","type":"delta"}
...
event: done
data: {"type":"done"}

# 杀掉进程、重启

$ curl -s localhost:8080/v1/sessions/demo/messages
{"messages":[{"role":"user","text":"你好，我叫GJH","parts":1},
             {"role":"assistant","text":"(mock) 收到：你好，我叫GJH","parts":1}],
 "running":false,"session":"demo","usage":{"input":0,"output":0,"total":0}}
```

磁盘格式：

```json
{"t":"meta","id":"demo"}
{"t":"msg","role":"user","parts":[{"kind":"text","data":{"Text":"你好，我叫GJH"}}],...}
{"t":"msg","role":"assistant","parts":[{"kind":"text","data":{"Text":"(mock) 收到：你好，我叫GJH"}}],...}
```

## 跑起来

```powershell
# 离线：不需要 API key，echo provider 复读你发的消息
$env:BLADES_MOCK='1'; go run ./cmd/gateway

# 离线看"工具波次"：每次请求都调一次 calculate 工具
$env:BLADES_MOCK='tool'; go run ./cmd/gateway

# 在线：任意 OpenAI 兼容端点
$env:BLADES_API_KEY='sk-...'
$env:BLADES_BASE_URL='https://api.deepseek.com/v1'
$env:BLADES_MODEL='deepseek-chat'
go run ./cmd/gateway
```

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `BLADES_ADDR` | `:8080` | 监听地址 |
| `BLADES_SESSION_DIR` | `./sessions` | JSONL 目录 |
| `BLADES_MOCK` | 空 | `1` = echo provider，`tool` = 固定工具波次 |
| `BLADES_MOCK_DELAY_MS` | `20` | echo provider 每块间隔，调大可观察流式与插话 |

```powershell
# 流式对话
curl.exe -s -N -X POST localhost:8080/v1/sessions/demo/chat -H "Content-Type: application/json" -d '{"prompt":"你好"}'
# 中途插话 / 中断
curl.exe -s -X POST localhost:8080/v1/sessions/demo/steer -H "Content-Type: application/json" -d '{"text":"改用英文"}'
curl.exe -s -X POST localhost:8080/v1/sessions/demo/abort
# 断线续传：从第 3 帧之后继续
curl.exe -s -N localhost:8080/v1/sessions/demo/stream -H "Last-Event-ID: 3"
# 历史 / 指标
curl.exe -s localhost:8080/v1/sessions/demo/messages
curl.exe -s localhost:8080/metrics
```

## 测试与压测

```powershell
.\demo.ps1              # 一键验收：编译→起服务→SSE→插话→重启恢复
.\demo.ps1 -Mode tool   # 工具波次模式
go test -race ./...     # 14 个用例
```

覆盖：SSE 帧格式与 id 单调、工具波次事件顺序、跨进程重放、断线后 run 继续、`Last-Event-ID` 续传不重不漏、会话淘汰后历史仍在、关闭时不丢在跑的 turn、忙会话 409、空闲 steer/abort 409、steer 真的进入第二轮、非法 body/id、指标计数、token 累计。

压测（本机，20 并发会话 × 5 轮，mock provider，仅表示网关自身开销）：

```
turns=100 sessions=20 failures=0 wall=724ms throughput=138.1 turns/s
first-token  p50=6ms  p95=77ms  max=86ms
turn total   p50=130ms p95=199ms max=209ms
```

```powershell
go run ./cmd/loadtest -base http://localhost:8080 -sessions 20 -turns 5
```

## 部署

```powershell
# 构建上下文是 blades-lab 的上一级（因为 replace 指向 ../blades）
docker build -f blades-lab/Dockerfile -t blades-gateway:dev .
docker run --rm -p 8080:8080 -e BLADES_MOCK=1 -v gwdata:/data blades-gateway:dev
```

CI（`.github/workflows/ci.yml`）：gofmt → vet → `test -race` → build，Ubuntu + Go 1.25，先把上游 clone 到 `../blades` 再跑。

## 已知限制

1. 一个会话同时只能有一个 run。多标签页打开同一会话，第二个会拿到 409；要并看就用 `/stream` 订阅同一个 run。
2. `/abort` 只在 turn 边界生效，不会打断进行中的 model call（上游行为）。
3. journal 只保留最近 512 帧；更久的重连会收到 `gap:true`，需要客户端用 `/messages` 补齐。
4. 同一 JSONL 目录只支持单进程写（store 不锁文件）。多副本部署要换 SQLite/Redis 后端，`jsonl.Store` 是唯一切换点。
5. 会话默认 30 分钟淘汰；淘汰后再来会重新打开文件，历史不受影响。
6. 无鉴权、无限流、无 TLS，仅作为 lab 演示。
7. `/messages` 把 `content.Part` 拍平成文本，多模态 part 会丢原样结构。

## 和上游的关系

`contrib/session/jsonl` 已作为独立 module 提给上游（issue #265）；本 lab 是它的第一个消费者，验证这个抽象能撑起一个网关。网关按上游架构文档（`design-agent-framework.md`）的定位留在应用层，不进核心包。
