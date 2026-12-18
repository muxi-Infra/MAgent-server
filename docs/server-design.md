# `MAgent-server` 服务端架构与实现设计（Server Design）

> [!NOTE]
> 本文档面向后端研发，详述独立 GitHub 仓库 **`muxi-Infra/MAgent-server`**（本地目录 `/Users/shanyujia/code/Muxi-agent/MAgent-server`）如何基于 [MAgent](file:///Users/shanyujia/code/Muxi-agent/MAgent/README.md) Go SDK 构建**中立的多渠道对话 Agent 核心服务**，平等服务 `MAgent-web`、`ccnubox_rn`（经 `ccnubox-be/bff`）及未来其他渠道。
> - 关联文档：[整体架构总览](file:///Users/shanyujia/.gemini/antigravity/brain/e9fb0be5-826a-4fa0-8b61-9565acb490e4/architecture.md) ｜ [统一接口规范（API Spec）](file:///Users/shanyujia/.gemini/antigravity/brain/e9fb0be5-826a-4fa0-8b61-9565acb490e4/api-spec.md) ｜ [Web 前端设计文档](file:///Users/shanyujia/.gemini/antigravity/brain/e9fb0be5-826a-4fa0-8b61-9565acb490e4/web-design.md)

---

## 1. 服务定位与多渠道架构拓扑

**核心定位**：Agent 服务是独立的一等公民核心服务（Go + Gin + `MAgent` SDK）。
- **Web 端直连 Agent 服务**（经独立 Nginx/网关，**不经过华师匣子 `ccnubox-be/bff`**）；
- **华师匣子（CCNUBox App）只是平等的接入渠道之一**，由 `ccnubox-be/bff`（Gin）完成匣子侧鉴权后透传 SSE 到本服务；
- **M1 范围约束**：先对接 **OpenAI 兼容接口**；**Tool 暂不动**（保持空注册与 `ToolRegistry` 扩展点），聚焦把多轮会话、流式事件、中断、持久化与前端联调彻底跑通。

```mermaid
flowchart TB
    subgraph Channels["多渠道入口（平等接入，互不耦合）"]
        Web["独立 Web 端 (React + Rspack)"]
        App["华师匣子 App (ccnubox_rn)"]
        Future["未来渠道 (机器人 / 小程序 / 其他应用)"]
    end

    subgraph Edge["边缘接入层"]
        WebGW["Web 网关 / Nginx (直连 Agent 服务)"]
        BoxBFF["ccnubox-be / bff (Gin: 匣子渠道鉴权 + SSE 透传)"]
    end

    subgraph Server["MAgent-server (纯 Go + Gin 嵌入 MAgent SDK)"]
        Router["httpapi (Gin 路由组 / CORS / SSE Writer / 错误映射)"]
        Auth["auth (多渠道鉴权 -> 统一 Identity 注入 ctx)"]
        ChatSvc["chat (ChatService + EventAdapter 增量 Diff + 心跳)"]
        Mgr["sessionmgr (活跃会话池 / 分片锁 / 归属校验 / TTL 回收)"]
        Host["runtimehost (单例 Runtime / OpenAI Provider / Profiles)"]
        Meta["store.MetaStore (会话索引与标题管理)"]
        SDK["MAgent SDK (pkg/runtime -> pkg/session -> pkg/agent -> pkg/ai)"]
    end

    subgraph Infra["存储与上游依赖"]
        JSONL["store.Store (M1: JSONL / 生产: MySQL + Redis)"]
        OpenAI["OpenAI / OpenAI 兼容模型接口"]
        Nacos["配置中心 (M1: 本地 YAML / 生产: Nacos)"]
    end

    Web --> WebGW --> Router
    App --> BoxBFF --> Router
    Future --> WebGW

    Router --> Auth --> ChatSvc
    ChatSvc --> Mgr
    Mgr --> Meta
    Mgr --> Host
    Host --> SDK
    ChatSvc --> SDK

    SDK --> JSONL
    SDK --> OpenAI
    Nacos -.-> Host
```

---

## 2. 工程目录与模块边界

严格守住 [AGENTS.md](file:///Users/shanyujia/code/Muxi-agent/MAgent/AGENTS.md) 约束：`MAgent-server` 为独立纯 Go GitHub 仓库（`module github.com/muxi-Infra/MAgent-server`），正常通过 `go.mod` 依赖 `github.com/muxi-Infra/MAgent`；本地与 `../MAgent` 联合调试时在父目录配置不提交到 Git 的 `go.work`（`use ./MAgent ./MAgent-server`），**零改动 SDK 本体、零污染 `go.mod`**。

```text
MAgent-server/                      # 独立纯 Go GitHub 仓库（muxi-Infra/MAgent-server）
├── go.mod                          # module github.com/muxi-Infra/MAgent-server
├── Makefile                        # fmt / vet / test / run / docker
├── .env.example                    # OPENAI_API_KEY / OPENAI_BASE_URL / OPENAI_MODEL 示例
├── cmd/server/
│   └── main.go                     # 配置加载、依赖装配、Gin 启动、SIGINT/SIGTERM 优雅关闭
├── configs/
│   ├── config.yaml                 # 服务端口、数据目录、会话 TTL、OpenAI 默认配置
│   └── profiles/
│       └── assistant.yaml          # 默认 AgentProfile（SystemPrompt、限额、Compaction/Retry）
├── contracts/                      # 跨语言契约权威源（api-spec.md / 未来 openapi.yaml）
├── deploy/                         # Dockerfile / docker-compose.yml / nginx.conf
└── internal/
    ├── config/                     # 配置结构体、YAML + 环境变量/.env 合并加载与校验
    ├── auth/                       # Identity 定义、ctx 存取、Gin 鉴权中间件（M1 DevHeader + 预留 JWT）
    ├── runtimehost/                # MAgent Runtime 单例构建（OpenAI Provider、Models.Register、GetAPIKey）
    ├── store/                      # SessionMetaStore 接口 + 本地原子 JSON 文件实现（M1）
    ├── sessionmgr/                 # SessionManager（会话创建/懒加载/单会话锁/引用计数/TTL 回收）
    ├── chat/                       # ChatService、EventAdapter（Partial->Delta、part_id 分配、SSE 队列）
    ├── tools/                      # 工具扩展插槽（M1 返回空列表，未来按需注册）
    └── httpapi/                    # Gin Router、Handlers、SSE Writer、统一错误与 CORS 中间件
```

---

## 3. 配置与 Profile 设计

### 3.1 `configs/config.yaml`
```yaml
server:
  addr: ":8080"
  read_header_timeout: 10s
  shutdown_timeout: 15s
  cors_allow_origins: ["http://localhost:3000", "http://127.0.0.1:3000"]

auth:
  mode: "dev_header"          # M1: dev_header (读取 X-User-ID)；生产: jwt / multi_channel
  default_dev_user: "dev-user"

openai:
  api_key_env: "OPENAI_API_KEY"
  base_url_env: "OPENAI_BASE_URL"
  model_env: "OPENAI_MODEL"
  default_model: "gpt-4o-mini"
  api: "openai-completions"   # 默认最通用；支持切换 openai-responses
  max_tokens: 4096

session:
  data_dir: "./data"          # 存放 sessions/<ownerID>/<convID>.jsonl 与 meta.json
  idle_ttl: 15m               # 空闲会话内存回收阈值
  reap_interval: 1m           # 后台回收扫描周期
  max_active: 500             # 进程内最大活跃 Session 上限
  abort_on_disconnect: true   # M1 默认客户端断开 SSE 自动 Abort 省 Token
  heartbeat_interval: 15s     # SSE 空闲心跳间隔

profiles:
  dir: "./configs/profiles"
  default: "assistant"
```

### 3.2 `configs/profiles/assistant.yaml`
直接复用 `MAgent` 原生 `AgentProfile` 格式（参考 [runtime-completion-design.md](file:///Users/shanyujia/code/Muxi-agent/MAgent/docs/runtime-completion-design.md#L174-L202)）：

```yaml
name: assistant
description: 通用多轮对话智能助手
provider: openai
model: ""                     # 为空时由 runtimehost 回填 config.openai.model
thinkingLevel: off
temperature: 0.7
maxTokens: 4096
maxTurns: 12
maxToolCalls: 20
maxRepeatedToolCalls: 5
toolTimeout: 30s
compaction:
  reserveTokens: 16384
  keepRecentTokens: 20000
retry:
  maxRunRetries: 1
  maxTransportRetries: 2
systemPrompt: |
  你是一个专业、清晰、友善的 AI 助手。
  请用简洁的结构化 Markdown 回答用户问题，代码请标明语言类型。
```

---

## 4. 核心模块与 `MAgent` SDK 集成详细设计

### 4.1 `runtimehost`：进程级单例初始化
参考 [runtime.go](file:///Users/shanyujia/code/Muxi-agent/MAgent/pkg/runtime/runtime.go#L74-L119) 与 [env.go](file:///Users/shanyujia/code/Muxi-agent/MAgent/example/cli_chat/env.go#L20-L31)：

1. **初始化 OpenAI Provider 与显式注册模型**：
   - `MAgent` 内置 Provider 的 `ChatModels()` 返回 `nil`，启动时必须调用 `models.Register(...)` 注册配置中的模型（`ID`、`API: ai.APIOpenAICompletions`、`Provider: "openai"`、`BaseURL`、`MaxTokens`）。
2. **安全传递 API Key**：
   - 仅通过 `runtime.Config.GetAPIKey` 回调动态返回 `OPENAI_API_KEY`，**严禁**写入 `Model.Headers`（防止 API Key 随 `ModelChangeEntry.Snapshot` 落盘到 JSONL）。
3. **Profile 补全与静态校验**：
   - 加载 `configs/profiles/*.yaml`，对未显式指定 `provider`/`model` 的 Profile 填充默认 OpenAI 配置，交由 `runtime.New(...)` 在启动期完成全量校验（fail-fast）。
4. **Tools 预留**：
   - M1 传入 `tools.BuildDefault()`（返回空切片 `nil`），保留函数入口以便后续直接挂载工具而不改装配主流程。

### 4.2 `auth`：多渠道身份模型与 `ctx` 穿透
```go
type Identity struct {
    Channel   string // "web" | "ccnubox" | ...
    UserID    string // 渠道内或统一用户唯一 ID（用于会话归属隔离）
    StudentID string // 可选：校园学号（后续校园业务工具使用）
}
```
- **核心利用点**：[session.go](file:///Users/shanyujia/code/Muxi-agent/MAgent/pkg/session/session.go#L196) 的 `Prompt(ctx, in)` 内部使用 `context.WithoutCancel(ctx)`，完整保留 `ctx.Value`。
- Gin 中间件将 `Identity` 写入 `c.Request.Context()` 后，传递给 `sess.Prompt(ctx, in)`，即可无损穿透到 `SystemPromptBuilder`、`GetAPIKey` 以及未来所有无状态 `agent.Tool.Execute(ctx, ...)`。
- **OwnerKey 规范**：`ownerKey = identity.UserID`（若多渠道尚未打通统一账号，可配置为 `fmt.Sprintf("%s:%s", identity.Channel, identity.UserID)`，防 ID 碰撞）。

### 4.3 `sessionmgr`：并发安全会话池与生命周期管理
解决 `MAgent` 嵌入式单机 SDK 服务化的核心痛点（`store/jsonl` 独占文件锁防重入 + 内存活跃会话回收）：

```go
type Manager struct {
    rt        *runtime.Runtime
    meta      store.MetaStore
    dataDir   string
    idleTTL   time.Duration
    maxActive int

    mu       sync.RWMutex
    sessions map[string]*managedSession
    stopCh   chan struct{}
}

type managedSession struct {
    mu         sync.Mutex       // 串行化单会话的 Open / Close / Delete
    id         string
    ownerID    string
    profile    string
    sess       *session.Session // 懒加载，空闲过期后置 nil
    activeRun  string           // 当前正在运行的 run_id（用于精确停止）
    refCount   int32            // 在途请求数，>0 时不可被 TTL 回收
    lastActive time.Time
}
```

**关键方法与不变量**：
1. **`Create(ctx, identity, profileName, title)`**：
   - 使用 `crypto/rand` 生成安全 ID（`conv_<hex>`），校验路径安全；
   - 文件落盘路径：`<dataDir>/sessions/<safeOwnerHash>/<convID>.jsonl`；
   - 调用 `rt.CreateSession(ctx, path, profileName, ...)`，成功后写入 `MetaStore` 并放入活跃池。
2. **`Acquire(ctx, identity, convID)`**：
   - 先查 `MetaStore` 校验存在性与 `meta.OwnerID == identity.OwnerKey()`（越权直接返回 `ErrNotFound`）；
   - 加单会话锁：若 `sess == nil`，使用 `jsonl.OpenWithOptions(ctx, path, jsonl.Options{RecoverTruncatedTail: true})` 打开存储再调用 `rt.OpenSession(ctx, st, meta.Profile)`；
   - `refCount++`、`lastActive = time.Now()`，返回 `*Lease`（携带 `Release()` 方法）。
3. **`Reaper` 后台回收**：
   - 定时遍历活跃池，对 `refCount == 0 && sess != nil && !sess.State().IsStreaming && time.Since(lastActive) > idleTTL` 的会话调用 `sess.Close(ctx)` 并从内存移除（保留磁盘文件，下次访问自动恢复）。
4. **`Shutdown(ctx)`**：
   - 停止 Reaper，并发调用所有活跃会话的 `sess.Close(ctx)`，确保所有在途运行安全结算、文件锁干净释放。

### 4.4 `chat`：`EventAdapter`（增量 Diff、分段 `part_id`、非阻塞 SSE）

结合 [dispatch.go](file:///Users/shanyujia/code/Muxi-agent/MAgent/pkg/session/dispatch.go#L44-L77) 与 [ui.go](file:///Users/shanyujia/code/Muxi-agent/MAgent/example/cli_chat/ui.go#L62-L87) 的源码特性：
- `Subscribe` 回调在 `Session` 内部同步执行，**绝不可在回调中直接写 HTTP Response**；
- `MessageUpdate.Partial` 给的是**累计全文**，服务端必须做增量 Diff。

**状态机转换规则（每次 `Chat` 运行独立持有一个 `streamAdapter` 实例）**：

| SDK 事件 | `streamAdapter` 状态动作 | 输出 SSE 事件 |
|---|---|---|
| `Prompt` 启动成功 | 生成 `run_id`、`assistant_message_id` | `run.started` |
| `MessageUpdate`（思考块增长） | 若当前无打开的 `reasoning` 段，分配新 `part_id` 先发 `reasoning.start`；切片 `think[sentThink:]` 更新偏移 | `reasoning.start`? → `reasoning.delta` |
| `MessageUpdate`（正文块增长） | 若存在未关闭的 `reasoning` 段，先发 `reasoning.end`；若无打开的 `text` 段，分配新 `part_id` 发 `text.start`；切片 `text[sentText:]` | `reasoning.end`? → `text.start`? → `text.delta` |
| `MessageEnd`（Assistant 消息） | 关闭所有未闭合的 `reasoning`/`text` 段；累加 `Usage`；重置 `sentThink = 0, sentText = 0` | `reasoning.end`? / `text.end`? |
| `ToolExecutionStart` | 关闭当前思考/文本段，记录 `startedAt[callID]` | `tool.start` |
| `ToolExecutionUpdate` | 提取文本进度 | `tool.update` |
| `ToolExecutionEnd` | 计算 `duration_ms` 与 `state` (`completed`\|`error`) | `tool.end` |
| `AgentSettled` | 若首轮无标题且 `Err == nil`，生成标题并更新 `MetaStore` 发 `conversation.updated`；按 `Err` 发终态事件并关闭通道 | `conversation.updated`? → `run.completed` \| `run.error` → `[DONE]` |

**背压与心跳**：
- `Subscribe` 回调向容量 `256` 的 `chan SSEEvent` 投递事件；HTTP Handler 协程使用 `select` 同时监听 `eventCh`、`heartbeatTicker(15s)` 和 `c.Request.Context().Done()`：
  - 收到 `eventCh` → 写出 `event: ...\ndata: ...\n\n` 并立刻 `flusher.Flush()`；
  - 收到 `heartbeatTicker` → 写出 `: ping\n\n` 并 `Flush()`；
  - 收到 `c.Request.Context().Done()` → 若 `abort_on_disconnect == true`，调用 `sess.Abort(context.Background())`，并退订退出。

### 4.5 历史消息读取与流中并发避坑
[history.go](file:///Users/shanyujia/code/Muxi-agent/MAgent/pkg/session/history.go#L251-L265) 中 `sess.ActivePath(ctx)` 在流式运行中会返回 `session.ErrBusy`。

`ChatService.ListMessages(ctx, identity, convID, cursor, limit)` 处理逻辑：
1. 获取会话快照：`state := sess.State()`（并发安全，流中可调用）。
2. 调用 `entries, err := sess.ActivePath(ctx)`：
   - 若成功：将 `[]store.Entry` 按激活路径转换为对外 `[]Message`（同一回合的多条 Assistant/ToolResult 消息按时间序聚合成 `parts[]`）；
   - 若返回 `session.ErrBusy`：直接从 `managedSession` 缓存的最近一次已提交 `[]Message`（每轮 `AgentSettled` 后刷新）读取历史，并将 `state.StreamingMessage` 转为 `status: "streaming"` 的临时 `Message` 放入 `streaming_message` 返回。
3. 基于 `before` 游标截取返回 `items`、`next_cursor`、`has_more`。

---

## 5. Gin HTTP 接入层与 `ccnubox-be/bff` 渠道透传规范

### 5.1 Gin 路由与 SSE 写入关键点
- `http.Server` 的 **`WriteTimeout` 必须设为 `0`**（不可设置全局写超时，否则会强行掐断长 SSE 连接）；短接口的超时由路由级中间件控制。
- Gin Handler 中直接操作 `c.Writer`（实现 `http.Flusher`）：
  ```go
  c.Header("Content-Type", "text/event-stream; charset=utf-8")
  c.Header("Cache-Control", "no-cache, no-transform")
  c.Header("Connection", "keep-alive")
  c.Header("X-Accel-Buffering", "no")
  c.Status(http.StatusOK)
  c.Writer.Flush()
  ```
- 仅在 **握手并校验参数/归属/Session 锁全部通过后** 才写出 `200 text/event-stream` 响应头；此前任何错误（`400/401/404/409`）均按标准 JSON 错误返回。

### 5.2 华师匣子 `ccnubox-be/bff` 渠道接入必做清单（Phase 2）
当 `ccnubox-be/bff`（Gin）作为渠道接入本服务时，只需新增极薄反向代理路由组（如 `/api/v1/agent/*filepath`），并遵守 4 条铁律：
1. **豁免 Gzip 中间件**（防止压缩缓冲导致前端收不到逐字流）；
2. **豁免全局 `WriteTimeout` 与统一 JSON 响应包装/Body 日志中间件**；
3. **`httputil.ReverseProxy` 设置 `FlushInterval: -1`**（立即刷新每一个 chunk）；
4. **身份透传**：`bff` 验证完匣子 JWT 后，注入内部可信头（如 `X-Channel: ccnubox`、`X-User-ID`、`X-Student-ID` + HMAC 内部签名或共用 JWT）。

---

## 6. 存储与集群演进路线

| 组件 | M1（单机 MVP） | 生产多实例（后续演进） |
|---|---|---|
| **`SessionMetaStore`** | 本地 `<dataDir>/meta.json`（`sync.RWMutex` + 写临时文件 `os.Rename` 原子替换） | MySQL `agent_sessions` 表（按 `(owner_id, pinned DESC, updated_at DESC)` 建索引） |
| **`store.Store`（转录）** | 复用 `MAgent` 内置 `store/jsonl`（按 `<ownerHash>/<convID>.jsonl` 隔离） | 实现 `store.Store` 接口落 MySQL `agent_entries` 表（仅追加） |
| **多实例会话一致性** | 单实例内存锁 | Nginx 按 `conversation_id` 一致性哈希粘性路由 + Redis 分布式锁 + Redis Pub/Sub 转发 `/stop` |
| **模型与 Prompt 热更新** | 本地 YAML + `.env` | 按 [nacos-integration-design.md](file:///Users/shanyujia/code/Muxi-agent/MAgent/docs/nacos-integration-design.md) 接入 Nacos |

---

## 7. 安全、护栏与测试验证计划

### 安全与限流
- 所有会话操作强制校验 `ownerID`；越权统一返回 `404`；
- 限制单次请求文本长度与单用户并发流数（默认 `max_concurrent_runs = 2`）；
- 接入层校验 `conversation_id` 白名单字符集（`^[a-zA-Z0-9_-]{6,64}$`），彻底杜绝路径穿越。

### 自动化测试（不依赖真实 OpenAI API Key）
- **确定性 Fake Provider 测试**：构造实现 `ai.Provider` 的内存假模型，按剧本推送思考增量 + 正文增量 + 模拟慢流，配合 `httptest.NewServer` 端到端验证：
  1. `POST /api/v1/chat` 首句自动创建会话 → 校验完整 SSE 事件顺序（`run.started` → `reasoning.*` → `text.*` → `conversation.updated` → `run.completed` → `[DONE]`）；
  2. 多轮对话记忆与刷新恢复 `GET /messages`；
  3. 并发双发返回 `409 session_busy`；
  4. 流中调用 `GET /messages` 不报 `ErrBusy`，正确返回 `is_streaming: true` 与 `streaming_message`；
  5. 调用 `POST /stop`（含错误 `run_id` 不误杀、正确 `run_id` 立即中止返回 `aborted`）；
  6. 越权访问其他用户会话返回 `404`；
  7. 全部测试通过 `go test -race ./...` 无竞态泄漏。
