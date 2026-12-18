# MAgent-server 开发与架构约束

本文件面向所有人类开发者与 AI 编程助手，用于守住 `MAgent-server` 的核心架构边界、接口契约与工程规范。

## 1. 仓库定位与边界

- **中立多渠道核心服务**：`MAgent-server` 是独立部署的 Go + Gin 多轮对话 Agent 核心服务，平等服务 `MAgent-web`（直连）、华师匣子 App（`ccnubox-be/bff` + `ccnubox_rn`）及未来其他渠道。
- **严禁耦合单一渠道**：不得引入 `ccnubox-be` 专属业务硬依赖或 Web 专属逻辑；渠道差异统一通过 `auth.Identity`（`Channel` / `UserID` / `StudentID`）与 `AgentProfile` 表达。
- **零侵入 `MAgent` SDK**：`github.com/muxi-Infra/MAgent` 为只读底层依赖，严禁修改 `../MAgent` 源码来迁就服务端逻辑。

## 2. 目录与单向分层

```text
cmd/server/           # 启动装配、http.Server、优雅退出
configs/              # config.yaml 与 profiles/*.yaml
contracts/            # api-spec.md（对外 REST + SSE 唯一权威契约）
docs/                 # architecture.md / server-design.md
internal/
├── httpapi/          # Gin 路由组、SSE Writer、CORS、统一错误映射（仅依赖 chat/auth/config）
├── chat/             # ChatService、EventAdapter（Partial->Delta）、历史转换
├── sessionmgr/       # SessionManager（单会话锁、懒加载、归属校验、引用计数、TTL 回收）
├── runtimehost/      # 单例 *runtime.Runtime、OpenAI Provider 注册、GetAPIKey
├── store/            # SessionMetaStore 接口与本地原子 JSON 实现（未来替换 MySQL）
├── auth/             # Identity 定义、ctx 存取、Gin 鉴权中间件
├── tools/            # 工具扩展插槽（M1 为空，后续按需挂载）
└── config/           # YAML + .env + 环境变量加载与校验
```

## 3. 核心工程红线（严禁破坏）

1. **SSE 长连接与响应头契约**
   - `http.Server.WriteTimeout` 必须保持 `0`，严禁设置全局写超时掐断长 SSE 流。
   - 仅在参数校验、归属权校验、Session 锁获取和 `Prompt` 启动**全部成功之后**才写出 `200 text/event-stream` 响应头；此前错误一律返回标准 JSON `{"error":{"code","message","request_id"}}`。
   - SSE 响应必须携带 `Cache-Control: no-cache, no-transform` 与 `X-Accel-Buffering: no`，并在空闲 `HeartbeatInterval`（默认 15s）发送 `: ping\n\n` 心跳，结束时发送 `data: [DONE]\n\n`。
2. **SDK 并发与流式增量规范**
   - `sess.Subscribe` 回调在 `MAgent` 内部同步顺序触发，**严禁在回调内直接写 HTTP 响应或做阻塞 I/O**；必须写入有界缓冲 channel 由 HTTP 协程消费并 `Flush()`。
   - `session.MessageUpdate.Partial` 为累计全文快照，必须在 `EventAdapter` 中按 `part_id` 切片为增量 `delta`（`reasoning.start/delta/end`、`text.start/delta/end`），严禁将全文直接推送给前端。
3. **流中读历史防 `ErrBusy`**
   - `MAgent` 的 `sess.ActivePath(ctx)` 在会话流式运行期间会返回 `session.ErrBusy`。`GET /api/v1/conversations/:id/messages` 必须通过已提交历史缓存 + 并发安全的 `sess.State().StreamingMessage` 降级返回，禁止向客户端泄漏 `ErrBusy`。
4. **凭证与安全隔离**
   - API Key 只能通过 `runtime.Config.GetAPIKey` 动态提供，**严禁写入 `ai.Model.Headers`**（否则会被 `ModelChangeEntry.Snapshot` 明文落盘进 JSONL）。
   - 所有会话读写/停止/删除操作必须严格校验 `ownerID`，越权统一返回 `404 conversation_not_found`，防止 ID 探测。
   - `conversation_id` 必须通过白名单正则校验后才允许拼装文件路径，防止目录穿越。
5. **身份穿透与无状态工具**
   - 利用 `session.Prompt` 内部 `context.WithoutCancel(ctx)` 保留 `Context Value` 的特性，将 `auth.Identity` 注入请求 `ctx`；未来新增工具须为全局无状态单例，在 `Execute(ctx, ...)` 内通过 `auth.FromContext(ctx)` 读取调用者身份。
6. **契约变更同步**
   - 任何路由路径、请求/响应字段、错误码或 SSE 事件名变更，必须同步更新 `contracts/api-spec.md`，并通知 `MAgent-web`（`@muxi/agent-client`）对齐。

## 4. 常用命令与提交前验证基线

所有修改在提交前必须全绿（测试使用确定性 Fake Provider，不依赖外网和真实 API Key）：

```bash
go build ./...
go vet ./...
go test -race -count=1 ./...
```

本地启动开发服务：

```bash
cp .env.example .env   # 配置 OPENAI_API_KEY（可选 OPENAI_BASE_URL / OPENAI_MODEL）
go run ./cmd/server
```
