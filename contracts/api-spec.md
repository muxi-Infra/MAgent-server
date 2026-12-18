# 多渠道对话 Agent 服务接口规范（API Spec）

> [!NOTE]
> 本文档定义独立 Agent 核心服务 **`MAgent-server`** 对外暴露的**统一 REST + SSE 协议契约**，供 **`MAgent-server`**、**`MAgent-web`**（React + Rspack + `@muxi/agent-client`）与 **华师匣子 App 渠道（`ccnubox-be/bff` + `ccnubox_rn`）** 共同遵循。
> - 关联文档：[整体架构总览](file:///Users/shanyujia/.gemini/antigravity/brain/e9fb0be5-826a-4fa0-8b61-9565acb490e4/architecture.md) ｜ [Server 服务端设计文档](file:///Users/shanyujia/.gemini/antigravity/brain/e9fb0be5-826a-4fa0-8b61-9565acb490e4/server-design.md) ｜ [Web 前端设计文档](file:///Users/shanyujia/.gemini/antigravity/brain/e9fb0be5-826a-4fa0-8b61-9565acb490e4/web-design.md)

---

## 1. 全局约定

### 1.1 基础信息
- **协议**：HTTP/1.1 或 HTTP/2，普通接口为 `application/json; charset=utf-8`，对话流接口为 `text/event-stream; charset=utf-8`。
- **路径前缀**：`/api/v1`
- **时间格式**：统一使用 **RFC 3339 UTC** 字符串（如 `2026-12-18T07:01:12Z`）。
- **命名风格**：JSON 字段统一 `snake_case`。

### 1.2 请求头与多渠道身份约定

| Header | 必填 | 说明 |
|---|---|---|
| `Authorization` | 生产必填 | `Bearer <jwt_token>`（Web 渠道为 Web 登录态 Token；匣子渠道由 `bff` 验签后透传内部可信签名头或统一 JWT） |
| `X-Channel` | 可选 | 接入渠道标识：`web`（默认）/ `ccnubox` / 其他扩展渠道 |
| `X-User-ID` | 仅 MVP 开发模式 | 本地无登录态联调时使用（如 `dev-user-1`），生产环境关闭该模式 |
| `X-Request-ID` | 可选 | 链路追踪 ID，未传时由服务端自动生成并在响应头回传 |
| `Idempotency-Key` | 可选 | 写接口防弱网重复提交幂等键（对话发送也可通过请求体 `client_message_id` 传递） |

### 1.3 游标分页约定（列表接口通用）
避免传统 `page/page_size` 在实时聊天中因新增消息出现重复或漏数据，列表接口统一使用游标分页：

```json
{
  "items": [],
  "next_cursor": "eyJ0cyI6MTc2NjA0MTI3Mn0",
  "has_more": true
}
```
- `limit`：默认 `20`，最大 `100`。
- `cursor` / `before`：透传上一次响应返回的 `next_cursor`（不透明字符串，客户端不解析其内部结构）。

### 1.4 统一错误响应格式
所有非 `2xx` 响应及 SSE 握手前校验失败，统一返回如下 JSON：

```json
{
  "error": {
    "code": "session_busy",
    "message": "该会话正在生成中，请等待完成或先停止当前生成",
    "request_id": "req_01jf9a2b3c"
  }
}
```

---

## 2. 核心数据模型（流式渲染与历史加载同构）

借鉴 **ChatGPT / Claude / Vercel AI SDK**，消息内容采用有序 **`parts[]` 多块数组**而非纯字符串，确保“思考过程 →（未来工具调用）→ 正文回复”在实时流与刷新历史中结构完全一致。

### 2.1 Profile（助手配置摘要）
```json
{
  "name": "assistant",
  "display_name": "AI 助手",
  "description": "通用多轮对话智能助手",
  "model": "gpt-4o-mini",
  "welcome_message": "你好，有什么我可以帮你的？",
  "suggested_prompts": [
    "帮我制定一份一周复习计划",
    "用通俗的例子解释一下 Go 的 context"
  ]
}
```

### 2.2 Conversation（会话元信息）
```json
{
  "id": "conv_m5ab1c2d",
  "profile": "assistant",
  "title": "Go context 原理讲解",
  "pinned": false,
  "is_streaming": false,
  "active_run_id": "",
  "created_at": "2026-12-18T07:00:00Z",
  "updated_at": "2026-12-18T07:01:12Z"
}
```

### 2.3 Message（对话消息）
每条消息携带 `id` 与 `parent_id`，天然对齐 `MAgent` 的树形历史结构：

```json
{
  "id": "m5abc-9x2f",
  "parent_id": "m5aba-1k0p",
  "role": "assistant",
  "status": "completed",
  "parts": [
    {
      "id": "p_1",
      "type": "reasoning",
      "text": "先从取消信号、超时控制和值传递三个核心用途切入解释..."
    },
    {
      "id": "p_2",
      "type": "text",
      "text": "Go 的 `context.Context` 可以理解为一条贯穿请求链路的**控制线**..."
    }
  ],
  "usage": {
    "input_tokens": 320,
    "output_tokens": 185
  },
  "created_at": "2026-12-18T07:01:12Z"
}
```

#### `role` 枚举
- `user`：用户输入消息
- `assistant`：模型回复消息（同一轮内含思考、工具、多段正文时按时间序聚合在 `parts` 中）

#### `status` 枚举
- `streaming`：正在生成中
- `completed`：正常完成
- `aborted`：被用户主动停止
- `error`：因模型异常或护栏中止

#### `Part` 联合类型定义

| `type` | 字段定义 | 说明 |
|---|---|---|
| `text` | `{ "id": "p_2", "type": "text", "text": "..." }` | Markdown 正文块 |
| `reasoning` | `{ "id": "p_1", "type": "reasoning", "text": "..." }` | 思考/推理过程块（前端可折叠展示） |
| `tool` | `{ "id": "tc_1", "type": "tool", "tool_call_id": "tc_1", "name": "...", "state": "running\|completed\|error", "input": {}, "output": {}, "duration_ms": 140 }` | 工具调用块（M1 协议预留，后续挂载 Tool 直接生效） |
| `image` | `{ "id": "img_1", "type": "image", "mime_type": "image/png", "url": "..." }` | 图片内容块（Phase 2 多模态预留） |

---

## 3. REST API 详细定义

### 3.1 健康检查
- **Endpoint**：`GET /api/v1/healthz`
- **Response `200 OK`**：
```json
{
  "status": "ok",
  "profiles": ["assistant"],
  "version": "0.1.0"
}
```

### 3.2 获取可用 Profile 列表
- **Endpoint**：`GET /api/v1/profiles`
- **Response `200 OK`**：
```json
{
  "items": [
    {
      "name": "assistant",
      "display_name": "AI 助手",
      "description": "通用多轮对话智能助手",
      "model": "gpt-4o-mini",
      "welcome_message": "你好，有什么我可以帮你的？",
      "suggested_prompts": ["帮我写一段 Go 并发代码", "总结一下今天的待办"]
    }
  ]
}
```

### 3.3 发送消息并流式回复（核心对话接口）
- **Endpoint**：`POST /api/v1/chat`
- **特性**：支持**首句懒创建会话**——`conversation_id` 为空时，服务端自动创建新会话并在 SSE 首帧 `run.started` 中返回真实 `conversation_id`，彻底避免点“新对话”产生空会话垃圾。
- **Request Body**：
```json
{
  "conversation_id": "",
  "profile": "assistant",
  "client_message_id": "cli_01jf9a...",
  "parent_message_id": "",
  "parts": [
    { "type": "text", "text": "用通俗的例子解释一下 Go 的 context" }
  ]
}
```
> [!TIP]
> 兼容简写：请求体也允许直接传 `"text": "你好"`；当 `parts` 与 `text` 同时存在时以 `parts` 为准。`profile` 仅在新建会话时生效（为空取服务端默认 Profile）。

- **Response**：`200 OK`，`Content-Type: text/event-stream; charset=utf-8`（详见第 4 节 SSE 规范）。
- **常见非流式错误**：`400 invalid_input` / `400 profile_not_found` / `404 conversation_not_found` / `409 session_busy`。

### 3.4 停止当前生成
- **Endpoint**：`POST /api/v1/conversations/:id/stop`
- **Request Body**（可选）：
```json
{
  "run_id": "run_01jf9b..."
}
```
- **说明**：传入 `run_id` 时仅当会话当前活跃运行匹配该 `run_id` 才执行 `Abort`，防止弱网延迟误杀用户新发起的下一轮对话；不传则停止当前运行。
- **Response `200 OK`**：
```json
{
  "stopped": true,
  "run_id": "run_01jf9b..."
}
```
*(若会话已空闲，返回 `200 OK` 且 `"stopped": false`，或按需幂等处理，方便前端按钮容错。)*

### 3.5 显式创建会话
- **Endpoint**：`POST /api/v1/conversations`
- **Request Body**：
```json
{
  "profile": "assistant",
  "title": ""
}
```
- **Response `201 Created`**：返回 `Conversation` 对象。

### 3.6 获取当前用户的会话列表
- **Endpoint**：`GET /api/v1/conversations?cursor=&limit=20`
- **排序规则**：置顶会话（`pinned: true`）优先，其后按 `updated_at DESC` 倒序。
- **Response `200 OK`**：
```json
{
  "items": [
    {
      "id": "conv_m5ab1c2d",
      "profile": "assistant",
      "title": "Go context 原理讲解",
      "pinned": false,
      "is_streaming": false,
      "active_run_id": "",
      "created_at": "2026-12-18T07:00:00Z",
      "updated_at": "2026-12-18T07:01:12Z"
    }
  ],
  "next_cursor": "",
  "has_more": false
}
```

### 3.7 获取单个会话详情
- **Endpoint**：`GET /api/v1/conversations/:id`
- **Response `200 OK`**：返回 `Conversation` 对象（含实时 `is_streaming` 与 `active_run_id`）。

### 3.8 更新会话元信息（重命名 / 置顶）
- **Endpoint**：`PATCH /api/v1/conversations/:id`
- **Request Body**（仅传需更新字段）：
```json
{
  "title": "Go 并发笔记",
  "pinned": true
}
```
- **Response `200 OK`**：返回更新后的 `Conversation` 对象。

### 3.9 删除会话
- **Endpoint**：`DELETE /api/v1/conversations/:id`
- **行为**：若会话正在流式生成，先中止并优雅关闭，再删除元信息与持久化转录记录。
- **Response `204 No Content`**。

### 3.10 获取会话历史消息
- **Endpoint**：`GET /api/v1/conversations/:id/messages?before=&limit=50`
- **Response `200 OK`**：
```json
{
  "conversation_id": "conv_m5ab1c2d",
  "items": [
    {
      "id": "m5aba-1k0p",
      "parent_id": "",
      "role": "user",
      "status": "completed",
      "parts": [{ "id": "p_u1", "type": "text", "text": "用通俗的例子解释一下 Go 的 context" }],
      "created_at": "2026-12-18T07:00:01Z"
    },
    {
      "id": "m5abc-9x2f",
      "parent_id": "m5aba-1k0p",
      "role": "assistant",
      "status": "completed",
      "parts": [{ "id": "p_1", "type": "text", "text": "Go 的 `context.Context`..." }],
      "usage": { "input_tokens": 320, "output_tokens": 185 },
      "created_at": "2026-12-18T07:01:12Z"
    }
  ],
  "is_streaming": false,
  "streaming_message": null,
  "next_cursor": "",
  "has_more": false
}
```
> [!NOTE]
> **流中刷新恢复**：若会话当前正在生成中（`is_streaming: true`），`items` 返回已落盘的历史消息，`streaming_message` 附带当前正在生成的临时 `Message` 快照（`status: "streaming"`），确保刷新不白屏。

---

## 4. SSE 流式协议规范（`POST /api/v1/chat`）

### 4.1 响应头与传输规则
```http
HTTP/1.1 200 OK
Content-Type: text/event-stream; charset=utf-8
Cache-Control: no-cache, no-transform
Connection: keep-alive
X-Accel-Buffering: no
```
- **双写分发**：每帧同时携带标准 SSE `event: <type>` 与 JSON 体内的 `"type": "<type>"`，既兼容原生 `EventSource`，也方便 `fetch` + `ReadableStream` 直接 `JSON.parse` 分发。
- **成对闭合**：思考块、文本块、工具块均按 `start → delta/update* → end` 成对发送，并带唯一 `part_id`，客户端按 `part_id` 原地追加，天然支持多段内容按时间轴交错渲染。
- **心跳保活**：当连续 `15s` 无事件产生时，服务端发送 SSE 注释帧 `: ping\n\n` 防止网关/移动端 NAT 超时断连。
- **终止哨兵**：流正常结束（无论是 `run.completed` 还是 `run.error`）后，统一发送 `data: [DONE]\n\n` 再关闭连接。

### 4.2 SSE 事件总表

| `event` / `data.type` | 必填字段 | 可选字段 | 触发时机 |
|---|---|---|---|
| `run.started` | `run_id`, `conversation_id`, `assistant_message_id`, `model` | `user_message_id`, `is_new_conversation` | `Prompt` 启动成功，首帧发出 |
| `reasoning.start` | `part_id` | — | 开始一段思考输出 |
| `reasoning.delta` | `part_id`, `delta` | — | 思考文本增量片段 |
| `reasoning.end` | `part_id` | — | 当前思考段结束 |
| `text.start` | `part_id` | — | 开始一段正文输出 |
| `text.delta` | `part_id`, `delta` | — | 正文 Markdown 增量片段 |
| `text.end` | `part_id` | — | 当前正文段结束 |
| `tool.start` | `part_id`, `tool_call_id`, `name`, `input` | — | 工具开始执行（预留） |
| `tool.update` | `part_id`, `tool_call_id`, `text` | — | 工具中间进度（预留） |
| `tool.end` | `part_id`, `tool_call_id`, `name`, `state`, `duration_ms` | `output`, `error` | 工具执行结束（预留） |
| `conversation.updated` | `conversation_id`, `title`, `updated_at` | — | 首轮完成后自动生成标题推送 |
| `run.completed` | `run_id`, `conversation_id`, `finish_reason` | `usage`, `assistant_message_id` | 本轮结算完成（`finish_reason`: `stop` \| `aborted`） |
| `run.error` | `run_id`, `code`, `message` | `retryable` | 本轮因上游模型/护栏/存储异常终止 |

### 4.3 完整 SSE 交互示例（纯对话 + 思考过程）

```text
event: run.started
data: {"type":"run.started","run_id":"run_01jf9b","conversation_id":"conv_m5ab1c2d","assistant_message_id":"msg_a1","model":"gpt-4o-mini","is_new_conversation":true}

event: reasoning.start
data: {"type":"reasoning.start","part_id":"p_1"}

event: reasoning.delta
data: {"type":"reasoning.delta","part_id":"p_1","delta":"用户想听通俗解释，用餐厅点单举例比较直观。"}

event: reasoning.end
data: {"type":"reasoning.end","part_id":"p_1"}

event: text.start
data: {"type":"text.start","part_id":"p_2"}

event: text.delta
data: {"type":"text.delta","part_id":"p_2","delta":"你可以把 Go 的 `context` 想象成"}

event: text.delta
data: {"type":"text.delta","part_id":"p_2","delta":"餐厅里的**取餐号牌**：客人取消订单时，后厨所有环节都能立刻收到通知停止做菜。"}

event: text.end
data: {"type":"text.end","part_id":"p_2"}

event: conversation.updated
data: {"type":"conversation.updated","conversation_id":"conv_m5ab1c2d","title":"Go context 通俗解释","updated_at":"2026-12-18T07:01:12Z"}

event: run.completed
data: {"type":"run.completed","run_id":"run_01jf9b","conversation_id":"conv_m5ab1c2d","finish_reason":"stop","usage":{"input_tokens":128,"output_tokens":64}}

data: [DONE]
```

---

## 5. 错误码映射表

| `error.code` | HTTP 状态码 / SSE 位置 | 触发原因 | 客户端建议行为 |
|---|---|---|---|
| `unauthorized` | `401` | 未登录或 Token 失效 | 跳转登录或刷新 Token |
| `invalid_input` | `400` | 输入为空或 JSON 参数非法 | 提示用户输入内容 |
| `profile_not_found` | `400` | 请求了不存在的 Profile | 回退默认 Profile |
| `conversation_not_found` | `404` | 会话不存在或无权访问 | 刷新会话列表 |
| `session_busy` | `409` | 该会话正在流式生成中 | 提示等待完成或先点击停止 |
| `rate_limited` | `429` | 超过单用户频率或并发流限制 | 提示稍后重试 |
| `session_locked` | `503` | 底层会话文件/分布式锁冲突 | 稍后自动重试 |
| `limit_exceeded` | SSE `run.error` | 触发 `MaxTurns` / `MaxToolCalls` / 重复调用护栏 | 在气泡内展示提示 |
| `model_error` | SSE `run.error` | 上游 LLM 限流、鉴权失败或网络异常 | 展示“模型服务繁忙，请重试” |
| `storage_error` | SSE `run.error` | 会话持久化写入失败 | 提示重试 |
| `internal_error` | `500` / SSE `run.error` | 未预期服务端异常 | 上报 `request_id` 排查 |

---

## 6. Phase 2 预留扩展接口（向后兼容）

以下能力已由底层 `MAgent` 原生支持，待 M1 跑通后直接按需开放，不破坏 M1 契约：

| 能力 | 预留接口 | 对应 SDK 能力 |
|---|---|---|
| **重新生成** | `POST /api/v1/conversations/:id/messages/:message_id/regenerate` | `sess.Rewind(parentID)` + `sess.Continue()` |
| **编辑重问并分叉** | `POST /api/v1/chat`（携带 `parent_message_id`） | `sess.Rewind(parentID)` + `sess.Prompt()` |
| **运行中插话纠偏** | `POST /api/v1/conversations/:id/steer` | `sess.Steer(ctx, in)` |
| **消息反馈** | `POST /api/v1/conversations/:id/messages/:message_id/feedback` | 业务表记录点赞/点踩 |
| **高风险工具审批** | SSE `approval.required` + `POST /api/v1/conversations/:id/approvals/:approval_id` | `session.Approver` 异步协调 |
