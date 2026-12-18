# Muxi Agent 整体架构设计总览（System Architecture）

> [!NOTE]
> 本文档是 **Muxi Agent** 全栈系统的顶层架构蓝图，定义系统边界、全链路拓扑、仓库组织、核心架构决策（ADR）与分阶段演进路线。各模块实现细节见以下三份专项设计文档：
> - **接口契约**：[api-spec.md](file:///Users/shanyujia/.gemini/antigravity/brain/e9fb0be5-826a-4fa0-8b61-9565acb490e4/api-spec.md)（REST + SSE 协议、同构 `parts[]` 数据模型、错误码）
> - **服务端设计**：[server-design.md](file:///Users/shanyujia/.gemini/antigravity/brain/e9fb0be5-826a-4fa0-8b61-9565acb490e4/server-design.md)（Go + Gin 嵌入 `MAgent` SDK、`SessionManager`、`EventAdapter`、存储演进）
> - **前端与共享包设计**：[web-design.md](file:///Users/shanyujia/.gemini/antigravity/brain/e9fb0be5-826a-4fa0-8b61-9565acb490e4/web-design.md)（独立 npm 包 `@muxi/agent-client`、React 19 + Rspack Web 端、`ccnubox_rn` 复用）

---

## 1. 系统定位与核心架构原则（ADR）

| 编号 | 架构决策 | 核心理由 |
|---|---|---|
| **ADR-01** | **Agent 服务是一等公民，多渠道平等接入** | `server` 独立部署与演进；**Web 端直连 Agent 服务，绝不绕道华师匣子**；华师匣子（`ccnubox-be/bff` + `ccnubox_rn`）只是平等的接入渠道之一，互不阻塞发版与容量 |
| **ADR-02** | **三仓库职责中立边界（`MAgent` / `MAgent-server` / `MAgent-web`）** | `MAgent`（纯 Go SDK）保持零服务侵入；`MAgent-server`（纯 Go + Gin）保持中立后端仓，同时服务 Web、RN 与未来渠道；`MAgent-web`（纯 TS Turborepo Monorepo）专注前端与独立包 `@muxi/agent-client`，Go 与 TS 工具链零互相污染 |
| **ADR-03** | **对标主流 Chat App 的同构契约** | 对外统一 REST + SSE（`event` 与 `data.type` 双写），采用有序 `parts[]` 多块消息模型 + `part_id` 成对生命周期 + 首句懒建会话 + `run_id` 精确停止，流式渲染与刷新恢复共用同一模型 |
| **ADR-04** | **前端逻辑沉淀为独立零 DOM npm 包** | 协议类型、SSE 解析、API 客户端、Zustand 5 状态机与 `assistant-ui` 转换器独立发布为 **`@muxi/agent-client`**（编译期禁止 `DOM`），Web 与 `ccnubox_rn` 均通过 `useExternalStoreRuntime` 100% 复用 |
| **ADR-05** | **双端共用 `assistant-ui` 体系** | Web 使用 `@assistant-ui/react`（DOM），`ccnubox_rn` 使用官方原生包 `@assistant-ui/react-native`（原生 `FlatList`/`View`，非 WebView），实现一致的交互模型与开发范式 |
| **ADR-06** | **M1 聚焦核心闭环，暂不动 Tool** | M1 优先以 **Go + Gin + OpenAI 兼容协议 + React/Rspack Web** 跑通端到端多轮流式对话与持久化；协议与 `ToolRegistry` 保留完整插槽，M2/M3 按需挂载业务工具 |

---

## 2. 系统全景架构图

```mermaid
flowchart TB
    subgraph Clients["多渠道客户端（双端共用 @muxi/agent-client + assistant-ui 体系）"]
        subgraph WebApp["独立 Web 端 (MAgent-web / apps/web)"]
            WebUI["React 19 + Rspack + @assistant-ui/react"]
            WebPkg["@muxi/agent-client (window.fetch)"]
            WebUI --- WebPkg
        end

        subgraph MobileApp["华师匣子 App (ccnubox_rn)"]
            RNUI["Expo 56 + RN 0.85 + @assistant-ui/react-native"]
            RNPkg["@muxi/agent-client (expo/fetch)"]
            RNUI --- RNPkg
        end

        FutureCh["未来渠道 (飞书/QQ机器人 / 小程序 / 其他应用)"]
    end

    subgraph Edge["接入与边缘层"]
        WebGW["Agent 网关 / Nginx (HTTPS + CORS + 限流)"]
        BoxBFF["ccnubox-be / bff (Gin: 匣子渠道鉴权 + SSE 透传)"]
    end

    subgraph CoreServer["独立 Agent 核心服务 (MAgent-server · 纯 Go + Gin)"]
        HTTPAPI["httpapi (Gin 路由 / SSE Writer / 统一错误)"]
        Auth["auth (多渠道验签 -> auth.Identity 写入 ctx)"]
        Chat["chat (ChatService + EventAdapter 增量 Diff + 15s 心跳)"]
        Mgr["sessionmgr (活跃会话池 / 单会话锁 / 归属校验 / TTL 回收)"]
        Host["runtimehost (单例 Runtime / OpenAI / Profiles)"]
        Meta["SessionMetaStore (会话索引与标题)"]
        Tools["ToolRegistry (M1 空插槽，后续按需扩展)"]
    end

    subgraph SDK["MAgent Go SDK (muxi-Infra/MAgent · 零改动)"]
        Runtime["pkg/runtime (Profile / Tool / Skill 装配)"]
        Session["pkg/session (会话生命周期 / 事件流 / 压缩 / Rewind)"]
        Agent["pkg/agent (Turn 循环 / 护栏 / 并发调度)"]
        AI["pkg/ai (OpenAI Provider / 流归并 / 认证)"]
    end

    subgraph Infra["存储、模型与外部生态"]
        Store["store.Store (M1: JSONL / 生产: MySQL + Redis)"]
        LLM["OpenAI / OpenAI 兼容模型接口"]
        Nacos["配置中心 (M1: YAML / 生产: Nacos)"]
        BizSvc["外部业务服务 (M3 可选接入 ccnubox-be 微服务)"]
    end

    WebPkg --> WebGW --> HTTPAPI
    RNPkg --> BoxBFF --> HTTPAPI
    FutureCh --> WebGW

    HTTPAPI --> Auth --> Chat
    Chat --> Mgr
    Mgr --> Meta
    Mgr --> Host
    Tools --> Host

    Host --> Runtime --> Session --> Agent --> AI
    Chat --> Session

    Session --> Store
    AI --> LLM
    Nacos -.-> Host
    Tools -.-> BizSvc
```

---

## 3. 端到端核心交互时序（首句懒建会话 → 流式回复 → 自动标题 → 中止）

```mermaid
sequenceDiagram
    autonumber
    participant UI as Web / RN UI (assistant-ui)
    participant Store as @muxi/agent-client (Zustand + SSE)
    participant API as server/httpapi (Gin)
    participant Mgr as SessionManager & EventAdapter
    participant SDK as MAgent Session
    participant LLM as OpenAI API

    UI->>Store: onNew("解释一下 Go 的 context")
    Store->>Store: 乐观插入 user 消息与空 assistant 占位
    Store->>API: POST /api/v1/chat (conversation_id="", parts)
    API->>Mgr: AcquireOrCreate(ctx+Identity, "")
    Mgr->>SDK: rt.CreateSession(...) & Subscribe(adapter)
    Mgr->>SDK: sess.Prompt(authCtx, Input)
    API-->>Store: SSE run.started (run_id, conversation_id, is_new=true)
    Store-->>UI: 迁移草稿至新会话并插入侧边栏

    SDK->>LLM: Stream Chat Completions
    loop 流式生成（含可选思考块）
        LLM-->>SDK: Token chunks
        SDK-->>Mgr: MessageUpdate (30fps 合并累计 Partial)
        Mgr->>Mgr: 按 part_id 切片增量 delta
        Mgr-->>API: chan <- reasoning.delta / text.delta
        API-->>Store: SSE event + Flush()
        Store-->>UI: 按 part_id 原地追加，丝滑渲染 Markdown
    end

    SDK-->>Mgr: AgentSettled (nil)
    Mgr->>Mgr: 首轮生成标题并更新 MetaStore
    API-->>Store: SSE conversation.updated (title)
    API-->>Store: SSE run.completed (usage) + data: [DONE]
    Store-->>UI: 刷新侧边栏标题，结束流式态

    Note over UI,SDK: 若用户中途点击“停止”：前端立刻 AbortController.abort() + POST /conversations/:id/stop(run_id) -> sess.Abort()
```

---

## 4. 仓库组织与跨仓库依赖关系

采用 **3 仓库职责中立架构**（本地统一并排放在 `/Users/shanyujia/code/Muxi-agent/` 下，跨仓联调 `MAgent` 与 `MAgent-server` 时使用本地不提交的 `go.work`）：

```text
/Users/shanyujia/code/
├── Muxi-agent/                         # 本地父工作目录（非 Git 仓；可放本地忽略的 go.work）
│   ├── MAgent/                         # [仓库 1: muxi-Infra/MAgent] 纯 Go Agent Runtime SDK
│   │
│   ├── MAgent-server/                  # [仓库 2: muxi-Infra/MAgent-server] 纯 Go + Gin 中立核心服务
│   │   ├── cmd/server/                 # 服务入口与优雅退出
│   │   ├── internal/                   # auth / config / runtimehost / sessionmgr / chat / store / httpapi
│   │   ├── configs/                    # config.yaml + profiles/
│   │   ├── contracts/                  # 跨语言接口契约权威源（api-spec.md / openapi.yaml）
│   │   └── deploy/                     # Dockerfile / docker-compose.yml / nginx.conf
│   │
│   └── MAgent-web/                     # [仓库 3: muxi-Infra/MAgent-web] 纯 TS Turborepo Monorepo
│       ├── turbo.json                  # 前端构建 / 测试 / 类型检查缓存编排
│       ├── pnpm-workspace.yaml         # ["apps/*", "packages/*"]
│       ├── apps/
│       │   └── web/                    # React 19 + Rspack + @assistant-ui/react（直连 MAgent-server）
│       └── packages/
│           └── agent-client/           # 独立 npm 包：@muxi/agent-client（Rslib 构建，零 DOM）
│
├── ccnubox-be/                         # [外部渠道后端] 仅 bff 透传 SSE 至 MAgent-server
└── ccnubox_rn/                         # [外部渠道 App] Expo 56，安装 @muxi/agent-client + @assistant-ui/react-native
```

---

## 5. 全栈技术栈选型总表

| 层级 | 仓库 / 路径 | 核心技术选型 | 说明 |
|---|---|---|---|
| **Agent 内核** | `MAgent` | Go 1.25 (`runtime → session → agent → ai → schema`) | 现有独立 SDK 仓，零侵入、独立发 Go Tag |
| **中立服务端** | `MAgent-server` | Go + **Gin** + OpenAI 兼容协议 + JSONL（M1） | 纯 Go 仓库，零 Node 污染，平等服务 Web / RN / 未来渠道 |
| **共享客户端包** | `MAgent-web/packages/agent-client` | TypeScript + **Rslib** + **Zustand 5** (`peerDep`) | 独立发版 npm 包 `@muxi/agent-client`，编译期禁用 `DOM` |
| **Web 前端** | `MAgent-web/apps/web` | **React 19** + **Rspack** + **`@assistant-ui/react`** | 与 `agent-client` 共处 `MAgent-web` Turborepo 实时联动 |
| **App 前端** | `ccnubox_rn` | Expo 56 + React 19.2 + **`@assistant-ui/react-native`** + `expo/fetch` | 纯原生渲染（非 WebView），直接 `pnpm add @muxi/agent-client` |
| **生产基础设施** | M2 / M3 演进 | MySQL (`store.Store`) + Redis（锁/PubSub）+ Nacos + OpenTelemetry | 均通过现有接口插槽平滑替换，零重构核心链路 |

---

## 6. 关键跨端红线（研发必读）

1. **零 DOM 编译守卫**：`packages/agent-client/tsconfig.json` 严格限定 `"lib": ["ES2022"]`，不得引入 `DOM`，网络依赖通过 `FetchLike` 注入，保证 RN 零兼容风险。
2. **RN 严禁混装 Web UI 包**：`ccnubox_rn` 只能装 `@assistant-ui/react-native`，严禁安装 `@assistant-ui/react`。
3. **SSE 全链路禁缓冲**：Go `http.Server` 设 `WriteTimeout: 0`；响应头带 `X-Accel-Buffering: no`；Rspack `devServer` 设 `compress: false`；`ccnubox-be/bff` 透传路由豁免 Gzip/超时并设 `FlushInterval: -1`。
4. **SDK 并发与增量约束**：`Subscribe` 回调绝不做阻塞 I/O；`MessageUpdate.Partial` 必须在服务端切片为增量 `delta`；流式运行中 `ActivePath()` 返回 `ErrBusy`，需结合缓存与 `sess.State()` 降级返回 `streaming_message`。
5. **凭证安全隔离**：API Key 仅通过 `runtime.Config.GetAPIKey` 动态提供，严禁写入 `ai.Model.Headers` 防止明文落盘进会话 JSONL。
6. **会话归属隔离**：所有会话读写/停止/删除强制校验 `ownerID`，越权统一返回 `404`，防止 ID 探测。

---

## 7. 分阶段实施路线图

| 里程碑 | 范围 | 核心交付与验收标准 |
|---|---|---|
| **M1：核心闭环 MVP（当前阶段）** | `MAgent-server` + `MAgent-web`（`packages/agent-client` + `apps/web`；OpenAI 协议，Tool 暂不动） | 1. `MAgent-server` 跑通全部 `/api/v1/*` 接口与 SSE 流，`go test -race ./...` 全绿；<br>2. `@muxi/agent-client` 通过零 DOM `typecheck`、`vitest` 单测与 `rslib build`；<br>3. `MAgent-web/apps/web` 完成首句懒建会话、流式 Markdown/思考渲染、刷新恢复历史、侧边栏切换/重命名/删除、点击停止精准中止 |
| **M2：多渠道正式化 & App 接入** | `MAgent-web` 登录态 + `ccnubox-be/bff` 透传 + `ccnubox_rn` 原生聊天页 | 1. Web 独立接入正式鉴权并支持重新生成 / 编辑分叉 / 图片多模态；<br>2. `ccnubox-be/bff` 增加极薄 SSE 透传至 `MAgent-server`；<br>3. `ccnubox_rn` 安装 `@muxi/agent-client` + `@assistant-ui/react-native` 跑通原生流式聊天 |
| **M3：工具生态 & 生产集群化** | `MAgent-server/internal/tools` + MySQL `store.Store` + Redis + Nacos + OTel | 按需挂载通用/校园业务 Tools，升级多实例集群存储与配置热更新，通过并发压测与可观测性验收 |
