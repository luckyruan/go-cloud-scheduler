# 日报 Orchestrator 实战

日报使用第一个项目的 Go 网关调用模型，通过第三个项目已有的调度服务和 Worker 执行。先跑默认 Single-Agent 得到基线，再用同一批演示数据切换到 Orchestrator 观察角色分工、记忆与额外开销。

一键安装和总超时、取消、失败恢复见 [Compose 与日报恢复](09-Compose与日报恢复.md)。

## 先分清进程和角色

```mermaid
flowchart LR
    U["手动触发日报"] --> R["日报服务"]
    S["调度器"] <-->|"维护执行状态"| D[("PostgreSQL")]
    W["Worker"] -->|"领取、续租、回写"| S
    W -->|"调用某一个日报步骤"| R
    R -->|"事务提交步骤与执行实例，保存上下文和结果"| D
    R -->|"加载 Skill，发起模型调用"| G["Go AI Gateway"]
    G --> M["真实模型"]
```

Agent 是由角色指令、上下文和 Skill 组成的执行逻辑。多个 Agent 可以运行在同一个日报 Go 服务里。Worker 是执行 HTTP 任务的进程。调度器维护任务状态和租约。Orchestrator 的模型负责选择下一位要委派的 Agent，Go 协调循环负责可靠提交与推进。

| 模式 | 工作顺序 |
| --- | --- |
| `single`（默认） | 一个日报 Agent 选取数 Skill，读取事实，再在同一个任务中调用写作 Skill。 |
| `orchestrated` + `snapshot` | 数据 Agent → Orchestrator → 分析 Agent → 写作 Agent。Orchestrator 可以选择直接分析，跳过前一天的补查。 |
| `orchestrated` + `compare` | 数据 Agent → Orchestrator → 数据 Agent 补查前一天 → 分析 Agent → 写作 Agent。缺少补查数据时，流程会停在对应失败步骤。 |

## 在 Windows 上从 WSL 启动

以下命令假定 PostgreSQL、Redis、调度器和 Worker 已启动，且各进程可以互相访问。直接在 WSL 运行时，以下示例使用调度器 `8090`、Go 网关 `8091`、日报服务 `8092`。如果使用容器，把 `REPORT_WORKER_URL` 配成 Worker 能访问的日报服务地址。

1. 在调度数据库按编号应用 [日报迁移](../migrations/004_daily_reports.sql)、[生命周期迁移](../migrations/005_report_lifecycle.sql)和[记忆策略迁移](../migrations/006_report_memory_policy.sql)，再导入 [演示数据](../examples/daily-report-data.sql)。

   ```bash
   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/004_daily_reports.sql
   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/005_report_lifecycle.sql
   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/006_report_memory_policy.sql
   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f examples/daily-report-data.sql
   ```

2. 给 Go 网关配置真实模型供应商。本地验证使用 llama.cpp 和 Qwen2.5-0.5B-Instruct。模型服务监听 `127.0.0.1:8093`，下面是启动 Go 网关时使用的供应商配置。远程供应商的密钥留在网关配置中，日报服务使用的是网关签发的访问密钥。Skill 选择需要供应商支持 Chat Completions 的 JSON Schema 响应格式。

   ```bash
   export PROVIDERS_JSON='[{"name":"qwen-local","baseUrl":"http://127.0.0.1:8093","model":"qwen2.5-0.5b-instruct","priority":1}]'
   # 在 go-ai-gateway 项目中设置其 DATABASE_URL 与 REDIS_ADDRESS 后运行
   go run ./cmd/server
   ```

   模型启动参数可参考 [llama.cpp server](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md) 和 [Qwen 模型页](https://www.modelscope.cn/models/Qwen/Qwen2.5-0.5B-Instruct-GGUF)。本地 llama-server 使用 `--alias qwen2.5-0.5b-instruct --host 127.0.0.1 --port 8093`。

3. 在调度项目目录启动日报服务。`DATABASE_URL` 使用与调度器相同的数据库。示例中的 `sk-local-demo` 来自网关的本地演示数据库。

   ```bash
   export REPORT_API_KEY="$(openssl rand -hex 24)"
   export REPORT_GATEWAY_KEY=sk-local-demo
   export REPORT_MODEL=qwen2.5-0.5b-instruct
   go run ./cmd/report
   ```

4. 用相同的 `REPORT_API_KEY` 访问 HTTP 接口。另开终端时需要设置同一环境变量。

   ```bash
   curl -fsS http://127.0.0.1:8092/skills -H "X-API-Key: $REPORT_API_KEY"
   python3 examples/check_daily_report.py --goal compare
   python3 examples/check_daily_report.py --mode orchestrated --goal snapshot
   python3 examples/check_daily_report.py --mode orchestrated --goal compare
   ```

   每条命令返回 `reportId`、阶段状态、Skill 调用、耗时及模型用量。用同一模式和目标再运行一次，可加 `--memory-source <上一份的 reportId>` 检查记忆引用。如果只想查看单份日报，用 `GET /reports/{reportId}`。

## 按零基础读源码

| 顺序 | 先看哪个函数 | 它做什么 |
| --- | --- | --- |
| 1. 点生成 | [日报服务的 create](../internal/report/service.go) | 一次 SQL 建立日报和步骤。每一步预先分到一个执行 UUID，重启后也能找到同一项任务。 |
| 2. 提交并等待 | [协调器的 reconcile 和 advance](../internal/report/coordinator.go) | 上一步成功才提交下一步。轮询任务状态。Orchestrator 选择直接分析时，同一数据库语句完成规划并跳过补查。 |
| 3. 派活 | [一次性提交 SubmitOneOff](../internal/store/one_off.go)、[Worker 的 run 和 execute](../cmd/worker/main.go) | 提交使用固定 UUID。Worker 主动领任务，持有租约，发出 HTTP 请求并回写。相同 UUID 和相同请求体向调度器重发会复用同一执行实例。 |
| 4. 调用 Skill | [Skill 注册表与 choose](../internal/report/skills.go)、[各角色的 SKILL.md](../internal/report/skills) | 角色只能加载兼容的 Skill。模型从允许动作中返回 JSON，Go 再校验并调用只读指标查询或推进分支。写作与分析 Skill 加载各自的指令。 |
| 5. 理解记忆 | [recall](../internal/report/memory.go)、[singleAgent 和 runAgent](../internal/report/agents.go) | 当次记忆是工具事实和步骤输出。跨次记忆限同模式、同目标、同角色的上一次成功日报，每次最多一条，只保留该角色选择的工具、路由或关注点。接口返回记忆来源。 |
| 6. 对上网关 | [模型客户端 complete](../internal/report/agents.go) | 调用第一个项目的 `/v1/chat/completions`，保存供应商、模型、请求 ID 和可用的 Token 用量。请求 ID 可以和网关数据库 `request_logs` 对照。 |
| 7. 保存和重试 | [executeStep](../internal/report/agents.go) | Worker 的请求签名绑定日报、步骤和执行 UUID。步骤结果只落库一次，已保存后重放同一步会复用结果。若进程在模型返回后、结果保存前退出，重试仍可能再次调用模型。 |

开发时试过让小模型直接写自由文本，观测到它把订单多 10 单写成增长 10%，也曾在单日快照里引入未提供的上周数据。最终版用 JSON Schema 让模型选择标题侧重和建议动作，由 Go 根据 PostgreSQL 的事实渲染数字与差值。模型决策保存在 `skillCalls[].action`，日报正文不用重复抄写模型生成的数字。

## 真实模型验收

在 Windows WSL2 上用 llama.cpp 运行 Qwen2.5-0.5B-Instruct，Go 网关路由到 `qwen-local`，调度器、Worker、PostgreSQL 和 Redis 均实际启动。演示数据中的当日订单 120 单，HTTP 请求 200 次、错误 3 次，错误率 1.50%。比较日报读取前一天 110 单、210 次请求、1 次错误，Go 算出订单增加 10 单，HTTP 错误率增加约 1.02 个百分点。

| 样本 | 实际路径 | 模型调用 | Token | 从提交到查询到成功 |
| --- | --- | ---: | ---: | ---: |
| Single-Agent 比较 | 同一 Agent 选取数和写作 Skill | 2 | 302 | 1.83 秒 |
| Single-Agent 比较复跑 | 读取上一份 Single-Agent 的记忆 | 2 | 346 | 1.52 秒 |
| Orchestrator 快照 | 选择 `analyze`，补查为 `SKIPPED` | 4 | 495 | 4.54 秒 |
| Orchestrator 比较 | 选择 `baseline`，补查后再分析 | 5 | 732 | 7.85 秒 |
| Orchestrator 比较复跑 | 取数、规划、补查、分析和写作均记录记忆来源 | 5 | 918 | 4.84 秒 |

这些是小样本的端到端实测，其中包括协调器和客户端轮询等待。对比同一比较目标，Orchestrator 获得了可独立追踪的路由、补查、分析和写作，但模型调用和 Token 增加，因此保留 Single-Agent 作为默认模式。这个样本验证了功能与调试粒度，尚未建立两种模式的规模性能曲线。

验收将日报中的 18 个模型请求 ID 与网关的 `request_logs` 逐一核对，均为 `qwen-local` 的 HTTP 200，合计 2,793 Token。未签名的步骤请求返回 401。重放已保存的步骤后，网关记录数保持不变。重复提交同一个执行 UUID 仍只有一条执行实例，以同一 UUID 提交不同内容返回 409。调度项目在真实 PostgreSQL 上执行了 Go 竞态测试，网关的 Go 竞态测试也通过。
