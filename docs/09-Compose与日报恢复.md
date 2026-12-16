# Compose 一键启动与日报恢复

## 启动并验证

从 `go-cloud-scheduler` 目录运行，`go-ai-gateway` 放在同级目录。使用支持 Linux 容器的 Docker Engine 和 Compose v2。

Windows PowerShell 可用 `./deploy/start-reports.ps1` 启动整套环境、等待验收并显示结果。它依次运行下面三条命令。

```powershell
docker compose --profile reports up -d --build
docker compose --profile reports wait report-verify
docker compose --profile reports logs report-verify
```

第一条命令启动调度器、Worker、日报服务、Go 网关、两个 PostgreSQL 数据库、Redis 和本地 Qwen。迁移容器先检查数据库版本，执行应用后退出。模型准备容器下载约 429 MB 权重、校验 SHA-256 并缓存到 Docker 卷。验证容器会等日报接口、网关和模型就绪后开始。

验证依次生成 Single-Agent 对比日报、相同目标的记忆复跑、Orchestrator 单日快照、Orchestrator 对比日报及其记忆复跑。它检查数据库事实、是否补查、各步骤 Skill、模型请求 ID 和跨日报的记忆来源。日志最后出现 `PASS: Single-Agent, both Orchestrator branches, and cross-report memory` 表示全部通过。再次验收可用 `docker compose --profile reports run --rm report-verify`。

开发环境的日报接口绑定在 `127.0.0.1:8092`，默认密钥是 `local-report-key`。可以在启动前设 `REPORT_API_KEY`。停止容器用 `docker compose --profile reports down`，模型缓存和数据库卷会保留。启动依赖使用 Compose 的一次性任务完成条件。[Compose 启动顺序](https://docs.docker.com/compose/how-tos/startup-order/)

## 试用超时、取消和恢复

```powershell
$base = 'http://127.0.0.1:8092'
$headers = @{ 'X-API-Key' = 'local-report-key' }
$body = @{ date = '2026-12-15'; mode = 'orchestrated'; goal = 'compare'; timeoutSeconds = 60 } | ConvertTo-Json
$job = Invoke-RestMethod "$base/reports" -Method Post -Headers $headers -ContentType 'application/json' -Body $body
Invoke-RestMethod "$base/reports/$($job.reportId)" -Headers $headers
```

- **超时**从提交开始计时，包括等待 Worker、取数、模型调用和写回。默认 300 秒，可传 1 至 3,600 秒。超过期限的日报会变为 `TIMED_OUT`，仍在队列或执行中的任务会取消。
- **取消**对运行中的日报发送 `POST /reports/{id}/cancel`。重复取消已取消的日报返回同一状态。取消会撤销在途任务的领取令牌，并通知执行中的 Agent 中断上游请求。
- **恢复**对 `FAILED` 或 `TIMED_OUT` 的日报发送 `POST /reports/{id}/retry`。重新计时并为需要重跑的步骤生成新执行 ID。已成功、已跳过的步骤继续沿用。已经产生过调度记录的旧 ID 保存在 `previousExecutionIds` 中。主动取消的日报保持终止状态。

## 顺着源码读

1. **HTTP 请求进入日报服务。** [service.go](../internal/report/service.go) 的 `create` 用一条 SQL 建日报和步骤。数据库保存 `deadline_at`，所以进程重启后计时仍有效。
2. **协调器提交当前步骤。** [coordinator.go](../internal/report/coordinator.go) 的 `enqueue` 锁住日报记录，在同一事务里把步骤设为 `QUEUED`，并写入 scheduler 的执行表。这样取消与派发共用同一把锁。Worker 仍通过调度器的 HTTP 接口领取、续租和上报。
3. **Worker 执行并传递尝试次数。** [Worker 的 execute](../cmd/worker/main.go) 发出 HTTP 调用。它发送当前的尝试次数，日报服务会用它区分同一执行 ID 的不同接管轮次。
4. **停止会沿请求传下去。** [lifecycle.go](../internal/report/lifecycle.go) 的 `stop` 同时更新日报和执行实例，并清空领取令牌。Agent 执行时使用日报的截止时间，后台查询发现取消或已被接管就取消 Go 的 `context`。晚回来的结果还需要通过 `saveResult` 的事务检查。
5. **恢复只补失败处。** 同一文件的 `resume` 换掉未完成步骤的执行 ID，更新截止时间。协调器仍按原先的依赖顺序推进。例如分析失败时，已完成的取数和规划会直接复用，恢复后只跑分析和写作。

## 故障回归

在真实 PostgreSQL 上运行 `TestReportLifecycleWithPostgres`。测试使用可控的模型 HTTP 端点，在确定的步骤挂起或报错，调度器 API、Worker、租约和 PostgreSQL 都使用实际实现。

```bash
TEST_DATABASE_URL='postgres://user:pass@127.0.0.1:5432/scheduler_test?sslmode=disable' \
  go test -race -count=1 -v ./cmd/worker -run TestReportLifecycleWithPostgres
```

覆盖在途模型调用被取消、3 秒总期限触发及恢复、分析连续失败两次后从原处恢复、Worker 离线后由新 Worker 使用原执行 ID 接管。GitHub Actions 已配置 PostgreSQL，常规 Go 测试会自动运行这些场景。

## 本次实跑

在 Windows WSL2 上使用独立 Docker Engine 28.5.2 和 Compose 2.40.3，从新卷启动整套环境。迁移通过，权重校验通过，`report-verify` 退出码为 0。下面是本次实测，耗时包含流程推进和客户端轮询。

| 用例 | 耗时 | 模型调用 | Token |
| --- | ---: | ---: | ---: |
| Single-Agent 对比 | 2.20 秒 | 2 | 302 |
| Single-Agent 记忆复跑 | 1.53 秒 | 2 | 346 |
| Orchestrator 单日快照，跳过补查 | 6.16 秒 | 4 | 495 |
| Orchestrator 对比，补查前一天 | 6.77 秒 | 5 | 732 |
| Orchestrator 对比记忆复跑 | 8.61 秒 | 5 | 918 |

五个用例的 18 个模型请求 ID 都在网关 PostgreSQL 的 `request_logs` 中查到，供应商是 `qwen-local`，响应状态均为 HTTP 200，合计 2,793 Token。

在同一套容器中停止 Worker 后，排队日报可以取消。设为 2 秒的日报会进入 `TIMED_OUT`，相应执行实例被取消且领取次数为 0。再停止网关，日报用尽 2 次尝试后进入 `FAILED`。恢复网关后对原日报执行重试，报告 ID 保持不变，失败步骤获得新执行 ID，随后成功生成日报。

另外，真实 PostgreSQL 的 Go 竞态回归验证了在途模型请求真的收到取消、3 秒期限后的重跑、成功前序步骤被保留、Worker 断开后由新 Worker 接管原执行实例。网关的 Go 竞态测试也通过。
