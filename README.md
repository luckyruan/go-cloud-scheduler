# Go 分布式 Agent 工作流与调度平台

用 Go 搭建的 Agent 工作流和分布式 HTTP 任务调度平台。调度器将 Cron 触发和手动触发持久化为执行实例，多个 Worker 通过 PostgreSQL 行锁并发领取。日报服务在同一调度层上运行，支持 Single-Agent 和 Multi-Agent Orchestrator，通过 Go 模型网关调用本地 Qwen。

## 运行日报工作流

安装 Git、支持 Linux 容器的 Docker 和 Docker Compose v2。在同一个父目录下检出平台和模型网关。从 `go-cloud-scheduler` 目录启动日报与监控服务。

```bash
git clone https://github.com/luckyruan/go-cloud-scheduler.git
git clone https://github.com/luckyruan/go-ai-gateway.git
cd go-cloud-scheduler
docker compose --profile reports --profile monitoring up -d --build
docker compose --profile reports wait report-verify
docker compose --profile reports logs report-verify
```

首次启动会下载并校验约 429 MB 的 Qwen 权重。`report-verify` 会用内置数据验证两种 Agent 模式、Orchestrator 的分支和跨日报记忆。

```bash
curl -X POST http://127.0.0.1:8092/reports \
  -H 'X-API-Key: local-report-key' \
  -H 'Content-Type: application/json' \
  -d '{"date":"2026-12-15","mode":"orchestrated","goal":"compare"}'
```

用返回的 `reportId` 请求 `GET /reports/{id}` 查询进度和结果。`POST /reports/{id}/cancel` 取消运行中的日报，`POST /reports/{id}/retry` 从失败或超时处恢复。更多示例见 [日报 API 与恢复](docs/09-Compose与日报恢复.md)和[源码导读](docs/08-日报Orchestrator实战.md)。

Grafana 位于 `http://127.0.0.1:3000`，本地默认账号为 `admin`，密码为 `monitor-dev-password`。打开 **Daily Reports and Scheduler** 查看队列积压、步骤耗时、重试和 Token 用量。[监控与两种模式的对照数据](docs/10-监控与日报对照评测.md)

使用 `docker compose --profile reports --profile monitoring down` 停止整套环境。

## 功能

- 使用 `FOR UPDATE SKIP LOCKED` 领取待执行任务。
- 通过执行心跳续租，支持租约超时接管和失败重试。
- 使用领取令牌校验心跳与结果上报，为同一执行实例的重试提供稳定的下游幂等键。
- 通过 `/metrics` 暴露任务领取与完成指标。

## 技术栈

- Go 1.23、标准库 `net/http`
- PostgreSQL 17、`FOR UPDATE SKIP LOCKED`
- Prometheus 指标
- Docker Compose、Kubernetes
- `robfig/cron`、`pgx`

## 单独运行任务调度器

```bash
docker compose up -d --build
curl http://localhost:8090/healthz
```

每个 Worker 使用自己的容器主机名作为 ID，默认有 1 个执行槽位。PowerShell 下可启动 4 个副本，每个副本设置 32 个槽位。

```powershell
$env:WORKER_CONCURRENCY = '32'
$env:WORKER_POLL_INTERVAL = '50ms'
docker compose up -d --build --scale worker=4
```

Worker 有空位时才领取，每次按可用槽位领取最多 8 条。队列空时按 `WORKER_POLL_INTERVAL` 轮询，默认间隔 1 秒。进程心跳单独上报槽位容量，每条运行中的实例仍独立续租。

### 验证并发

```bash
# 验证槽位上限及第 129 条任务在空出槽位后才会被领取
go test -race -v ./cmd/worker -run TestWorkersRespectCapacityAndReach128ActiveRequests

# 使用本地测试库，运行真实调度 API、领取事务和完成上报
TEST_DATABASE_URL='postgres://user:pass@127.0.0.1:5432/scheduler_test?sslmode=disable' \
  go test -race -v ./cmd/worker -run TestPostgresWorkersReach128
```

数据库测试在独立 schema 中创建和清理测试数据。业务 HTTP 端点会等到 128 个不同执行实例都到达后才放行，测试确认第 129 条在槽位满时仍为待领取，随后检查每条实例的成功状态。

一次 Windows WSL2 本地验证使用 PostgreSQL 14、1 个调度服务和 4 个独立 Worker 进程，每个 Worker 32 个执行槽位。业务 HTTP 端点同时收到 128 个不同执行实例，数据库最终记录 128 条成功。这个数字是业务请求同时在途的峰值，吞吐量需要用持续到达的任务另行测量。

持续积压下的任务完成速率及 SQL 瓶颈见 [持续压测与领取优化](docs/07-持续压测与领取优化.md)。

### 创建每分钟执行一次的 HTTP 任务

```bash
curl -X POST http://localhost:8090/api/v1/tasks \
  -H "X-API-Key: local-scheduler-key" \
  -H "Content-Type: application/json" \
  -d '{"name":"health-check","cronExpression":"*/1 * * * *","payload":{"url":"http://app:8090/healthz","method":"GET"},"timeoutSeconds":10,"maxRetries":3,"enabled":true}'
```

对返回的任务 ID 调用 `POST /api/v1/tasks/{id}/trigger` 可立即触发。通过 `GET /metrics` 查看指标。

### 停止环境

```bash
docker compose down
```

## 核心接口

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/api/v1/tasks` | 创建 Cron 任务 |
| GET | `/api/v1/tasks` | 查询任务 |
| POST | `/api/v1/tasks/{id}/trigger` | 手动触发 |
| POST | `/api/v1/executions/claim?workerId=x` | Worker 领取任务，可传 `limit=2..32` 批量领取并返回数组 |
| PUT | `/api/v1/executions/{id}` | 以固定 UUID 幂等提交一次性 HTTP 任务 |
| GET | `/api/v1/executions/{id}` | 查询执行状态、尝试次数和错误 |
| POST | `/api/v1/executions/{id}/complete` | 上报结果 |
| POST | `/api/v1/executions/{id}/heartbeat` | 执行续租，携带 `workerId` 和 `claimToken` |
| POST | `/api/v1/workers/heartbeat` | Worker 心跳 |
| GET | `/metrics` | Prometheus 指标 |

## 升级

Compose 会先检查并应用数据库迁移。手动部署按编号依次应用 `migrations` 中的脚本，日报服务当前需要应用到 [006 记忆策略迁移](migrations/006_report_memory_policy.sql)。索引迁移会扫描执行实例表，已有大表可安排在低峰窗口执行。

详细设计见 [架构文档](docs/01-项目介绍与架构.md)。
