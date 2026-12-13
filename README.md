# Go 云原生分布式任务调度平台

Go 实现的分布式 HTTP 任务调度平台，支持 Cron 定时和手动触发。调度服务将触发记录持久化为执行实例，多个 Worker 通过 PostgreSQL 行锁并发领取并执行。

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

## 快速启动

```bash
docker compose up -d --build
curl http://localhost:8090/healthz
```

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
| POST | `/api/v1/executions/claim?workerId=x` | Worker 领取任务 |
| POST | `/api/v1/executions/{id}/complete` | 上报结果 |
| POST | `/api/v1/executions/{id}/heartbeat` | 执行续租，携带 `workerId` 和 `claimToken` |
| POST | `/api/v1/workers/heartbeat` | Worker 心跳 |
| GET | `/metrics` | Prometheus 指标 |

## 升级

已有数据库先应用 [领取令牌迁移](migrations/002_claim_token.sql)，再同步升级调度服务与 Worker。

详细设计见 [架构文档](docs/01-项目介绍与架构.md)。
