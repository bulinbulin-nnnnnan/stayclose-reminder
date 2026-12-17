# StayClose reminder

StayClose 的提醒调度服务，独立 Go module，独立 MySQL/Redis，同时提供：

- gRPC 排程/取消接口（默认 `:9090`）
- HTTP healthz（默认 `:8081`）
- Redis 延迟队列、邮件发送、重试、死信

```
stayclose-reminder/
  cmd/reminder/
  internal/
    config/ database/ grpcserver/ mailer/ model/ queue/ schedule/ scheduler/ worker/
  migrations/001_init.sql
  .env / .env.example
  Dockerfile
  docker-compose.yml
  README.md
```

gRPC stub 来自独立模块 `github.com/bulinbulin-nnnnnan/stayclose-grpc/reminder`，通过 `go.mod` 依赖。

## gRPC 方法

服务：`stayclose.reminder.v1.ReminderService`

### Schedule

`rpc Schedule(ScheduleRequest) returns (ScheduleResponse)`

- 请求携带 `Relation` 完整快照：`user_id`、`relation_id`、`name`、`email`、`likes`、`birthday`、生日提醒设置、`events[]`、`version`（relation.updated_at 的 UnixMilli）、`timezone`
- 计算生日/事项的下一次触发时间，写入延迟队列
- **替换语义**：先清理该关系旧任务，再写入新任务
- 版本更旧或关系已取消时返回 `skipped=true`，不复活旧任务

### Cancel

`rpc Cancel(CancelRequest) returns (CancelResponse)`

- 参数：`user_id`、`relation_id`、`event_id`（0 表示整段关系）、`version`
- 删除数据库排程索引和 Redis ZSet 中的对应任务
- 乱序的旧版本取消请求会被跳过

## 延迟队列

| key | 类型 | 说明 |
|---|---|---|
| `reminder:delay` | ZSet | 待触发任务，score 为 Unix 秒 |
| `reminder:processing` | ZSet | 已领取任务，score 为租约到期 |
| `reminder:dead` | ZSet | 死信 |
| `reminder:sent:<dedupe>` | String | 幂等标记，40 天 |
| `reminder:lock:<dedupe>` | String | 单次发送锁，2 分钟 |

member 为任务 JSON，包含发信与链式计算所需的全部字段（email、relation_name、likes、timezone、birthday 规则、event 规则、version）。worker 不再读取 api 数据库。

使用 Lua 原子领取（`ZRANGEBYSCORE + ZREM + ZADD processing`），失败指数退避，超过次数进入死信；成功后写 sent、计算下一期并重新入队。

## reminder 数据库

库名 `stayclose_reminder`：

- `reminder_jobs`：排程索引，保存 ZSet member 原文，用于取消/替换/Redis 恢复
- `reminder_relation_state`：关系维度版本与取消状态，拒绝乱序请求
- `reminder_delivery_logs`：sent / skipped / dead 投递记录

启动与周期性 `Reconcile` 会把数据库中的任务重新写回 Redis，覆盖 Redis 丢失或写入失败。

## 配置

复制 `.env.example` 为 `.env`：

- `MYSQL_DSN`：默认库名 `stayclose_reminder`
- `REDIS_ADDR` / `REDIS_DB`：reminder 自己的 Redis（本地建议 DB 1）
- `REMINDER_GRPC_ADDR`：默认 `:9090`
- `REMINDER_HTTP_ADDR`：默认 `:8081`
- `REMINDER_*`：轮询、批量、租约、重试、死信、恢复间隔
- `SMTP_*`：提醒邮件；`APP_ENV=dev` 且未配置时把邮件内容打印到日志
- `TIMEZONE`：默认 `Asia/Shanghai`

## 数据库迁移

```bash
mysql -h127.0.0.1 -uroot -p < migrations/001_init.sql
```

Docker 由 reminder compose 中的一次性 `migrate` 服务执行。

## 本地启动

```bash
cd server/stayclose-reminder
go run ./cmd/reminder
```

验证：

```bash
curl http://127.0.0.1:8081/healthz
```

独立构建/静态检查：

```bash
GOWORK=off go build ./...
GOWORK=off go vet ./...
```

## Docker 部署

reminder 需要先于 api 启动；两者通过 external network `stayclose` 通信。

```bash
docker network create stayclose

cd server/stayclose-reminder
docker compose up -d --build
```

- 对外端口：`8081`（healthz）、`9090`（gRPC）
- MySQL/Redis 只在 compose 内部网络，不映射端口
- 数据卷：`mysql_data`、`redis_data`
- `migrate` 一次性执行 `migrations/001_init.sql`
- api 通过 `reminder:9090` 访问本服务

## 仍存在的共享点

- `../stayclose-grpc/reminder/proto/reminder.proto`（协议定义；生成 Go 代码由 gRPC 独立模块提供）
- Docker external network `stayclose`
