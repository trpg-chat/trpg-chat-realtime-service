# TRPG Chat 实时服务

实时服务为 TRPG Chat 提供服务器发送事件（SSE）和兼容旧客户端的 WebSocket。它订阅 API 发布到 Redis 的实时事件，并通过只读 PostgreSQL 连接检查用户会话和频道权限。会话、消息记录和数据库迁移由配套的 TRPG Chat HTTP API 管理。

## 构建

需要 Java 21 和 Maven。

```sh
mvn -B clean verify
```

构建产物为 `target/trpg-realtime.jar`。运行时需要 HTTP API 对应版本已迁移的 PostgreSQL 数据库，以及与该 API 共用的 Redis。数据库连接使用 `DATABASE_URL`、`DATABASE_USER` 和 `DATABASE_PASSWORD`，Redis 连接使用 `REDIS_HOST` 和 `REDIS_PORT`。服务可通过 `PORT` 指定监听端口，默认端口为 8080。

## 接口

- `GET /events?channelId=…` 建立频道事件流，`GET /events?scope=unread` 建立账号级事件流。两者均使用 HTTP API 签发的 `trpg_session` Cookie。
- `/ws?channelId=…` 为旧客户端提供兼容的 WebSocket 接口。
- `GET /actuator/health` 检查 PostgreSQL、Redis 和实时事件订阅状态。

本项目采用 Apache License 2.0，详见 [LICENSE](LICENSE)。
