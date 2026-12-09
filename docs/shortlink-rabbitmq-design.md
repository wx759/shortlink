# Shortlink 访问统计消息链路改造设计

> 状态：第一版实现已落地，尚待运行验收  
> 日期：2026-12-09  
> 仓库：[wx759/shortlink](https://github.com/wx759/shortlink)  
> 源码基线：[`f9da355`](https://github.com/wx759/shortlink/tree/f9da355b60305dcf8d72c715d59004f61ec4e014)  
> 改造范围：Redis Streams → RabbitMQ，重点完善访问统计链路的消息可靠性、消费幂等、异常恢复与可观测性。

## 1. 改造背景与目标

当前系统在短链接跳转时构建访问统计事件，通过 Redis Streams 异步执行 PV、UV、UIP、地域、浏览器、设备及访问日志等统计操作，降低重定向请求对统计数据库写入的依赖。

现有实现已经具备生产者、消费者及 Redis 幂等处理模块，但消费确认时机、异常重试、业务事务和事件标识等存在不足。引入 RabbitMQ 的目的不是简单替换技术栈，而是构建一条可验证、可恢复的消息处理链路。

### 1.1 核心目标

- 生产端能够识别消息确认成功、失败、路由失败及结果未知，并执行有界重试或失败记录。
- 消费端在数据库事务提交后才确认消息，支持消费者进程重启后的未确认消息恢复。
- 通过稳定的业务事件 ID 与数据库唯一约束，避免重复投递造成重复统计。
- 临时故障采用有限次数的延迟重试，永久故障或超过上限的消息进入死信队列。
- 将消息存储与 Redis 缓存资源隔离，支持独立调整消费并发，监控消息积压与失败。
- 通过故障注入、集成测试及压测验证上述能力，而不是仅验证接口能运行。

### 1.2 范围与设计取舍

- 第一版保留现有 Spring Boot 聚合部署方式。Producer、Consumer 仍在同一个 Java 进程中，RabbitMQ、Redis、MySQL 各自为独立服务；不拆微服务。
- 保留短链接生成、重定向查询、缓存、布隆过滤器、Redisson 锁、现有统计查询接口及表结构主体。
- 第一版采用一个 Direct Exchange 和一个统计业务主队列；风控、日志独立订阅作为未来扩展，不为尚不存在的业务提前拆队列。
- 默认优先保障核心重定向：统计发布异常应在有界时间内降级并留痕。第一版不承诺所有访问事件端到端零丢失；需要跨生产者进程恢复时，再引入持久化 Outbox（见第 7 节）。
- 第一版保留现有 UV/UIP 首访标记业务语义，单独记录其一致性限制；如要求严格 UV/UIP 准确性，需完成第 7 节的增强设计。
- 本文前半部分记录原实现与目标设计。第一版实现参数见应用配置，故障测试与改造前后指标仍待验证。

## 2. 现有架构与执行流程

```mermaid
flowchart TD
    U[用户访问短链接] --> S[ShortLinkServiceImpl.restoreUrl]
    S --> C[查询 Redis 缓存 / 必要时查 MySQL]
    C --> B[构建统计 DTO / Redis Set 判断 UV 与 UIP]
    B --> P[ShortLinkStatsSaveProducer.send]
    P -->|XADD| R[(Redis Stream)]
    P --> H[HTTP 302 重定向]
    R -->|Consumer Group 拉取 / 自动确认| L[StreamMessageListenerContainer]
    L --> W[ShortLinkStatsSaveConsumer.onMessage]
    W --> I[Redis SETNX 幂等状态 0]
    I --> D[多张 MySQL 统计表更新 / 高德 HTTP 调用]
    D --> X[XDEL 删除 Stream 记录]
    X --> F[Redis 幂等状态 1]
```

说明：生产者在 HTTP 请求线程执行，消费者由 Spring Data Redis 监听容器异步调用；二者没有直接方法调用关系。当前代码先执行 XADD，再调用 `sendRedirect()`，异步的是统计消费，而不是整条统计链路。

### 2.1 主要源码模块

以下 Java 路径均相对于 `project/src/main/java/com/nageoffer/shortlink/project/`。

| 模块 | 文件 / 方法 | 当前职责 |
| --- | --- | --- |
| 请求入口 | `controller/ShortLinkController.java` | 接收短链接访问请求 |
| 业务生产 | `service/impl/ShortLinkServiceImpl.java`：`restoreUrl()`、`buildLinkStatsRecordAndSetUser()`、`shortLinkStats()` | 查询跳转地址、构建统计事件、调用生产者 |
| 事件模型 | `dto/biz/ShortLinkStatsRecordDTO.java` | 访问数据与 UV/UIP 首访标记 |
| 生产者 | `mq/producer/ShortLinkStatsSaveProducer.java` | 调用 Redis XADD |
| 监听配置 | `config/RedisStreamConfiguration.java` | 消费者组、消费线程池、批量读取及自动确认 |
| 消费者 | `mq/consumer/ShortLinkStatsSaveConsumer.java` | 幂等判断、统计落库、删除消息 |
| 幂等处理 | `mq/idempotent/MessageQueueIdempotentHandler.java` | Redis SETNX、状态 0/1、2 分钟 TTL |
| 常量 | `common/constant/RedisKeyConstant.java` | Stream Key、Group Key、缓存及锁 Key |
| 旧延迟队列 | `mq/producer/DelayShortLinkStatsProducer.java`、`mq/consumer/DelayShortLinkStatsConsumer.java` | 已标记 Deprecated，消费者启动入口被注释，不是当前重试链路 |

## 3. 当前方案存在的不足

P0：可靠性或统计正确性问题；P1：故障治理与扩展问题；P2：按业务规模考虑的架构增强。

| 编号 | 优先级 | 现有问题及源码证据 | 风险 | 修改方向 |
| --- | --- | --- | --- | --- |
| R01 | P0 | `RedisStreamConfiguration`：`autoAcknowledge(true)`（L87） | 消息接收时即自动确认，业务失败或进程宕机后不能依靠未确认消息自动恢复 | RabbitMQ 手动 ACK，数据库事务提交后确认 |
| R02 | P0 | `lastConsumed()`、`cancelOnError(false)`（L84–85）；消费者仅抛异常 | 继续订阅不等于重试，未看到 Pending 恢复及有限重试链路 | 未 ACK 自动重新入队；业务异常明确 NACK / 延迟重试 / DLQ |
| R03 | P0 | `onMessage()` 使用 Redis Stream `RecordId` 作为幂等键 | 同一业务事件重复 XADD 时生成不同 RecordId，无法识别重复发布 | 生产者生成稳定 `eventId`；重发复用原 ID |
| R04 | P0 | `MessageQueueIdempotentHandler`：状态 0/1 均为 2 分钟 TTL（L47、L68） | TTL 到期后重复执行；业务成功但状态未更新时无法确认实际结果 | 数据库唯一约束去重，和业务更新同事务 |
| R05 | P0 | `actualSaveShortLinkStats()` 多次 Mapper 写入，未见统一事务（L121 起） | 部分统计已提交、后续失败；重试可能重复增加部分指标 | 独立事务 Service，保证数据库写入整体提交或回滚 |
| R06 | P0 | `onMessage()`：先 `XDEL`（L111），再 `setAccomplish()`（L118） | 删除成功后进程崩溃，幂等状态仍为 0；两个状态无法原子更新 | 不再使用 XDEL / Redis 状态作为完成依据；事务提交后 ACK |
| R07 | P1 | `ShortLinkStatsSaveProducer.send()` 直接 XADD（L43），未见失败重试及事件持久化 | 网络超时时发布结果未知；进程崩溃会丢失尚未持久化的事件 | Confirm + Returns + 有界重试；强可靠场景使用 Outbox |
| R08 | P1 | 单线程监听池、`batchSize(10)`、固定消费者名（配置 L56–87） | 单实例消费串行，数据库及外部 HTTP 调用慢时积压；多实例消费身份不易区分 | 独立配置 listener concurrency、prefetch；以压测决定并发度 |
| R09 | P1 | `actualSaveShortLinkStats()` 同步请求高德 API（L148），并持有读锁 | 外部依赖故障影响整条统计链路；增加处理耗时 | 设置超时、地域降级；尽量在数据库事务之外获取地域信息，缩短锁持有时间 |
| R10 | P1 | `restoreUrl()` 先发送统计消息再重定向（L385–386 等） | 消息服务故障或发送变慢会影响跳转 | 核心路径有界超时、失败留痕及明确降级策略 |
| R11 | P1 | 构建统计事件时先更新 Redis UV/UIP Set（L455、L464、L475），再发送消息 | 入队失败但首访标记已被占用，后续访问可能低估 UV/UIP | 第一版保留并声明限制；严格一致性方案见第 7.2 节 |
| R12 | P1 | 成功后直接 XDEL；当前只有单个 Consumer Group | 无历史回放；未来新增消费者组可能还未读取就被删除 | 独立业务 Queue 与路由配置；若需要历史回放，另建事件归档 |
| R13 | P2 | Redis 同时用于缓存、锁、统计 Set、Stream；本地 Compose 未显式启用 AOF | 资源竞争及共同故障域；本地 Redis 快照间隔内可能丢失新写入 | RabbitMQ 独立存储和扩展；持久化及监控独立配置 |

补充：`throw new ServiceException(...)` 不会自动重试。当前 `onMessage()` 的第一个 `throw` 位于 try 之外，后面的 catch 不会捕获它；catch 中再次 `throw ex` 后，`setAccomplish()` 不会执行。监听框架可以处理异常，但不会凭异常本身让已自动确认的 Redis Stream 消息恢复投递。JVM 被强制终止时，catch/finally 也不保证有机会执行。

这些问题不等于 Redis Streams 无法可靠消费。保留 Redis Streams 同样可以采用手动 XACK、PEL、XAUTOCLAIM、业务 eventId 和事务修复。RabbitMQ 的优势在于其原生消息确认、自动重新入队、路由、死信及相对独立的消息基础设施；数据库事务和业务幂等仍需要应用自己实现。

## 4. 目标架构

```mermaid
flowchart TD
    U[用户请求] --> S[ShortLinkServiceImpl]
    S --> C[(Redis 缓存 / 锁 / 首访标记)]
    S --> P[统计事件 eventId + RabbitMQ Producer]
    P -->|Confirm + Returns / 有界处理| E[Direct Exchange]
    S --> H[302 重定向]
    E --> Q[主队列 stats.queue]
    Q --> W[Stats Listener / 手动 ACK]
    W --> T[StatsService 事务处理]
    T --> M[(MySQL 去重记录 + 统计数据)]
    T -->|事务提交或已处理| A[ACK]
    T -->|业务异常 / 回滚| F{是否可重试且未超上限}
    F -->|是| RE[Retry Exchange]
    RE --> RQ[Retry Queue / TTL 5s]
    RQ -->|TTL 到期 / DLX| E
    F -->|否| DE[Dead Exchange]
    DE --> DQ[DLQ / 排查 / 补偿]
    W -->|进程宕机 / 未 ACK| Q
```

图中失败分支表示消费者主动发布到重试或死信 Exchange，在目标消息确认且未被退回后才 ACK 原消息；不是一次 NACK 就能自动判断重试次数并选择不同队列。

### 4.1 RabbitMQ 拓扑

| 类型 | 建议名称 | 配置 / 用途 |
| --- | --- | --- |
| 主交换机 | `shortlink.stats.exchange` | Direct、durable |
| 主队列 | `shortlink.stats.queue` | durable；绑定 `shortlink.stats` |
| 重试交换机 | `shortlink.stats.retry.exchange` | Direct、durable |
| 重试队列 | `shortlink.stats.retry.queue` | durable、TTL 初值 5 秒；DLX 指向主交换机，routing key 为 `shortlink.stats` |
| 死信交换机 | `shortlink.stats.dead.exchange` | Direct、durable |
| 死信队列 | `shortlink.stats.dlq` | durable；保留失败消息供排查 |

重试、死信交换机分别使用 `shortlink.stats.retry`、`shortlink.stats.dead` 作为绑定键。消息设置 persistent，避免 auto-delete / exclusive 等临时队列属性。开发环境可先用单节点，生产级高可用另行配置 Quorum Queue、多节点及故障验证；单节点持久化不是高可用。

### 4.2 消息模型

在现有 `ShortLinkStatsRecordDTO` 上新增明确的 `eventId`（或创建单独事件封装类），保留原业务字段：

```json
{
  "eventId": "550e8400-e29b-41d4-a716-446655440000",
  "eventType": "SHORT_LINK_VISITED",
  "schemaVersion": 1,
  "fullShortUrl": "localhost:8003/abc123",
  "uv": "visitor-001",
  "uvFirstFlag": true,
  "uipFirstFlag": false,
  "remoteAddr": "192.0.2.1",
  "currentDate": "2026-12-09T12:00:00+08:00"
}
```

- 每一次真实访问生成一个新的 UUID；同一事件的生产者重发、消费者重新投递、延迟重试和死信补偿都保留原 eventId、原业务数据与原访问时间。
- `eventId` 是业务事件标识，不等于 Redis Stream ID、RabbitMQ deliveryTag 或每次发布的 CorrelationData ID。每次发布可使用独立 correlation ID 与 eventId 关联。
- 重试计数放在消息 header（例如 `retry-count`），不改变原事件。初始为 0，最多 3 次业务重试（共最多 4 次显式业务尝试）；连接断开造成的 broker 自动重投递不一定增加该计数，需单独监控，不能承诺所有实际执行次数最多 4 次。
- 不记录完整 IP、用户标识等敏感载荷到普通日志，死信数据设置访问权限和保留策略。

## 5. 各模块修改方案

### 5.1 基础设施与配置

- `compose.yaml`：添加 RabbitMQ 管理版镜像（固定经验证的版本）、AMQP 端口、管理端口、数据卷、健康检查；账号密码通过本地环境配置，避免生产环境沿用默认口令。
- `project/pom.xml`：增加 `spring-boot-starter-amqp`，使用现有 Spring Boot BOM 管理依赖版本。
- `project/src/main/resources/application.yaml`、聚合模式 `aggregation/src/main/resources/application.yaml` / `application-local.yaml`：配置连接、Publisher Confirm（correlated）、Publisher Returns、mandatory、manual acknowledge、prefetch、concurrency、超时等；检查 profile 覆盖关系。
- 新增 `config/RabbitMQConfiguration.java` 及 MQ 常量 / 配置类：声明 Exchange、Queue、Binding，消息转换器及发布确认处理。
- 停用 `RedisStreamConfiguration` 的监听注册（建议以明确配置开关切换），防止新旧链路同时对同一事件写统计数据。

### 5.2 生产者：可靠发布

修改 `ShortLinkServiceImpl`、`ShortLinkStatsRecordDTO` 和 `ShortLinkStatsSaveProducer`。

1. 在构建事件时生成 eventId，消息序列化一次；重试使用原事件，不重新生成 ID。
2. 通过 `RabbitTemplate` 发布持久化消息，并关联 Confirm / Returns 结果。
3. ACK 且未发生 Return 才视为发布成功；仅收到 Confirm ACK 不代表消息一定进入目标队列。
4. NACK、连接失败、确认超时根据异常性质有限次重试；确认超时是结果未知，允许重复发布，但由消费端幂等消除副作用。路由失败优先排查拓扑，不能无意义地循环重试。
5. 发布重试设置总耗时预算；超过预算则按第一版降级策略记录 eventId、错误类别、失败计数并完成重定向。进程内重试与普通日志不提供跨进程可靠补发保证。

> 第一版建议采用易验证的有界确认流程；不要在 HTTP 请求中进行长时间阻塞重试。异步发布任务如果只保存在内存中，同样会在 JVM 崩溃时丢失。需要跨进程补发时使用第 7.1 节 Outbox。

### 5.3 消费者：手动 ACK 与事务幂等

修改 `ShortLinkStatsSaveConsumer`，将原 `actualSaveShortLinkStats()` 的业务逻辑抽取到独立 Spring Bean，例如 `ShortLinkStatsProcessService`。监听器只负责反序列化、调用 Service、ACK 和失败处理，不在监听器中直接编排全部 Mapper 操作。

新增消费去重表（建议名 `t_link_stats_event_dedup`）：

```sql
CREATE TABLE t_link_stats_event_dedup (
    event_id VARCHAR(64) NOT NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (event_id)
) ENGINE=InnoDB;
```

处理流程：

```text
收到消息（尚未 ACK）
  → 校验消息及 eventId
  → 获取必要的地域数据（有界超时，可降级）
  → 获取现有分组读锁（沿用分组修改的同步规则）
  → 调用独立事务 Service
      BEGIN
      原子插入 eventId（数据库唯一键）
      如果已存在：不更新统计数据
      如果首次插入：更新全部相关统计表、总计与访问日志
      COMMIT
  → 事务成功返回，释放读锁
  → ACK 原消息
```

- 每次消费都执行幂等入口，不只在异常恢复时执行。不要使用没有唯一约束保护的 `SELECT → INSERT` 判断，避免并发竞争。
- 唯一键冲突是已处理分支，不是普通数据库故障；使用明确的 duplicate-only 判断或原子插入结果，不能把所有 SQL 异常都当作重复事件。若使用 `INSERT IGNORE`，需验证不会吞掉其他数据错误。
- `@Transactional(rollbackFor = Exception.class)` 放在由其他 Bean 调用的公开事务方法上，避免同类内部调用导致事务代理失效。事务异常必须抛出，不能吞掉后继续 ACK。
- 当前仓库使用 ShardingSphere，开发配置中分表位于 `ds_0`。新增去重表后须验证单表路由、事务管理器、同一数据源及所有写入是否实际处于同一事务；多数据源生产拓扑不能直接假定本地事务覆盖所有操作。
- 保留原分组读写锁语义，确保锁覆盖相关分组读取及事务提交；不把同步外部 HTTP 调用放在长事务中。
- 当前 Redis 幂等处理器不再作为新链路正确性的依据；旧链路排空后删除或保留为明确隔离的旧实现。去重记录保留时间须覆盖最大重试及人工补偿窗口，不能默认沿用 2 分钟 TTL。
- ACK 发送失败与业务处理失败应分开处理：数据库已提交时，不应因为 ACK 网络错误就回滚或盲目发布业务重试；由连接关闭后的未确认消息重投递和幂等处理收敛。

### 5.4 异常处理、延迟重试与死信

| 故障 | 处理者 | 处理策略 |
| --- | --- | --- |
| 消息 JSON 无法解析、缺少必填字段 | Listener | 不重试业务，隔离到 DLQ |
| MySQL 暂时连接失败、锁等待超时等 | 事务 Service + Listener | 回滚事务；符合可重试条件则进入延迟重试队列 |
| 高德 API 暂时不可用 | 地域查询模块 | 有界超时，使用“未知”地域继续核心统计；如需补全另行设计 |
| 重试达到上限 | Listener | 发布至 DLQ，记录失败类型、eventId 和重试次数 |
| 重新发布重试/DLQ 消息失败或结果未知 | Listener | 不 ACK 原消息；在连接可用时重新入队，配合退避/暂停监听，避免高频空转 |
| JVM 崩溃、消费者连接关闭 | RabbitMQ | 将未 ACK 消息重新入队；其他消费者或重启后的消费者处理 |
| RabbitMQ 不可用 | 生产者 / 连接恢复机制 | 有界失败处理、恢复连接；Outbox 模式可补发已持久化事件 |

建议实现：消费业务异常时，主动发布一份携带原 eventId 的消息到 retry 或 dead exchange，确认目标消息发布成功且未 Return 后 ACK 原消息。若确认丢失，可能同时存在原消息和重试副本，因此仍需事务幂等。

重试队列没有普通业务消费者，消息 TTL 到期后经 DLX 返回主队列。TTL 不是精确调度器。普通死信转发在目标不可用等场景存在丢失风险；需要更强可靠性时验证所选 RabbitMQ 版本的 Quorum Queue at-least-once dead-lettering 支持及配置。第一版故障测试应明确此边界。

注意：Java catch 只负责捕获并处理异常，不会自动让 MQ 重试；单独抛出异常也不意味着 RabbitMQ 一定重新投递。手动 ACK 模式下，监听器必须明确执行确认、拒绝或受控恢复策略。禁止无上限 `NACK(requeue=true)` 紧密循环。

### 5.5 可观测性及性能

- 记录：eventId、发布确认结果、消费结果、重试次数、失败类别和耗时；区分业务失败与 ACK/网络失败。
- 监控：发布失败/超时/Return 数量、Ready/Unacked 数量、消费吞吐、处理延迟、重复事件数、重试队列及 DLQ 深度。
- 使用 RabbitMQ 管理界面和应用日志作为第一阶段验证证据；需要时接入 Micrometer/Prometheus。
- 开发环境从小并发（如 2 个消费者、prefetch 10）开始；根据 DB 连接池、热点行锁及积压指标调整。增加消费者并不保证吞吐同比增加。

## 6. 涉及文件与变更清单

| 操作 | 文件 / 模块 | 变更内容 |
| --- | --- | --- |
| 修改 | `compose.yaml`、`README.md` | RabbitMQ 服务、本地启动及故障验证说明 |
| 修改 | `project/pom.xml` | AMQP 依赖 |
| 修改 | project 与 aggregation 的应用配置 | MQ 连接、确认、监听并发、超时与 profile |
| 新增 | `config/RabbitMQConfiguration.java`、MQ 配置/常量类 | 拓扑、序列化、发布确认 |
| 修改 | `dto/biz/ShortLinkStatsRecordDTO.java` | eventId；必要时独立事件封装 |
| 修改 | `service/impl/ShortLinkServiceImpl.java` | 事件生成、发送失败处理，保留跳转逻辑 |
| 修改 | `mq/producer/ShortLinkStatsSaveProducer.java` | RabbitTemplate 发布及 Confirm/Returns 处理 |
| 修改 | `mq/consumer/ShortLinkStatsSaveConsumer.java` | RabbitListener、手动 ACK、异常分流 |
| 新增 | `service/ShortLinkStatsProcessService.java` 及实现 | 原统计逻辑、事务及幂等入口 |
| 新增 | 去重表 DO/Mapper、SQL migration | 唯一约束、原子写入 |
| 修改 | `resources/database/link.sql` 及必要的 ShardingSphere 配置 | 新库初始化、去重表路由；已有数据库单独执行迁移脚本 |
| 新增 | retry / dead-letter 发布处理模块 | 有限重试、目标发布确认、补偿入口 |
| 停用/清理 | `RedisStreamConfiguration.java`、旧 Stream 常量及幂等处理器 | 排空旧消息后按使用关系移除，不影响缓存与锁 |
| 新增 | `project/src/test/`（建议）与 `docs/`、`acceptance/` | 自动化测试、测试计划、故障注入记录及最终验收报告 |

路径和新增类名称属于设计建议，实施时依据现有工程规范确认。旧延迟队列代码暂不做无关清理，避免误删仍被 Spring 注册的 Bean 或共享常量。

## 7. 后续增强：第一版无法完全保证的事项

### 7.1 生产者跨进程恢复：Outbox

Confirm 解决发布结果确认，但不能保存 Java 进程尚未发布的事件。如果需要保证已受理的访问事件在 JVM 重启后仍可补发，新增持久化事件表（event_id、payload、status、attempt_count、next_retry_at 等）。

流程：持久化事件（若有相关 MySQL 业务写入则同事务提交） → Relay Worker 扫描/领取 PENDING → 发布 → Confirm ACK 且未 Return → 标记 SENT。Worker 崩溃后重新领取超时任务并复用 eventId。已发布但尚未标记 SENT 会导致重复发布，由消费端幂等处理。

短链接访问原先没有必须同步执行的 MySQL 统计写入，因此新增 Outbox 会为每次访问引入数据库写入成本。需要先明确可靠接收边界：只有事件已成功持久化才承诺跨进程补发；如果连 Outbox 写入也失败而仍选择跳转，就不能承诺该访问一定被统计。可根据压测和业务容忍度决定是否启用。

### 7.2 UV/UIP 首访标记的一致性

原实现先在 Redis Set 中进行 SADD 并生成首访标记，再发送事件。消息发布失败可能导致 Redis 已记录该访客/IP，但数据库没有统计这次首次访问。即使切换 RabbitMQ 或加入 Outbox，也不会自动解决 Redis 与 MySQL 的跨存储一致性。

严格模式可将首访判断改到消费者：按短链接与访客 ID / IP 设置数据库唯一键，在同一事务中完成 eventId 去重、UV/UIP 去重及各项统计更新；Redis 可作为优化缓存，但不能作为唯一正确性依据。保留原系统的首访时间语义，并考虑历史 Redis Set 的迁移、数据量、IP 信息保留和隐私策略。需单独评审，不直接在已有数据上切换统计口径。

### 7.3 更大规模与多业务扩展

按真实需求评估：Quorum Queue 多副本、生产者和统计 Worker 独立部署、Topic/Fanout 多队列订阅、批量统计聚合、访问事件归档及历史回放。第一版不预先引入这些组件，也不预设性能一定优于 Redis Streams。

## 8. 开发阶段及阶段验收

遵循“先确定验收标准 → 分阶段实现 → 阶段测试 → 最终集成回归”。以下为建议阶段，不是已经完成的任务。

| 阶段 | 开发内容 | 阶段验收（完成后再进入下一阶段） |
| --- | --- | --- |
| 0. 基线确认 | 确认现有项目运行方式、数据库表、分片规则；记录现有正常访问及故障表现 | 原项目可启动；至少记录正常统计、消费失败及消息发布失败的基线证据 |
| 1. 最小 MQ 闭环 | Compose、AMQP、拓扑、Producer、Listener；使用测试队列或独立测试库，避免双写真实统计 | 发布消息可被指定队列消费；Confirm/Returns 可区分；主队列持久化配置生效 |
| 2. 事务与幂等 | eventId、去重表、独立事务 Service、手动 ACK | 同一事件重复发送/并发消费只增加一次 PV；多表写入失败回滚；ACK 前崩溃恢复后不重复更新 |
| 3. 异常治理 | retry/DLQ、失败分类、超时、重试上限、重定向降级 | 临时错误恢复后完成统计；永久错误隔离；无无限空转；核心跳转按约定降级 |
| 4. 切换与监控 | Redis Streams 停写/排空、RabbitMQ 主链路切换、监控及文档 | 旧新链路无重复写；积压/失败可定位；重启及补偿流程可执行 |
| 5. 总回归及压测 | 故障注入、功能回归、并发压测、结果记录 | 满足第 9 节必验场景；记录真实指标及未满足项，不编造性能结论 |
| 可选增强 | Outbox、严格 UV/UIP、Quorum 多副本等 | 为每项增强另列验收场景，通过后才能对外声称相应可靠性能力 |

### 切换与回退

本地实验可在测试环境重建队列、使用独立测试数据。若存在真实历史 Stream 数据，先停止旧生产并排空旧链路，核对历史残留记录（自动确认后的残留不能直接视为待消费），再切换新生产者。不要直接删除旧 Stream 或盲目回放所有旧消息；旧记录缺少稳定业务 eventId，需要单独对账。回退时先停止新入口并处理 RabbitMQ 已受理消息，避免新旧消费者重复统计。

## 9. 验收标准与故障注入测试清单

测试数据建议固定：初始 PV=100，发送唯一事件 E1；若无其他访问干扰，最终 PV=101。每个用例记录初始数据库状态、事件 ID、故障点、队列状态、恢复动作与最终数据库结果。业务测试中涉及 UV/UIP、日志和各维度统计时，同样核对实际应有增量。

| ID | 测试场景 | 预期结果 | 验证方式 |
| --- | --- | --- | --- |
| T01 | 正常访问一次 | 返回 302；PV +1，相关统计与日志符合预期，消息完成确认 | HTTP + DB + MQ 集成测试 |
| T02 | 两次真实访问同一链接 | 不同 eventId，PV +2；UV/UIP 按现有语义统计 | 集成测试 |
| T03 | 同一 eventId 发布两次 | 两条物理消息允许存在；统计只生效一次，两条最终确认 | 集成测试 |
| T04 | 同一 eventId 并发消费 | 唯一约束防止并发重复；事务提交后总增量仅 +1 | 并发测试 |
| T05 | 事务内首个 Mapper 成功后注入异常 | 去重记录及所有统计写入回滚，重试恢复后仅生效一次 | 故障注入 + 查表 |
| T06 | 数据库事务提交前强制终止 JVM | 未提交事务回滚；未 ACK 消息重投递；最终 PV=101 | 进程故障注入 |
| T07 | 数据库提交后、ACK 前强制终止 JVM | RabbitMQ 未确认消息重新入队；重启后幂等跳过；PV=101 | 进程故障注入 |
| T08 | 生产者确认响应丢失后重发 | 重试复用 eventId；即使重复入队也只产生一次业务效果 | 模拟结果未知 + 集成测试 |
| T09 | Routing Key 无匹配绑定 | mandatory Return 可被识别，即使 Confirm ACK 也不记为成功 | MQ 集成测试 |
| T10 | MySQL 暂时不可用后恢复 | 失败事件延迟重试；恢复后正确提交并确认 | 停止/恢复 MySQL |
| T11 | MySQL 持续异常，超过显式重试上限 | 消息进入 DLQ，有失败记录；无无限业务重试循环 | 故障注入 + 管理界面 |
| T12 | 非法消息/缺少 eventId | 不更新数据库，进入 DLQ 或经确认的隔离路径 | 消息注入 |
| T13 | DLQ 消息修复后人工补发 | 保留原 eventId；未处理事件正确补偿，已处理事件不重复统计 | 补偿测试 |
| T14 | 重试或 DLQ 发布失败 | 原消息不被提前 ACK；可受控恢复，记录失败并避免高速循环 | 临时移除目标绑定/模拟网络故障 |
| T15 | RabbitMQ 正常接收并确认后，重启 Broker | 持久化队列及待处理消息在保留数据卷的重启场景中恢复 | Docker 重启测试 |
| T16 | RabbitMQ 不可用时访问短链接 | 在 Redis/MySQL 跳转依赖正常前提下，按设定超时预算降级，仍返回正确跳转；记录统计发布失败 | 停止 RabbitMQ + HTTP 测试 |
| T17 | 高德 API 超时 | 核心 PV/UV 等统计继续，地域降级为未知；无长时间事务阻塞 | Mock HTTP / 超时测试 |
| T18 | 正常业务回归 | 短链接创建、缓存命中/未命中跳转、分组修改、统计查询功能无回归 | 自动化 + 必要人工 UI 验收 |
| T19 | 消费积压及并发扩容 | 消息可逐步处理；记录队列深度、吞吐、失败率、耗时和数据库瓶颈 | 固定负载压测 |
| T20 | 生产者发送前 JVM 宕机 | 第一版承认内存未持久化事件不可恢复；Outbox 增强版对已持久化 PENDING 事件自动补发 | 进程故障注入；区分版本 |
| T21 | UV/UIP 标记完成但消息发布失败 | 第一版记录已知一致性缺口；严格模式增强后验证首访与统计数据一致 | 故障注入；区分版本 |

**发布门槛：** 第一版 T01–T19 应有测试证据，T20–T21 明确记录设计边界及待增强项；不以未运行用例宣称通过。T15 只证明指定重启场景，不代表磁盘损坏、集群多数派失效等故障均可恢复。T06/T07 应采用独立测试库及真实进程终止（例如测试环境 kill -9），而不是只抛出 Java 异常。

### 9.1 压测与结果记录

采用相同机器、数据规模、请求分布、统计逻辑和测试时长，对原 Redis Streams 与改造后的 RabbitMQ 分别进行测试。可靠性配置不同须明确记录，不能将不可靠方案与可靠方案的吞吐直接解释为中间件优劣。

| 指标 | Redis Streams 基线 | RabbitMQ 改造后 |
| --- | --- | --- |
| 重定向 QPS、P95/P99 延迟 | 待测 | 待测 |
| 统计消费吞吐（条/s）、端到端统计延迟 | 待测 | 待测 |
| 最大消息积压、积压清空时间 | 待测 | 待测 |
| 统计事件丢失/重复生效数量（按固定事件集对账） | 待测 | 待测 |
| 故障注入恢复用例通过率 | 待测 | 待测 |
| Redis/MySQL/RabbitMQ 资源占用 | 待测 | 待测 |

## 10. 源码依据与参考资料

源码链接固定到评审基线，后续分支修改时需要重新核对：

- [ShortLinkServiceImpl.java](https://github.com/wx759/shortlink/blob/f9da355b60305dcf8d72c715d59004f61ec4e014/project/src/main/java/com/nageoffer/shortlink/project/service/impl/ShortLinkServiceImpl.java#L376-L497)：跳转、统计事件构建与发送顺序。
- [ShortLinkStatsSaveProducer.java](https://github.com/wx759/shortlink/blob/f9da355b60305dcf8d72c715d59004f61ec4e014/project/src/main/java/com/nageoffer/shortlink/project/mq/producer/ShortLinkStatsSaveProducer.java#L40-L45)：Redis XADD。
- [RedisStreamConfiguration.java](https://github.com/wx759/shortlink/blob/f9da355b60305dcf8d72c715d59004f61ec4e014/project/src/main/java/com/nageoffer/shortlink/project/config/RedisStreamConfiguration.java#L53-L94)：线程池、自动确认及监听配置。
- [ShortLinkStatsSaveConsumer.java](https://github.com/wx759/shortlink/blob/f9da355b60305dcf8d72c715d59004f61ec4e014/project/src/main/java/com/nageoffer/shortlink/project/mq/consumer/ShortLinkStatsSaveConsumer.java)：消费异常处理、多表统计、外部 API。
- [MessageQueueIdempotentHandler.java](https://github.com/wx759/shortlink/blob/f9da355b60305dcf8d72c715d59004f61ec4e014/project/src/main/java/com/nageoffer/shortlink/project/mq/idempotent/MessageQueueIdempotentHandler.java)：SETNX、状态及 TTL。
- [LinkMapper.xml](https://github.com/wx759/shortlink/blob/f9da355b60305dcf8d72c715d59004f61ec4e014/project/src/main/resources/mapper/LinkMapper.xml#L22-L30)：累计统计自增 SQL。
- [开发环境分片配置](https://github.com/wx759/shortlink/blob/f9da355b60305dcf8d72c715d59004f61ec4e014/project/src/main/resources/shardingsphere-config-dev.yaml)、[聚合模式分片配置](https://github.com/wx759/shortlink/blob/f9da355b60305dcf8d72c715d59004f61ec4e014/aggregation/src/main/resources/shardingsphere-config-dev.yaml)、[数据库初始化 SQL](https://github.com/wx759/shortlink/blob/f9da355b60305dcf8d72c715d59004f61ec4e014/resources/database/link.sql)、[Compose](https://github.com/wx759/shortlink/blob/f9da355b60305dcf8d72c715d59004f61ec4e014/compose.yaml)。

实现时可核对的官方文档（具体版本行为以实际依赖和部署版本为准）：

- [Spring Data Redis Streams](https://docs.spring.io/spring-data/redis/reference/redis/redis-streams.html)
- [Redis XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/)、[XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/)、[Redis 持久化](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)
- [RabbitMQ Consumer Acknowledgements and Publisher Confirms](https://www.rabbitmq.com/docs/confirms)
- [RabbitMQ TTL](https://www.rabbitmq.com/docs/ttl)、[Dead Letter Exchanges](https://www.rabbitmq.com/docs/dlx)、[Quorum Queues](https://www.rabbitmq.com/docs/quorum-queues)
- [Spring AMQP Reference](https://docs.spring.io/spring-amqp/reference/)

---

**设计总结：** 本次改造的核心是从“异步发送并尽力消费”升级为“发布结果可确认、未确认消息可恢复、重复事件不会重复生效、失败消息有明确去向”的统计链路。先完成最小可靠闭环，再依据业务需求决定是否承担 Outbox、严格 UV/UIP 一致性及高可用集群带来的额外成本。
