# ShortLink 多级缓存改造提纲

## 1. 改造目标

在现有 Redis 缓存的基础上引入 Caffeine，构建本地缓存 + Redis
分布式缓存的二级缓存架构，降低热点短链接跳转时的 Redis 访问开销。

本次第一阶段以**单 Java 实例**为范围，重点解决：

- 热点短链接频繁访问 Redis，增加网络开销的问题。
- 缓存未命中时的并发回源问题。
- 分组迁移与数据库回源、统计消费者之间的并发冲突。
- 短链接修改后，Redis/Caffeine 缓存与数据库数据不一致的问题。

多实例 Caffeine 失效通知（Redis Pub/Sub 或 Redisson
Topic）放到第二阶段，不纳入本次第一阶段实施范围。

### 1.1 第一阶段整体流程与锁释放时机

第一阶段保留现有按 `fullShortUrl` 区分的 Redisson
**ReadWriteLock（读写锁）**语义，并让数据库回源、分组迁移、统计消费者共同使用同一把锁。

建议统一常量名为：

``` java
LOCK_SHORT_LINK_RW_KEY = "short-link:lock:update-gid:%s";
```

同一条短链接的所有相关操作必须使用完全相同的 Redis Lock
Key。不能让回源、分组迁移和统计消费者各自使用不同前缀的锁。

#### 读取流程

``` text
                    用户请求
                       |
                       v
                查询 Caffeine
                       |
              +--------+--------+
              |                 |
            命中               未命中
              |                 |
              v                 v
          获取原始 URL       查询 Redis 正向缓存
              |                 |
              |          +------+------+
              |          |             |
              |         命中          未命中
              |          |             |
              |          v             v
              |     Lua 获取 URL    检查布隆过滤器
              |       + TTL          和空值缓存
              |          |             |
              |      回填 Caffeine   确认可能存在
              |          |             |
              |          |         获取 Write Lock
              |          |             |
              |          |         二次检查缓存
              |          |             |
              |          |         查询 MySQL
              |          |             |
              |          |        回填 Redis
              |          |             |
              |          |        回填 Caffeine
              |          |             |
              |          |         finally 释放锁
              |          |             |
              +----------+-------------+
                         |
                         v
                访问统计（RabbitMQ）
                         |
                         v
                     返回 302
```

**读请求每一步怎么做：**

1.  根据请求域名和短码拼出 `fullShortUrl`。
2.  先查询 Caffeine。命中时直接取得 `originUrl`，不获取分布式锁。
3.  Caffeine 未命中后，先查询 Redis 正向缓存。
4.  Redis 命中：使用现有 Lua 脚本一次性获取 URL 和剩余 TTL；回填
    Caffeine，然后继续跳转。此路径不获取分布式锁。
5.  Redis 未命中：检查布隆过滤器和 Redis
    空值缓存。布隆过滤器明确判断不存在，或空值缓存命中时，直接返回
    not-found，不获取分布式锁。
6.  只有确认可能需要查询 MySQL 时，才获取该短链接对应的 ReadWriteLock 的
    **Write Lock**。
7.  获取 Write Lock 后，再次检查 Redis
    正向缓存和空值缓存，避免等待锁期间其他请求已经完成回源。
8.  二次检查后仍未命中，先查询 `t_link_goto` 获取当前 `gid`，再根据
    `fullShortUrl + gid` 查询 `t_link`。
9.  校验记录是否存在、是否启用、是否被删除以及是否过期。
10. 有效记录：回填 Redis 正向缓存，再根据 Redis 剩余
    TTL、短链接剩余有效期和 Caffeine 本地 TTL 上限计算 Caffeine
    TTL。无效或不存在：按现有逻辑写入 Redis 空值缓存。
11. 在 `finally` 中释放 Write Lock。锁只覆盖必要的缓存二次检查、MySQL
    回源和缓存回填，不覆盖 RabbitMQ 访问统计和 HTTP 响应。
12. 释放锁后再执行 `recordVisit()`，最后返回 302；无效或不存在时返回
    not-found 页面。

**为什么 Redis 命中不加锁：**

Redis 已经提供了跳转所需的 `originUrl`，不需要访问 MySQL。为了避免每次
Caffeine 未命中都付出分布式锁开销，第一阶段接受 Redis
命中路径可能出现短暂旧值回填的窗口，并通过较短的 Caffeine TTL
限制本地旧值的存活时间。该策略不是强一致性保证，具体风险见第 3.3 节和第
5 节。

**读请求的锁释放时机：**

- Caffeine 命中：没有获取锁，不需要释放。
- Redis 命中：没有获取锁，不需要释放；Lua 获取 URL 和 TTL 后回填
  Caffeine。
- 布隆过滤器或空值缓存拦截：没有获取锁，不需要释放。
- 真正需要 MySQL 回源：从获取 Write Lock
  开始，到完成二次检查、数据库回源和缓存回填为止。
- 所有正常返回、提前返回和异常路径都必须经过 `finally` 释放 Write Lock。
- `recordVisit()` 和 `sendRedirect()`
  放在锁外，避免把统计和响应处理纳入临界区。

#### 写请求流程

写请求要分别判断是否需要锁，以及是否需要删除正向缓存。

对于当前 `updateShortLink()` 综合更新接口，第一阶段先获取同一条短链接的
Write
Lock，再读取旧记录并比较字段，避免读取旧值与更新之间发生竞争。纯展示属性如果以后拆成独立更新接口，可以不获取该锁。

``` text
收到 updateShortLink 请求
        |
        v
获取同一把 ReadWriteLock 的 Write Lock
        |
        v
读取旧记录，比较新旧字段
        |
        +-----------------------------+
        |              |              |
   改了缓存依赖字段   只改 gid      只改展示属性
        |              |              |
        v              v              v
 执行数据库事务      更新两张表      更新展示字段
        |              |              |
     提交事务         提交事务        提交事务
        |              |              |
 删除 Redis 正向缓存  不删正向缓存    不删缓存
        |              |              |
 清理本实例 Caffeine  可清理空值缓存  结束
        |              |              |
 finally 释放锁       释放锁          释放锁
```

**写请求的锁释放时机：**

- 需要协调的更新操作：锁覆盖读取旧记录、数据库事务和必要的缓存失效处理。
- 数据库事务提交成功后，尝试删除 Redis 缓存。
- Redis 删除操作完成（成功或已进入失败补偿流程）后，都要清理当前实例的
  Caffeine，避免本实例继续直接命中旧值。
- 如果 Redis 删除失败，必须继续有界重试、告警并安排补偿；仅清理 Caffeine
  不足以解决问题，因为后续请求仍可能从 Redis 读到旧值。
- 缓存失效处理完成或失败已被可靠记录后，在 `finally` 中释放 Write Lock。
- 数据库事务失败：事务回滚，不删除 Redis 正向缓存，并释放锁。
- 数据库已提交但 Redis
  删除失败：执行有界重试、错误日志和告警，并记录待补偿任务；不能静默忽略。TTL
  只是本地缓存兜底，不能修复 Redis 中仍然存在的旧值。

说明：Caffeine/Redis 命中路径不加锁，因此在写操作前已经读到旧 Redis
值的请求，仍可能在写操作完成缓存删除后回填旧 Caffeine 值。第一阶段通过短
TTL
限制该风险，但不承诺严格强一致性。若后续要进一步消除本实例的并发旧值回填，可增加按
Key 的本地版本号/Generation 校验，作为后续增强项。

核心原则：

- Caffeine 命中：不加分布式锁。
- Caffeine 未命中、Redis 命中：Lua 获取 URL + TTL，回填
  Caffeine，不加分布式锁。
- Redis 未命中且过滤条件未拦截、确实需要 MySQL 回源：获取 Write
  Lock，二次检查后回源。
- 数据库回源、分组迁移和影响跳转结果的修改：使用同一把 ReadWriteLock 的
  Write Lock。
- RabbitMQ 统计消费者：使用同一把 ReadWriteLock 的 Read Lock。
- 是否删除缓存：根据缓存实际依赖的字段判断，不是每次数据库更新都删除。
- 第一阶段单实例，不实现跨实例 Pub/Sub；多实例通知放到第二阶段。
- Caffeine TTL 初始沿用 5 秒，后续通过实验评估是否调整。

## 2. 锁设计与统一规则

### 2.1 当前项目中的两把锁及统计消费者

当前代码中涉及两类锁 Key：

``` java
LOCK_GOTO_SHORT_LINK_KEY = "short-link:lock:goto:%s";
LOCK_GID_UPDATE_KEY = "short-link:lock:update-gid:%s";
```

第二把锁的实际名称是 `update-gid`，其中 `gid` 表示 Group ID（分组 ID）。

#### A. `LOCK_GOTO_SHORT_LINK_KEY`

用于跳转缓存未命中后的数据库回源，主要目的是避免同一条短链接被大量请求同时回源
MySQL。

回源需要：

1.  查询 `t_link_goto`，根据 `fullShortUrl` 获取 `gid`。
2.  根据 `fullShortUrl + gid` 查询 `t_link`。
3.  获取 `originUrl`，并检查有效期、启用状态和删除状态。
4.  将有效的 `originUrl` 写入 Redis 正向缓存。

#### B. `LOCK_GID_UPDATE_KEY`

用于跨分组迁移。迁移时会在事务中：

1.  将旧分组下 `t_link` 的记录逻辑删除。
2.  在新分组下插入新的 `t_link` 记录。
3.  修改 `t_link_goto` 中该短链接对应的 `gid` 映射。

它保护的是同一条短链接的分组迁移过程。

#### C. RabbitMQ 统计消费者也使用了 `LOCK_GID_UPDATE_KEY`

`ShortLinkStatsProcessService` 中，统计消费者会使用该 Key 对应的 **Read
Lock**，再调用统计写入逻辑。

统计处理需要根据 `fullShortUrl` 查询 `t_link_goto` 获取
`gid`，然后更新对应 `t_link` 记录的访问统计。

这里使用读锁的原因是：

- 多个统计消费者可以同时处理同一条短链接的统计任务。
- 统计处理期间，不允许分组迁移拿到 Write Lock 并改变 `gid` 与 `t_link`
  记录的对应关系。
- 读锁只负责保护“读取 gid
  到完成对应统计写入”这一段业务过程；多个统计任务对数据库统计字段的并发更新，仍由
  MySQL 的行锁、原子更新 SQL
  等数据库机制保证，不能把读锁误认为数据库统计更新锁。

### 2.2 为什么原来的两把锁不能互相保护

`goto` 和 `update-gid` 的 Redis Key 前缀不同：

``` text
short-link:lock:goto:https://xxx/abc
short-link:lock:update-gid:https://xxx/abc
```

因此它们是两把完全不同的锁，可以被不同线程同时持有，不能互相阻塞。

可能发生：

1.  跳转回源线程 A 获取 `goto` 锁。
2.  A 查询 `t_link_goto`，得到旧 `gid`，准备查询 `t_link`。
3.  分组修改线程 B 获取 `update-gid`
    锁，将短链接迁移到新分组并提交事务。
4.  A 继续使用旧 `gid` 查询
    `t_link`，可能查不到记录，并把有效短链接误写入 Redis 空值缓存。

此外，如果简单地把写操作改成另一把普通
`RLock`，还可能破坏统计消费者原本依赖的 `update-gid` Read Lock
协调关系。

所以不能只考虑跳转和分组修改两个调用方，必须把统计消费者也纳入同一套锁设计。

### 2.3 最终方案：同一把 ReadWriteLock

将跳转回源、分组迁移、统计消费者统一到**同一条 `fullShortUrl` 对应的
ReadWriteLock**。

建议统一常量名：

``` java
public static final String LOCK_SHORT_LINK_RW_KEY =
        "short-link:lock:update-gid:%s";
```

获取方式：

``` java
RReadWriteLock rwLock = redissonClient.getReadWriteLock(
        String.format(LOCK_SHORT_LINK_RW_KEY, fullShortUrl)
);
```

不同业务获取同一把锁的不同模式：

``` java
// RabbitMQ 统计消费者：共享读锁
RLock readLock = rwLock.readLock();

// 缓存未命中，需要查询 MySQL：独占写锁
RLock loadLock = rwLock.writeLock();

// 修改分组：独占写锁
RLock updateLock = rwLock.writeLock();

// 修改影响跳转结果的字段：独占写锁
RLock modifyLock = rwLock.writeLock();
```

所有参与者必须使用相同的 Key。不能让某个调用方继续使用
`LOCK_GOTO_SHORT_LINK_KEY`，另一个调用方使用
`LOCK_GID_UPDATE_KEY`，否则它们仍然互不协调。

为减少改造遗漏，建议把所有旧锁引用一次性迁移到统一常量，并检查
`ShortLinkServiceImpl`、`ShortLinkStatsProcessService`、跳转缓存组件和回收站服务。

沿用现有分组锁的 Redis Key。旧进程的回源仍使用原 `goto` 锁，相关实例全部升级后再验收并发修复。本地同步只用于 Redis 命中后的本地回填和本地失效，持有本地同步锁时不得获取分布式锁。改址所需的图标抓取在锁和数据库事务之外执行，返回后重新读取并比较数据库记录。

### 2.4 读锁和写锁分别适用于什么场景？

读写锁表达的是**不同业务操作之间是否允许并行**，不等同于 SQL 的 `SELECT`
和 `UPDATE`。

同一条短链接对应的锁规则：

| 当前持锁情况       | 新申请读锁   | 新申请写锁   |
|--------------------|--------------|--------------|
| 无锁               | 可以获取     | 可以获取     |
| 已有一个或多个读锁 | 可以并行获取 | 等待读锁释放 |
| 已有写锁           | 等待         | 等待         |

本项目第一阶段的分配：

| 业务操作                                | 锁类型           | 原因                                                             |
|-----------------------------------------|------------------|------------------------------------------------------------------|
| RabbitMQ 统计消费者                     | Read Lock        | 多个统计任务可并行，但不能与分组迁移同时执行                     |
| Redis 未命中后的 MySQL 回源             | Write Lock       | 与分组迁移互斥，同时防止同一短链并发回源                         |
| 修改短链接分组                          | Write Lock       | 同时修改 `t_link` 和 `t_link_goto`                               |
| 修改 `originUrl`、有效期、启用/删除状态 | Write Lock       | 与数据库回源协调                                                 |
| Caffeine 命中                           | 不加锁           | 直接返回本地缓存                                                 |
| Redis 正向缓存命中                      | 不加锁           | 不访问 MySQL，优先减少锁开销                                     |
| 纯展示属性修改                          | 独立接口可不加锁 | 不影响跳转回源和缓存内容；当前综合更新接口第一版仍先持锁比较字段 |

注意：

- 统计消费者使用 Read Lock，并不代表它们的 MySQL UPDATE
  不会冲突。多个消费者更新同一行统计数据时，仍由 MySQL
  行锁和原子更新方式处理。
- MySQL 行锁与 Redisson ReadWriteLock
  是两层不同机制：前者保护数据库记录更新，后者协调跨服务/跨线程的业务操作顺序。
- 读锁与读锁可以并行；读锁与写锁互斥；写锁与写锁互斥。
- 不同 `fullShortUrl` 使用不同锁 Key，互不影响。

### 2.5 锁与缓存失效是两个不同判断

**锁的判断标准：是否会与跳转回源、分组迁移或统计处理产生业务数据竞争。**

**缓存失效的判断标准：是否改变缓存中保存的 `fullShortUrl -> originUrl`
映射，或改变短链接是否允许跳转。**

| 修改内容                      | 是否获取 Write Lock        | 是否删除正向缓存 | 说明                                           |
|-------------------------------|----------------------------|------------------|------------------------------------------------|
| `originUrl`                   | 是                         | 是               | 跳转目标发生变化                               |
| `validDate` / `validDateType` | 是                         | 是               | 有效期发生变化                                 |
| `enableStatus`                | 是                         | 是               | 启用状态影响是否允许跳转                       |
| `delFlag` / 删除状态          | 是                         | 是               | 删除状态影响是否允许跳转                       |
| 只修改 `gid`                  | 是                         | **否**           | gid 影响 DB 回源定位，但不改变正向缓存中的 URL |
| 只修改 `describe`             | 独立接口可不加             | 否               | 仅展示属性                                     |
| 只修改 `favicon`              | 独立接口可不加             | 否               | 仅展示属性                                     |
| 修改 PV / UV / UIP            | 由统计消费者使用 Read Lock | 否               | 统计字段不影响跳转缓存                         |

补充规则：

- 一次请求同时修改多个字段时，只要包含需要协调的字段，就获取 Write
  Lock。
- 只修改 `gid` 时需要 Write Lock，但不删除 Redis/Caffeine 正向缓存，因为
  Value 是 `originUrl`，不包含 `gid`。
- `gid` 变更后可以删除 Redis
  空值缓存，作为防御性清理；不需要清理正向缓存。
- 从不可用变为可用（例如恢复短链接、重新启用）时，需要清理 Redis
  空值缓存，避免旧的 404 缓存继续生效。
- 短链接创建所使用的全局创建锁仍然保留，不与单条短链接 ReadWriteLock
  合并。

## 3. Caffeine 本地缓存设计

### 3.1 引入依赖

在 `project/pom.xml` 中增加 Caffeine 依赖。

### 3.2 缓存配置

新增 `CaffeineCacheConfiguration`，负责创建和配置 Caffeine Cache。

第一阶段先沿用当前实现的 **5
秒本地缓存上限**，同时将参数配置化，方便后续实验调整。

| 配置             |          初始建议 | 说明                         |
|------------------|------------------:|------------------------------|
| maximumSize      |            可配置 | 限制本地缓存容量             |
| expireAfterWrite |              5 秒 | 从写入开始计算，读取不会续期 |
| 淘汰策略         | Caffeine 默认策略 | 基于 Window TinyLFU          |

缓存结构：

``` text
Key: fullShortUrl
Value: ShortLinkCacheEntry
```

其中 Value 保存：

- `originUrl`：原始 URL。
- `expireAt`：当前缓存条目的实际业务过期时间（如实现需要）。

### 3.3 TTL 设计

第一阶段先使用 5 秒作为本地缓存 TTL
上限，不把它认定为最终最优值。后续通过性能实验比较不同 TTL
对命中率、Redis 请求量、P95/P99 和旧值窗口的影响。

``` text
Caffeine TTL = min(5秒, Redis剩余TTL, 短链接剩余有效期)
```

具体规则：

- 永久有效短链接：Caffeine 最多缓存 5 秒。
- 有效期不足 5 秒：Caffeine 按剩余业务有效时间缓存。
- Redis 剩余 TTL 不足 5 秒：Caffeine 按 Redis 剩余 TTL 缓存。
- Redis Key 不存在或 TTL 已过期：不回填 Caffeine。
- 使用 `expireAfterWrite`，避免热点 Key
  因持续访问而无限延长本地缓存寿命。

Redis 命中后，继续使用现有 Lua 脚本一次性获取 URL 和剩余
TTL，避免分开执行 GET 与 TTL 时读到不同版本的数据。

注意：

- Redis TTL 是缓存副本的保留时间，不等于短链接本身的业务有效期。
- 5 秒只能限制 Caffeine 条目的本地存活时间，不能解决 Redis 删除失败。
- 如果读线程先从 Redis 读到旧 URL，写线程随后完成 Redis
  删除和本地缓存清理，而读线程最后才回填
  Caffeine，仍可能出现旧值重新进入本地缓存的竞态。第一阶段接受这一短暂窗口，并用
  5 秒 TTL 限制影响；TTL 不是强一致性保证。
- 后续可以通过按 Key 的本地
  Generation/版本校验，避免失效后旧读请求再回填本地缓存；这项优化先不纳入第一阶段。

后续 TTL 对比实验可以使用 5 秒、30 秒、60
秒三个档位，保持其他条件一致，结合命中率和一致性风险再决定是否调整。

## 4. 短链接查询与跳转改造

主要修改：

`ShortLinkServiceImpl.restoreUrl()`

### 4.1 查询流程

主要修改 `ShortLinkServiceImpl.restoreUrl()`
或当前实际承载跳转缓存逻辑的 `ShortLinkRedirectCache`。

1.  根据请求域名和短码构造 `fullShortUrl`。
2.  首先查询 Caffeine。命中时直接获取 `originUrl`，不获取分布式锁。
3.  Caffeine 未命中后，查询 Redis 正向缓存。
4.  Redis 命中：调用现有 Lua 脚本，一次性获取 URL 和剩余 TTL；回填
    Caffeine，继续跳转，不获取分布式锁。
5.  Redis 未命中：检查布隆过滤器和 Redis 空值缓存。
    - 布隆过滤器明确判断不存在：直接返回 not-found，不获取锁。
    - Redis 空值缓存命中：直接返回 not-found，不获取锁。
    - 两者均未拦截：继续数据库回源。
6.  获取该 `fullShortUrl` 对应 ReadWriteLock 的 Write Lock。
7.  获取锁后再次检查 Redis 正向缓存和 Redis
    空值缓存，避免等待锁期间其他请求已经完成回源。
8.  二次检查后仍未命中，先查询 `t_link_goto` 获取当前 `gid`。
9.  再根据 `fullShortUrl + gid` 查询
    `t_link`，检查记录是否存在、`delFlag` 是否有效、`enableStatus`
    是否允许跳转，以及 `validDate` 是否过期。
10. 查询到有效记录：回填 Redis 正向缓存，再按
    `min(5秒, Redis剩余TTL, 短链接剩余有效期)` 回填 Caffeine。
11. 查询不到或短链接不可用：按现有逻辑写入 Redis
    空值缓存，并将结果标记为 not-found。
12. 在 `finally` 中释放 Write Lock。
13. 释放锁后再执行访问统计和 HTTP 响应：有效短链接执行 `recordVisit()`
    并返回 302；无效或不存在时返回 not-found 页面。

**为什么只在 MySQL 回源前加锁：**

- Caffeine 命中：不需要访问 Redis 或 MySQL。
- Redis 命中：已经拿到跳转地址，不需要访问 MySQL。
- 布隆过滤器或空值缓存拦截：不需要访问 MySQL。
- 只有 Redis 未命中且确认可能存在、需要访问 MySQL 时，才需要通过 Write
  Lock 与分组迁移协调，并防止多个请求同时回源。

**锁内二次检查不可省略：**

多个请求可能同时在锁外发现 Redis 未命中。第一个请求拿到 Write Lock
后回源并回填 Redis；后续请求获得 Write Lock 后必须再次检查
Redis，命中后直接使用缓存并释放锁，不能重复查询 MySQL。

### 4.2 保留现有防护机制

继续使用：

- Redis 布隆过滤器：防止缓存穿透。
- Redis 空值缓存：减少无效请求反复查询数据库。
- Redisson ReadWriteLock：协调数据库回源、分组迁移和统计消费者。
- MySQL：作为最终数据来源。
- Lua：一次性读取 Redis 正向缓存 URL 和剩余 TTL。

本次 Caffeine 只缓存有效短链接的正向映射，不额外引入本地负缓存。

注意：Redis
命中路径不加分布式锁，因此可能存在短暂旧值回填。第一阶段接受该性能与一致性权衡，并通过短
TTL 限制本地旧值窗口。

## 5. 缓存一致性与写操作改造

本节的核心原则是：**锁按照读写协调范围决定，缓存失效按照缓存实际依赖的字段决定。不是每次更新
`t_link` 都要删除正向缓存。**

### 5.1 `updateShortLink()` 修改流程

修改 `ShortLinkServiceImpl.updateShortLink()` 和
`updateShortLinkInTransaction()`。

当前 `updateShortLink()` 是综合更新接口。第一阶段建议先获取该短链接对应
ReadWriteLock 的 Write
Lock，再读取旧记录并比较字段，避免比较旧值与更新之间发生竞争。

#### 情况 A：修改 `originUrl`、有效期等跳转缓存依赖字段

涉及字段：

- `originUrl`
- `validDateType`
- `validDate`

执行步骤：

1.  根据 `fullShortUrl` 获取统一 ReadWriteLock 的 Write Lock。
2.  开启数据库事务，读取旧记录并比较新旧字段。
3.  更新 `t_link`；如果本次还涉及分组变化，则在同一个事务中同步更新
    `t_link` 和 `t_link_goto`。
4.  提交数据库事务。
5.  事务提交成功后，尝试删除 Redis 正向缓存。
6.  无论 Redis 删除是否成功，都清理当前实例的 Caffeine 正向缓存；若
    Redis 删除失败，继续执行有界重试、告警和补偿，避免后续请求从 Redis
    重新读到旧值。
7.  如果本次修改使原本不可用的短链接重新有效，则同时删除 Redis
    空值缓存。
8.  在 `finally` 中释放 Write Lock。

如果数据库事务失败：事务回滚，不删除 Redis 正向缓存，并释放锁。

如果数据库已经提交，但 Redis 删除失败：

- 同步删除尝试次数和后台补偿延迟可配置。
- 重试仍失败时，记录包含 `fullShortUrl`、操作类型和异常信息的 ERROR
  日志，并触发告警。
- 第一阶段以数据库提交结果作为接口返回结果。同步删除默认尝试两次，仍失败时记录 ERROR 和 `shortlink.redirect.invalidation.failures` 指标，并在进程内安排一次延迟删除。默认延迟为 5 秒，进程内最多接受 1024 个待补偿任务。
- 进程重启会丢失待补偿任务，队列满或后台删除再次失败时需要根据日志人工清理。需要跨进程恢复时，在同一个数据库事务里记录持久化待办。
- 5 秒 Caffeine TTL 只能限制本地旧值窗口，不能修复 Redis
  中仍然存在的旧值。

#### 情况 B：只修改 `gid`，不修改 `originUrl` 和有效期

**需要获取 Write Lock，但不需要删除 Redis/Caffeine 正向缓存。**

原因：

- 跳转缓存的 Key 是 `fullShortUrl`，Value 是 `originUrl`。
- `gid` 不在正向缓存 Value 中，单纯改变分组不会改变跳转目标。
- 但是缓存未命中时，跳转仍然需要先查 `t_link_goto` 得到 `gid`，再查
  `t_link`。因此分组迁移必须与数据库回源使用同一把 Write Lock。
- 统计消费者使用同一把 Read
  Lock，因此分组迁移也会等待已经开始的统计处理完成。

执行步骤：

1.  根据 `fullShortUrl` 获取统一 ReadWriteLock 的 Write Lock。
2.  开启数据库事务。
3.  将旧 `gid` 下的 `t_link` 记录逻辑删除，并插入新 `gid` 下的记录。
4.  在同一个事务中更新 `t_link_goto` 的 `gid` 映射。
5.  提交事务。
6.  保留 Redis 和 Caffeine 正向缓存，不发布正向缓存失效通知。
7.  可删除该短链接对应的 Redis 空值缓存，作为防御性清理。
8.  在 `finally` 中释放 Write Lock。

这样可以保证：

- 统计消费者先获得 Read Lock：分组迁移等待统计处理完成。
- 回源线程先获得 Write
  Lock：分组迁移等待回源完成；回源完成后，迁移再更新 gid。
- 分组迁移先获得 Write
  Lock：统计消费者和数据库回源等待迁移提交；之后它们读取到新 gid。
- 已经命中 Caffeine/Redis 正向缓存的请求不需要关心
  gid，因为它们直接取得的仍是正确的 `originUrl`。

#### 情况 C：只修改 `describe`、`favicon` 等展示属性

这些字段不影响短链接跳转，也不属于正向缓存 `fullShortUrl -> originUrl`
的内容，因此不需要删除 Redis/Caffeine
正向缓存，也不需要发布缓存失效通知。

执行规则：

1.  如果是独立的展示属性更新接口，只更新 `describe`/`favicon`
    对应字段，不获取短链接 ReadWriteLock。
2.  当前 `updateShortLink()` 是综合更新接口，第一阶段仍先获取 Write
    Lock，再读取旧记录并比较字段。
3.  如果确认本次只有展示属性变化，只更新展示字段，不删除 Redis/Caffeine
    正向缓存。
4.  后续如果把展示属性修改拆成独立接口，该接口可以不获取短链接业务锁。

### 5.2 回收站与启用状态变更

修改
`RecycleBinServiceImpl`。回收站操作会改变短链接是否允许跳转，因此需要获取同一
ReadWriteLock 的 Write Lock，并在数据库状态更新成功后清理缓存。

#### 放入回收站

1.  获取该 `fullShortUrl` 对应 ReadWriteLock 的 Write Lock。
2.  更新数据库状态并提交事务。
3.  事务提交成功后，尝试删除 Redis 正向缓存。
4.  无论 Redis 删除是否成功，都清理当前实例 Caffeine 正向缓存；Redis
    删除失败时执行有界重试、告警和补偿。
5.  在 `finally` 中释放 Write Lock。

#### 从回收站恢复

1.  获取 Write Lock。
2.  更新数据库状态并提交事务。
3.  事务提交成功后，尝试删除 Redis 正向缓存和 Redis 空值缓存。
4.  无论 Redis 删除是否成功，都清理当前实例 Caffeine 正向缓存；Redis
    删除失败时执行有界重试、告警和补偿。
5.  在 `finally` 中释放 Write Lock。

#### 永久删除

1.  获取 Write Lock。
2.  更新数据库删除状态并提交事务。
3.  事务提交成功后，尝试删除 Redis 正向缓存和空值缓存。
4.  无论 Redis 删除是否成功，都清理当前实例 Caffeine 正向缓存；Redis
    删除失败时执行有界重试、告警和补偿。
5.  在 `finally` 中释放 Write Lock。

回收站分页查询不需要获取这把锁。Redis
删除失败时，同样执行有界重试、ERROR 日志、告警和补偿处理。

## 6. 多实例缓存失效通知（第二阶段，暂不实施）

第一阶段按单 Java 实例进行改造和验证，不实现 Redis Pub/Sub 或 Redisson
Topic 跨实例缓存失效通知。

单实例下，修改操作在数据库事务提交后删除 Redis
正向缓存，再删除当前实例的 Caffeine 正向缓存。

第二阶段如果部署多个 Java 实例，每个实例都有独立的
Caffeine，因此需要增加跨实例失效通知：

``` text
       Java 实例 A                 Java 实例 B
           |                           |
       Caffeine A                  Caffeine B
           |                           |
           +-----------+---------------+
                       |
                    Redis
                       |
                 缓存失效通知
```

第二阶段通知流程：

1.  A 获取该短链接的 Write Lock。
2.  A 更新 MySQL 并提交事务。
3.  A 删除 Redis 正向缓存。
4.  A 删除自身 Caffeine 正向缓存。
5.  A 发布包含 `fullShortUrl` 的缓存失效消息。
6.  B 收到消息后删除对应 Caffeine Key。
7.  A 完成失效处理后释放 Write Lock。

只有影响正向缓存内容或短链接可用状态的修改才需要发布正向缓存失效通知。只修改
`gid`、`describe`、`favicon`
等不改变正向缓存内容的操作，不需要发布正向缓存失效通知。

**第二阶段必须补充的可靠性考虑：**

- Redis Pub/Sub 是即时推送，不会为断线实例重放历史消息。
- 实例重新订阅时应清理本地缓存，避免漏掉通知后继续使用旧值。
- 保留较短 Caffeine TTL 作为兜底。
- 测试收到通知时另一个请求正在回填旧值的竞态。
- 如果需要可靠恢复失效事件，后续考虑 Outbox 或其他持久化事件机制。

第一阶段不实现上述多实例通知，避免一次改造引入过多变量。

## 7. 配置与代码调整范围

| 文件或模块                               | 第一阶段改造内容                                         |
|------------------------------------------|----------------------------------------------------------|
| `project/pom.xml`                        | 引入 Caffeine                                            |
| `ShortLinkRedirectCache.java` / 缓存服务 | 封装 Caffeine 查询、Redis Lua 查询、回填和失效           |
| `RedisKeyConstant.java`                  | 统一短链接 ReadWriteLock Key；清理旧的 `goto` 独立锁引用 |
| `ShortLinkServiceImpl.java`              | 改造跳转回源、分组迁移和短链接修改流程                   |
| `ShortLinkStatsProcessService.java`      | 确保统计消费者使用统一 ReadWriteLock 的 Read Lock        |
| `RecycleBinServiceImpl.java`             | 回收站状态变更使用统一 Write Lock，并按需失效缓存        |
| `short-link.redirect-cache.*` 启动配置    | 设置 Caffeine 容量、TTL 和 Redis 删除重试                |

第一阶段不新增 Pub/Sub 监听器或跨实例通知组件。第二阶段再增加对应组件。

实现时重点检查所有锁调用方是否使用同一个 Key：

- 跳转数据库回源：Write Lock。
- 分组迁移：Write Lock。
- 影响跳转结果的修改：Write Lock。
- RabbitMQ 统计消费者：Read Lock。

不能只修改 `ShortLinkServiceImpl` 而遗漏统计消费者，否则锁仍然无法协调。

## 8. 测试与性能验证

### 8.1 功能正确性测试

| 测试场景                           | 验证内容                                                                                               |
|------------------------------------|--------------------------------------------------------------------------------------------------------|
| Caffeine 命中                      | 正确返回 302 和 Location，不获取分布式锁                                                               |
| Caffeine 未命中、Redis 命中        | Lua 获取 URL + TTL，回填 Caffeine，不获取分布式锁                                                      |
| Redis 未命中、布隆过滤器判断不存在 | 直接返回 not-found，不获取分布式锁、不查 MySQL                                                         |
| Redis 未命中、空值缓存命中         | 直接返回 not-found，不获取分布式锁、不查 MySQL                                                         |
| Redis 未命中、需要回源             | 获取 Write Lock，二次检查后查询 MySQL                                                                  |
| 并发冷启动                         | 同一短链接的并发请求只有一个请求真正回源，其余请求锁内二次检查后使用缓存                               |
| 回源与分组迁移并发                 | 两者使用同一 Write Lock，不出现旧 gid 查询失败并写入错误空值缓存                                       |
| 统计消费者与分组迁移并发           | 统计消费者持有 Read Lock 时，分组迁移 Write Lock 等待；迁移完成前统计处理不读取到不一致的 gid/记录关系 |
| 多个统计消费者并发                 | 同一短链接多个统计消费者可同时持有 Read Lock；数据库统计更新结果正确                                   |
| 只修改 gid                         | 获取 Write Lock，但 Redis/Caffeine 正向缓存不被删除                                                    |
| 只修改描述/图标                    | 独立接口不获取业务锁、不清理正向缓存；综合更新接口按第一阶段规则持锁比较                               |
| 修改原始 URL                       | 数据库提交后删除 Redis 和本地 Caffeine，后续请求返回新 URL                                             |
| 修改有效期                         | 正向缓存失效，新的有效期判断生效                                                                       |
| 禁用/放入回收站                    | 正向缓存失效，后续请求不再跳转                                                                         |
| 恢复短链接                         | 正向缓存和空值缓存正确清理，可以重新正常跳转                                                           |
| 永久删除                           | 正向缓存和空值缓存均正确清理                                                                           |
| Redis 删除失败                     | 有界重试、错误日志、告警和补偿流程生效                                                                 |
| Redis 命中旧值竞态                 | 验证并记录允许的短暂旧值窗口，确认 Caffeine TTL 能限制本地旧值存活时间                                 |

### 8.2 性能测试分类

使用现有 k6 测试体系，保持测试数据、RPS 和运行环境一致。

| 场景            | 缓存状态                    | 测试目的                                     |
|-----------------|-----------------------------|----------------------------------------------|
| Redis 基线      | Redis 命中，关闭 Caffeine   | 获取原始性能                                 |
| 单热点短链接    | Caffeine 持续命中           | 测量本地缓存收益                             |
| 多热点短链接    | 多条短链接混合访问          | 观察本地缓存命中率和淘汰情况                 |
| Caffeine 冷缓存 | Redis 命中                  | 测量 L1 未命中、L2 命中的开销                |
| 双层缓存未命中  | 回源 MySQL                  | 测量数据库回源路径和锁等待                   |
| 缓存失效        | 修改 URL 后重新访问         | 验证缓存更新正确性                           |
| TTL 对比        | 分别使用 5 秒、30 秒、60 秒 | 比较命中率、Redis 请求量、P95/P99 和旧值窗口 |

第一阶段不做多实例性能测试；多实例通知测试放到第二阶段。

### 8.3 性能指标

主要关注：

- HTTP 请求 P95、P99。
- 实际 RPS 和正确 302 比例。
- Caffeine 命中率。
- Redis 请求量及命中率。
- MySQL 回源次数。
- ReadWriteLock 获取等待时间、持有时间。
- JVM 堆内存与 GC 情况。
- RabbitMQ 统计消息发布数、消费数和最终落库数。

**性能测试注意：**

主成绩保留 RabbitMQ 统计，确保性能优化没有破坏完整业务链路。

另外可以增加关闭统计的专项测试，单独测量：

``` text
查询 Caffeine / Redis
        ↓
获取原始 URL
        ↓
返回 HTTP 302
```

同一组对照实验中，开关统计之外的参数必须保持一致。

## 9. 实施顺序

建议按照以下顺序推进：

- [x] 引入 Caffeine，配置本地缓存容量和 5 秒初始 TTL。
- [x] 改造跳转读取流程：Caffeine 优先；Caffeine 未命中查
  Redis；Redis 命中使用 Lua 获取 URL + TTL 并回填；只有真正需要 MySQL
  回源时才获取 Write Lock。
- [x] 统一同一条短链接的 ReadWriteLock
  Key。数据库回源、分组迁移、影响跳转的修改使用 Write Lock；RabbitMQ
  统计消费者使用 Read Lock。
- [x] 改造 `updateShortLink()`
  和回收站操作，按字段变化决定是否删除正向缓存；数据库提交后删除
  Redis，再清理当前实例 Caffeine。
- [x] 补充 Redis
  删除失败的有界重试、错误日志、告警和补偿处理。
- [x] 验证回源和统计消费者分别与分组迁移并发、缓存命中与未命中，以及字段级缓存失效。
- [x] 使用 k6 对比 Redis 与多级缓存，完成 5、30、60 秒 TTL 和冷缓存实验。保留 5 秒默认值，冷启动统计缺失详见[实测报告](caffeine-benchmark-2026-12-13.md)。
- [ ] 第二阶段（后续）：部署多 Java 实例，引入 Redis Pub/Sub 或 Redisson
  Topic，实现跨实例 Caffeine 失效通知，并测试断线漏通知和并发旧值回填。

## 10. 本次改造的预期成果

第一阶段希望沉淀三个可以用于简历和面试的技术亮点：

1.  **多级缓存优化：** 引入 Caffeine + Redis 二级缓存，减少热点短链接的
    Redis 访问次数，通过 k6 对比量化跳转接口 P95/P99 的变化。
2.  **并发协调与缓存一致性：** 使用同一条短链接对应的
    ReadWriteLock，协调数据库回源、分组迁移和 RabbitMQ
    统计消费者；按字段依赖决定缓存失效范围，避免无意义删除正向缓存。
3.  **性能测试与可靠性验证：**
    构建单热点、多热点、缓存未命中、分组迁移并发和统计消费者并发等测试场景，验证性能收益及关键并发行为。

第二阶段再补充多实例 Caffeine 失效通知能力。

所有性能提升指标以实际测试结果为准，不预设优化幅度。
