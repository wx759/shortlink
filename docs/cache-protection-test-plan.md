# 短链缓存保护专项测试

## 测试环境

使用本地或专用测试实例。聚合服务开启 Caffeine，保留默认 5 秒 TTL，使用 RabbitMQ 和固定地区模式。关闭测试实例的全局限流。Redis 和 MySQL 使用本机开发配置。RabbitMQ 使用独立虚拟主机，启动前确认该虚拟主机归本次测试独占，且其他应用不会写入同一 MySQL 统计表。

测试短链的查找顺序为 Caffeine、Redis 正向缓存、布隆过滤器、Redis 空值缓存、Redisson 写锁。取得锁后再检查 Redis 和空值缓存，仍未命中才回源。Redis 正向键为 `short-link:goto:host[:port]/短码`，空值键为 `short-link:is-null:goto_host[:port]/短码`，空值 TTL 为 30 分钟。布隆过滤器按 1 亿预计元素、0.001 预期误判率初始化，实际结果取决于滤器已有数据。

## 四个实验

| 实验 | k6 脚本 | 操作与验收 |
| --- | --- | --- |
| 冷缓存回填 | `performance/cache-cold-warm.js` | 现有清单前 20 条。先检查准确的跳转地址，再删除这 20 条的正向和空值键，等 Caffeine 过期。20 个 VU 各访问一条短链两次，分别记录首次和立即复访的 p95/p99。预期 40 次正确 302、20 次回源、20 次本地命中、20 个 Redis 地址回填。两次 Redis 检查会让首次访问产生 40 次正向 miss。在此基础上通过 20 次 L1 命中、0 次 Redis 正向 hit 和 40 次 miss 交叉验证复访走 Caffeine。 |
| 布隆过滤器防护 | `performance/cache-bloom-penetration.js` | 用随机运行前缀生成 1,000 个不同的、不预置业务记录的测试路径，每条一次，20 RPS。校验 302 到 `/page/notfound`。本次验收门槛为至少 99% 布隆拦截、最多 1% MySQL 回源；按实测记录误判。 |
| 空值缓存 | `performance/cache-null-value.js` | 通过正常创建接口生成专用短链，再移入回收站。清理其两个 Redis 键，等待本地缓存过期。单 VU 连续访问 100 次。预期 100 次正确 notfound、1 次回源、99 次空值命中、0 次布隆拦截。 |
| 热点同时回源 | `performance/cache-stampede.js` | 每个档位、每轮都正常创建一条新的专用有效短链，再清理两个键，等本地缓存过期。20／50／100 个 VU 各访问一次同一个冷键。每轮应只有 1 次 MySQL 回源，全部正确跳转且 Redis 回填成功。结束后另发两次探测，确认没有再回源且最后一次命中 L1。 |

四个脚本都禁止自动跟随重定向。运行器会启动只绑定 loopback 的临时 HTML 页面作为专用短链目标。测试链接在项目已有测试分组内创建，结束后通过回收站接口清理。布隆过滤器保留这些已创建过的键，符合现有行为。既有 20 条短链无需恢复数据库状态，冷缓存轮访问完成后 Redis 自然回填。布隆误判生成的空值键按现有 30 分钟 TTL 到期。全程只删除明确列出的测试缓存键。

## 指标与报告

- `shortlink.redirect.bloom.rejected` 统计布隆拦截次数，`shortlink.redirect.null-cache.hits` 统计空值直接返回，覆盖锁前和锁内二次检查。每个返回路径只计一次。
- `cache.gets` 使用 `cache:shortlink.redirect.local` 和 `result:hit`。`shortlink.redirect.redis.lookups` 记录正向缓存 hit/miss。`shortlink.redirect.mysql.lookups` 统计进入 MySQL 回源的请求，一个请求可能执行两条 SQL。
- `shortlink.redirect.lock` 的 `phase:wait, operation:refill` 样本数是取得回源锁的次数，其中包含几乎无需等待的调用。等待 p95/p99 使用 Prometheus 直方图前后增量，报告对应桶的上界。只对临时测试实例启用该直方图。
- 有效跳转单独保存发布成功、拒绝、超时、RabbitMQ 入队和 ACK、积压与落库数。缓存验收只看跳转和回源等缓存指标。无效跳转预期发布计数不增。RabbitMQ 管理接口的累积值可能有采样延迟，报告保留应用计数和数据库实际写入数。
- 各轮保存 k6 摘要、输出、RabbitMQ 采样、断言和 JSON 结果到 `docs/performance-results/cache-protection/`。正式汇总在[专项实测报告](cache-protection-results-2026-12-14.md)。

## 本机执行

先启动已有本地 MySQL、Redis、RabbitMQ，使用 JDK 17 打包。以本机 RabbitMQ `guest` 默认开发账号示例，创建专用虚拟主机：

```sh
mvn -pl aggregation -am package
rabbitmqctl add_vhost shortlink-cache-local
rabbitmqctl set_permissions -p shortlink-cache-local guest '.*' '.*' '.*'
```

用临时端口运行聚合 JAR。100 条原样本的域名仍由 k6 的 Host 映射保留。新建的专用短链使用临时端口。

```sh
SHORT_LINK_STATS_LOCALE_MODE=fixed java -jar aggregation/target/shortlink-aggregation.jar \
  --spring.profiles.active=local \
  --server.port=18087 --short-link.domain.default=127.0.0.1:18087 \
  --spring.rabbitmq.virtual-host=shortlink-cache-local \
  --short-link.flow-limit.enable=false \
  --management.metrics.distribution.percentiles-histogram.shortlink.redirect.lock=true
```

另一个终端运行全部实验，每个场景和并发档位重复 3 次。默认读取 Redis 6379、MySQL 3306 和 RabbitMQ 管理端口 15672。可用 `PERF_REDIS_PASSWORD`、`PERF_MYSQL_PASSWORD`、`PERF_RABBIT_USER`、`PERF_RABBIT_PASSWORD` 覆盖采集脚本的本地开发配置。

```sh
python3 docs/run-cache-protection-tests.py all \
  --base-url http://127.0.0.1:18087 --rabbit-vhost shortlink-cache-local --repeat 3
```

将 `all` 替换为 `cold-warm`、`bloom`、`null-value` 或 `stampede` 可执行对应脚本以及自动准备、采样和清理。直接运行 k6 时，冷缓存脚本读固定 20 条清单；布隆脚本需 `BASE_URL` 和独立十六进制 `RUN_ID`；空值脚本需 `SHORT_URL`；并发脚本需 `SHORT_URL`、`EXPECTED_LOCATION` 和 `VUS`。直接运行前需按上表手动准备缓存状态。

结束后停止临时后端，并删除自己创建的专用 RabbitMQ 虚拟主机。默认业务虚拟主机和其他用户的短链保留原状。
