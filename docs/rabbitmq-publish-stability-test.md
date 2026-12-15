# RabbitMQ 发布链路持续稳定性测试

## 目标与开跑前状态

2026-12-14（北京时间），在本机把上一轮 A/B 的 B 组单独运行 10 分钟。保持 30 RPS，观察统计完整性，以及发布池、RabbitMQ 和 HTTP 尾延迟是否随时间恶化。

| 项目 | 本轮初始设置或状态 |
| --- | --- |
| 应用和运行环境 | macOS arm64，JDK 17.0.21.1，k6 2.4.0。本机 Redis、MySQL、RabbitMQ，聚合应用监听 `127.0.0.1:18089` |
| 聚合 JAR | 与上一轮相同，SHA-256 `31ce5f2682558b563e446e437ae6704343fa4f78917ba3f8a59f3140cdddd354` |
| 发布线程池 | 4 个工作线程，`ArrayBlockingQueue(64)`，`AbortPolicy`。仅对本轮进程传入 `--short-link.stats.rabbitmq.publish-queue-capacity=64`，仓库默认容量仍为 0 |
| 发布参数 | 单次发布总预算 250 ms，最多尝试 2 次，使用相关性 Publisher Confirm |
| 消费者 | 2 个并发消费者，prefetch 10，手动 ACK。消费重试最多 3 次、间隔 5 秒，沿用现有死信策略 |
| 发布与地区查询 | RabbitMQ 统计模式，固定地区 `fixed`，关闭业务限流和逐条 SQL 日志 |
| 隔离与日志 | 新建本机专用虚拟主机 `shortlink-publish-ab-36104b8493`。本轮仅将统计消费者确认日志调至 DEBUG，记录 `eventId` 和事务是否实际写入，用于重复检查与 MySQL 对账 |
| 数据与分布 | 沿用 A/B 的 `docs/performance-shortlinks.json` 中 100 条短链。每 400 次迭代中前 20 条合计承担 320 次请求，其余 80 条各承担 1 次 |
| Caffeine | 开启，TTL 5 秒。新 JVM 只用专用短链预热，正式 100 条短链开跑前未被此 JVM 访问，L1 初始为空 |
| Redis | 正式 100 条短链的正向地址缓存预先存在，开跑前查验 100 个键均存在 |
| 预热及排空 | 专用短链 5 批，每批并发 8 次。开跑前发布池大小为 4，活跃数与等待数均为 0、剩余容量 64，主队列、重试队列和死信队列 Ready/Unacked 均为 0 |
| MySQL 与指标基线 | 发布与消费排空后取 MySQL 去重表和 Prometheus 基线。两次 MySQL 计数以及 k6 启动前再次读取得到相同值。正式结果取起止计数差 |
| k6 | `constant-arrival-rate`，30 RPS × 600 秒，预分配 50 VU，禁止跟随重定向，同时检查 HTTP 302 和 `Location` 与预置的目标地址完全相等 |

配置和实验入口沿用[上一轮 A/B 报告](rabbitmq-publish-queue-ab-test.md)。本轮只扩展测试脚本，未改应用及默认配置。

## 验收结果

**30 RPS 跑满 10 分钟，HTTP 跳转通过，统计完整性未通过。** 18,001 次请求均正确跳转，17,992 个唯一事件落库，完整率 **99.95%**。9 个缺失事件在所有队列清空后仍未查到。以本轮实际请求数 18,001 为分母。

| 请求数 / 实际 RPS | k6 漏发 | 正确 302 且 Location 匹配 | HTTP 错误率 | P50 / P95 / P99（ms） | MySQL 唯一落库 / 缺失 |
| --- | ---: | ---: | ---: | --- | --- |
| 18,001 / 30.002 | 0 | 18,001（100%） | 0% | 3.20 / 10.44 / 73.80 | 17,992 / **9** |

热点样本收到 14,401 次请求，其余样本收到 3,600 次。Caffeine 命中 12,291 次、未命中 5,710 次，归入后者的 5,710 次 Redis 查找均命中。正式运行期间两层缓存状态随流量自然变化。

## 每分钟结果

| 分钟 | HTTP 请求 | P50（ms） | P95（ms） | P99（ms） | 发布池活跃峰值 | 发布池排队峰值 | 发布平均排队（ms） | RabbitMQ 主队列 Ready 峰值 | 主队列 Unacked 峰值 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,800 | 3.60 | 16.14 | 93.80 | 3 | 0 | 0.155 | 0 | 6 |
| 2 | 1,800 | 3.52 | 8.91 | 22.14 | 3 | 0 | 0.048 | 0 | 6 |
| 3 | 1,799 | 3.38 | 15.26 | 115.85 | 4 | 4 | 0.217 | 0 | 1 |
| 4 | 1,801 | 3.29 | 10.42 | 36.90 | 3 | 0 | 0.039 | 0 | 1 |
| 5 | 1,800 | 3.13 | 6.39 | 11.90 | 2 | 0 | 0.017 | 0 | 1 |
| 6 | 1,800 | 3.00 | 5.82 | 12.33 | 2 | 0 | 0.017 | 0 | 1 |
| 7 | 1,800 | 3.33 | 23.73 | 245.01 | 4 | 17 | 0.798 | 0 | 6 |
| 8 | 1,800 | 2.95 | 8.49 | 26.85 | 3 | 0 | 0.023 | 0 | 1 |
| 9 | 1,800 | 2.98 | 6.61 | 21.16 | 1 | 0 | 0.066 | 0 | 1 |
| 10 | 1,801 | 2.88 | 34.14 | 178.62 | 4 | 5 | 1.626 | 0 | 13 |

![发布池和 RabbitMQ 每分钟队列峰值](rabbitmq-publish-stability-queues.svg)

HTTP 按请求完成时间分分钟，最后的在途请求归到第 10 分钟。总体百分位取自 k6 汇总，分钟百分位由原始 HTTP 耗时点计算。发布池按约 250 ms 采样，RabbitMQ 按约 1 秒采样，正式窗口内分别取得 2,372 和 593 个样本，采集错误均为 0。平均排队按各分钟 `executor.wait` 的累计耗时差除以计数差。RabbitMQ 管理端指标有刷新延迟，图中峰值和排空时间是采样观测值。

发布池仅在 7 个采样点有等待任务，峰值 17，尚余 47 个位置。第 7 分钟的峰值出现在 20:33:33.724，约 275 ms 后的下一次采样已回到 0。RabbitMQ 主队列所有采样的 Ready 都为 0，Unacked 峰值 13，重试队列和死信队列的 Ready 与 Unacked 峰值均为 0。第 7、10 分钟出现排队等待和 HTTP 尾延迟的短时尖峰。第 8、9 分钟的 P99 分别回落到 26.85 和 21.16 ms，未观察到逐分钟持续恶化。

## 发布与落库对账

| 发布池提交 / 完成 | 拒绝 | 应用确认发布成功 | 应用最终发布失败 | 调用方超时 | 单次 Confirm 等待超时 | Broker NACK |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 18,001 / 18,001 | 0 | 17,982 | 19 | 9 | 16 | 0 |

| 发布阶段 | 样本数 | 平均耗时（ms） |
| --- | ---: | ---: |
| `publish.total` | 18,001 | 3.378 |
| `publish.submit` | 18,001 | 0.011 |
| `publish.executor.wait` | 18,001 | 0.301 |
| `publish.send` | 18,000 | 0.132 |
| `publish.confirm.wait` | 18,000 | 2.590 |

应用记录了 18,000 次发送尝试。RabbitMQ 主队列的发布、投递和 ACK 计数，从预热后的 40 条增长到实验结束后的 18,040 条，期间未观察到 Broker 重投递。正式阶段的 18,000 条消费分为 17,992 次实际写入和 8 次重复事件命中去重。MySQL 去重表从 68,162 增至 86,154，新增的 17,992 行与本轮消费者记录的唯一 `eventId` 完全吻合。

| 应用记录的最终结果 | 事件数 | 按 `eventId` 查到落库 | 排空后仍缺失 |
| --- | ---: | ---: | ---: |
| 调用方等待发布任务超时，结果未知 | 9 | 7 | 2 |
| 发布任务结束时未能确认入队 | 10 | 3 | 7 |
| 合计 | 19 | 10 | **9** |

16 次 Confirm 超时按**发送尝试**累计。同一个事件可能再次尝试，超时的那次发送也可能已到达 Broker。现有 JAR 不记录每次 Confirm 超时对应的 `eventId`，因此无法逐次归属这 16 个计数。本轮通过全部 19 个最终发布失败的事件 ID、8 个重复投递的事件 ID，以及所有写成功的事件 ID 完成最终对账。10 个调用失败的事件最终落库，另外 9 个在消费确认日志和 MySQL 中都没有对应记录。

## 两次延迟尖峰与排空

- **20:33:33 至 20:33:36。** 发布池 4 个线程同时活跃，等待峰值达到 17。这个时间窗口的 6 个最终发布失败事件都已落库。
- **20:37:01 左右。** 采到 4 个活跃线程和 5 个等待任务，13 个最终发布失败集中出现。这 13 个中 4 个已落库，9 个缺失。结束快照还记录到 268.34 ms 的滚动排队耗时最大值，已经超过 250 ms 的整体发布预算。预算从提交前开始计算，排队会压缩后续发送和等确认的时间。现有采样能定位到发布链路的预算耗尽，无法进一步确定是什么因素触发了瞬时停顿。
- **停发后。** 按首个迭代估算，正式窗口为 20:27:14.95 至 20:37:14.95。停发后约 **5.57 秒**首次采到主队列和重试队列均为空（距 k6 进程退出 **5.05 秒**）。k6 退出后约 **7.32 秒**，发布池和 RabbitMQ 三队列连续三次采样均为空闲。首次排空检查后与最终检查的 MySQL 计数一致。按消费者日志，有 1 个事件的写入成功与 ACK 日志出现在估算停发点后几毫秒，已纳入最终计数。

## 结论

| 问题 | 实测结论 |
| --- | --- |
| 30 RPS 持续 10 分钟能否稳定运行 | 流量和跳转达标，统计完整性未达标。 |
| 4 个工作线程是否足够 | 能处理大部分时段的负载，但多个窗口达到 4 个活跃线程，且出现超时和缺失，尚不能认定它满足完整性要求。 |
| 64 个等待位置是否明显堆积 | 有瞬时排队，采样峰值 17，未达到 64，没有拒绝或持续积压。 |
| 排队等待是否随运行时间增加 | 没有持续上升，第 7、10 分钟有明显尖峰。 |
| HTTP P95/P99 是否随时间恶化 | 没有逐分钟恶化，但第 7 分钟 P99 达 245.01 ms，第 10 分钟 P95/P99 达 34.14/178.63 ms。 |
| RabbitMQ 是否持续积压 | 未观察到。主队列 Ready 峰值为 0，Unacked 峰值 13，最终三类队列均为空。 |
| 最终统计是否全部落库 | 没有。按 18,001 次实际请求核对，唯一落库 17,992 个，缺失 9 个。 |
| 4 线程 + 64 队列能否作为稳定配置 | 可保留为对照基线。以统计零缺失为验收条件，本轮证据不足以将其认定为稳定配置。 |

## 运行命令与原始数据

在仓库根目录执行。运行器复用已有聚合 JAR 和本机测试数据，自动创建并清理专用 RabbitMQ 虚拟主机。每次运行生成新的时间戳目录。

```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export PATH="$JAVA_HOME/bin:$PATH"
export PYTHONDONTWRITEBYTECODE=1
VUS=50 python3 docs/run-rabbitmq-queue-ab.py --stability --port 18089
```

k6 退出码 0 表示跳转测试通过。稳定性运行器另外检查发布拒绝、调用方超时、死信、采样错误和落库完整性。后续运行如果触发这些验收条件，会先保存汇总和原始数据，再以非零状态退出。

本轮原始数据位于 [`docs/performance-results/rabbitmq-publish-stability/20261214-202654/`](performance-results/rabbitmq-publish-stability/20261214-202654/)。其中包括：

- [实验汇总](performance-results/rabbitmq-publish-stability/20261214-202654/summary.json)、[JAR 与工具版本](performance-results/rabbitmq-publish-stability/20261214-202654/environment.json)。
- [k6 汇总](performance-results/rabbitmq-publish-stability/20261214-202654/01-30rps-r1-B-k6.json)、[k6 逐点 JSON](performance-results/rabbitmq-publish-stability/20261214-202654/01-30rps-r1-B-k6-points.json.gz)、[分钟汇总](performance-results/rabbitmq-publish-stability/20261214-202654/minute-breakdown.json)。
- [Prometheus 起始快照](performance-results/rabbitmq-publish-stability/20261214-202654/01-30rps-r1-B-before.prom)、[结束快照](performance-results/rabbitmq-publish-stability/20261214-202654/01-30rps-r1-B-after.prom)、[发布池逐点采样](performance-results/rabbitmq-publish-stability/20261214-202654/01-30rps-r1-B-pool.json)。
- [RabbitMQ 逐点采样](performance-results/rabbitmq-publish-stability/20261214-202654/01-30rps-r1-B-rabbit.json)、[收尾投递计数](performance-results/rabbitmq-publish-stability/20261214-202654/rabbit-end-delivery-samples.jsonl)。
- [MySQL 事件 ID 核对](performance-results/rabbitmq-publish-stability/20261214-202654/01-30rps-r1-B-mysql-event-ids.json)、[最终发布失败事件 ID 及落库情况](performance-results/rabbitmq-publish-stability/20261214-202654/publish-warning-event-ids.json)。
