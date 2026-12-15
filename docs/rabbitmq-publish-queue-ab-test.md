# RabbitMQ 发布线程池有界队列 A/B 对照

执行日期：2026-12-14（北京时间）。聚合 JAR SHA-256：`31ce5f2682558b563e446e437ae6704343fa4f78917ba3f8a59f3140cdddd354`。

## 实验问题与开跑状态

[上次发布链路压测](rabbitmq-publish-benchmark-2026-12-14.md)在 20 RPS 三轮记录到 24 次发布池拒绝。每次拒绝都对应缺失的统计，而所有 HTTP 跳转仍正确。本次比较短暂排队能否减少这类缺失，同时看超时和 HTTP 尾延迟。

| 参数 | A | B |
| --- | --- | --- |
| 队列 | SynchronousQueue，0 个等待位置 | ArrayBlockingQueue，64 个等待位置 |
| 线程、拒绝策略 | 4 个，AbortPolicy | 4 个，AbortPolicy |
| 发布总预算、最多尝试次数 | 250 ms、2 次 | 250 ms、2 次 |

每轮启动同一份 JDK 17 聚合 JAR，使用同一个新建的本机独立 RabbitMQ 虚拟主机和队列。逐条 SQL 日志和业务限流关闭，地区查询为 fixed，消费者配置保持仓库默认值。预热对 A/B 执行相同的五批专用短链请求，每批并发 8 个。开跑前发布池大小为 4、活跃数与排队数均为 0，三类 RabbitMQ 队列清空，再采 Prometheus 和 MySQL 基线。保留 Redis 的 100 条正式样本地址，专用短链承担预热，正式样本的 Caffeine TTL 为 5 秒且开跑前已闲置超过 5 秒。

每档采用相同的 100 条混合流量，前 20 条承担约 80% 请求。k6 使用固定到达速率，每轮 120 秒。10、20、30 RPS 每档有 3 个 A/B 配对，交替先跑 A 或 B。切换配置时先停上一实例，避免两个实例同时消费。运行中约每 0.25 秒采样发布池，RabbitMQ 队列沿用既有每秒采样。采样峰值可能漏掉更短的突发。新实验的业务环境与旧报告相同类型，使用新建隔离虚拟主机，旧报告原始数据独立保留。

30 RPS 第 1 对的 B 组首次准备时，预热后的快照未通过空闲检查，k6 尚未启动。已完成的 13 轮保留。重新建同名隔离虚拟主机，继续使用同一 JAR 和正式样本，从该组的预热重新开始。运行器增加了有界复核，只有两次 MySQL 计数一致、发布池空闲且队列为空才开跑。

## 250 ms 预算怎么算

预算从进入发布方法开始。B 组里，任务在队列等待的时间也会耗掉预算。HTTP 等完预算后仍按现有逻辑对 Future 调用 cancel(true)。若该任务还在队列中，取消不会立即释放等待位置；工作线程取到已取消的 Future 后，不会运行发送逻辑，才释放了该位置。若工作线程已开始发送，调用方超时后消息可能已经送达，须查 MySQL 确认。

待发布池排空后，可以用「成功提交数减实际执行入口数」观察被接收但未进入工作任务的次数。执行入口使用 executor.wait Timer 的 COUNT，取消前已经开始执行的任务仍计入。该值与调用方超时、拒绝、最终落库分别报告。单次尝试的 Confirm 超时与整个调用方超时也分别记录。

## 复现

从仓库根目录用 JDK 17 打包。启动本地 Redis、MySQL、RabbitMQ 和 RabbitMQ 管理端点，确认测试库没有其他写入。运行器创建独立虚拟主机，测试后清理。

```sh
mvn -pl aggregation -am package
python3 docs/run-rabbitmq-queue-ab.py
```

服务配置 `short-link.stats.rabbitmq.publish-queue-capacity` 默认为 0。单独跑档位可传 `--rates 20`，默认跑 10、20、30 三档，每组每档 `--repeat 3`。原始 k6、MySQL 汇总、Prometheus 起止快照和逐点队列数据位于 `docs/performance-results/rabbitmq-queue-ab/`。











## 实测记录

已保存 **18/18 轮**。[本机原始目录](performance-results/rabbitmq-queue-ab/20261214-155818/) · [结构化汇总](performance-results/rabbitmq-queue-ab/20261214-155818/summary.json)。每个对照格按 A / B 顺序列数。缺失是 k6 请求数减 MySQL 去重表新增行数，逐轮保留 k6 漏发和 HTTP 正确性。

### 10 RPS

| 配对 | 实际 RPS A / B | 请求 A / B | 正确 302 A / B | k6 漏发 A / B | p95 A / B（ms） | p99 A / B（ms） | 活跃峰值 A / B | 队列峰值 A / B |
| ---: | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 10.00 / 10.01 | 1200 / 1201 | 1200 / 1201 | 0 / 0 | 11.4 / 12.1 | 18.8 / 21.5 | 1 / 2 | 0 / 0 |
| 2 | 10.00 / 10.00 | 1200 / 1200 | 1200 / 1200 | 0 / 0 | 9.0 / 14.8 | 14.3 / 66.2 | 1 / 1 | 0 / 0 |
| 3 | 10.01 / 10.00 | 1201 / 1200 | 1201 / 1200 | 0 / 0 | 21.3 / 20.6 | 93.3 / 83.1 | 2 / 1 | 0 / 0 |

| 配对 | 发布成功 A / B | 拒绝 A / B | 失败 A / B | 调用方超时 A / B | Confirm 超时 A / B | 落库 A / B | 缺失 A / B |
| ---: | --- | --- | --- | --- | --- | --- | --- |
| 1 | 1200 / 1201 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 1200 / 1201 | 0 / 0 |
| 2 | 1200 / 1200 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 1200 / 1200 | 0 / 0 |
| 3 | 1197 / 1200 | 3 / 0 | 4 / 0 | 1 / 0 | 2 / 4 | 1198 / 1200 | 3 / 0 |

### 20 RPS

| 配对 | 实际 RPS A / B | 请求 A / B | 正确 302 A / B | k6 漏发 A / B | p95 A / B（ms） | p99 A / B（ms） | 活跃峰值 A / B | 队列峰值 A / B |
| ---: | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 20.01 / 20.00 | 2401 / 2400 | 2401 / 2400 | 0 / 0 | 9.4 / 11.1 | 23.7 / 30.2 | 1 / 3 | 0 / 1 |
| 2 | 20.00 / 20.01 | 2400 / 2401 | 2400 / 2401 | 0 / 0 | 10.4 / 11.0 | 35.9 / 68.1 | 1 / 4 | 0 / 0 |
| 3 | 20.01 / 20.00 | 2401 / 2400 | 2401 / 2400 | 0 / 0 | 120.3 / 9.4 | 545.6 / 31.0 | 4 / 1 | 0 / 1 |

| 配对 | 发布成功 A / B | 拒绝 A / B | 失败 A / B | 调用方超时 A / B | Confirm 超时 A / B | 落库 A / B | 缺失 A / B |
| ---: | --- | --- | --- | --- | --- | --- | --- |
| 1 | 2401 / 2400 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 1 | 2401 / 2400 | 0 / 0 |
| 2 | 2400 / 2401 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 1 | 2400 / 2401 | 0 / 0 |
| 3 | 2302 / 2400 | 81 / 0 | 99 / 0 | 11 / 0 | 35 / 0 | 2320 / 2400 | 81 / 0 |

### 30 RPS

| 配对 | 实际 RPS A / B | 请求 A / B | 正确 302 A / B | k6 漏发 A / B | p95 A / B（ms） | p99 A / B（ms） | 活跃峰值 A / B | 队列峰值 A / B |
| ---: | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 30.01 / 30.01 | 3601 / 3601 | 3601 / 3601 | 0 / 0 | 9.5 / 10.8 | 22.8 / 39.1 | 4 / 2 | 0 / 2 |
| 2 | 30.00 / 30.01 | 3600 / 3601 | 3600 / 3601 | 0 / 0 | 9.5 / 10.5 | 37.9 / 46.2 | 4 / 4 | 0 / 1 |
| 3 | 30.01 / 30.01 | 3601 / 3601 | 3601 / 3601 | 0 / 0 | 8.6 / 9.9 | 22.4 / 32.9 | 2 / 4 | 0 / 3 |

| 配对 | 发布成功 A / B | 拒绝 A / B | 失败 A / B | 调用方超时 A / B | Confirm 超时 A / B | 落库 A / B | 缺失 A / B |
| ---: | --- | --- | --- | --- | --- | --- | --- |
| 1 | 3597 / 3601 | 4 / 0 | 4 / 0 | 0 / 0 | 0 / 0 | 3597 / 3601 | 4 / 0 |
| 2 | 3594 / 3601 | 6 / 0 | 6 / 0 | 0 / 0 | 0 / 1 | 3594 / 3601 | 6 / 0 |
| 3 | 3598 / 3601 | 3 / 0 | 3 / 0 | 0 / 0 | 0 / 0 | 3598 / 3601 | 3 / 0 |

### 发布阶段耗时与队列核对

Timer 列是本轮平均毫秒数。发送与等 Confirm 按尝试计数。RabbitMQ 积压为周期采样峰值，确切峰值可能更高。每轮数据库起止行数与事件 ID 核对在对应发布指标 JSON。

| RPS / 轮次 / 组 | 总耗时 | 提交 | 工作线程等待 | 发送 | Confirm 等待 | 提交后未执行 | 已完成任务 | Ready / 未 ACK / 死信 | 数据 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 10 / 1 / A | 2.843 | 0.022 | 0.040 | 0.231 | 2.255 | 0.0 | 1200 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/01-10rps-r1-A-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/01-10rps-r1-A-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/01-10rps-r1-A-pool.json) |
| 10 / 1 / B | 3.026 | 0.019 | 0.039 | 0.232 | 2.411 | 0.0 | 1201 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/02-10rps-r1-B-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/02-10rps-r1-B-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/02-10rps-r1-B-pool.json) |
| 10 / 2 / B | 3.563 | 0.019 | 0.067 | 0.272 | 2.868 | 0.0 | 1200 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/03-10rps-r2-B-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/03-10rps-r2-B-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/03-10rps-r2-B-pool.json) |
| 10 / 2 / A | 2.469 | 0.019 | 0.035 | 0.208 | 1.955 | 0.0 | 1200 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/04-10rps-r2-A-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/04-10rps-r2-A-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/04-10rps-r2-A-pool.json) |
| 10 / 3 / A | 4.067 | 0.022 | 0.049 | 0.628 | 3.099 | 0.0 | 1198 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/05-10rps-r3-A-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/05-10rps-r3-A-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/05-10rps-r3-A-pool.json) |
| 10 / 3 / B | 4.599 | 0.020 | 0.188 | 0.281 | 3.716 | 0.0 | 1200 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/06-10rps-r3-B-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/06-10rps-r3-B-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/06-10rps-r3-B-pool.json) |
| 20 / 1 / B | 3.012 | 0.015 | 0.035 | 0.209 | 2.507 | 0.0 | 2400 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/07-20rps-r1-B-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/07-20rps-r1-B-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/07-20rps-r1-B-pool.json) |
| 20 / 1 / A | 2.722 | 0.016 | 0.031 | 0.181 | 2.259 | 0.0 | 2401 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/08-20rps-r1-A-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/08-20rps-r1-A-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/08-20rps-r1-A-pool.json) |
| 20 / 2 / A | 2.722 | 0.015 | 0.062 | 0.181 | 2.221 | 0.0 | 2400 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/09-20rps-r2-A-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/09-20rps-r2-A-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/09-20rps-r2-A-pool.json) |
| 20 / 2 / B | 3.586 | 0.019 | 0.169 | 0.276 | 2.816 | 0.0 | 2401 | 0 / 18 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/10-20rps-r2-B-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/10-20rps-r2-B-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/10-20rps-r2-B-pool.json) |
| 20 / 3 / B | 2.724 | 0.015 | 0.032 | 0.225 | 2.211 | 0.0 | 2400 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/11-20rps-r3-B-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/11-20rps-r3-B-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/11-20rps-r3-B-pool.json) |
| 20 / 3 / A | 8.834 | 0.103 | 0.262 | 2.018 | 6.668 | 0.0 | 2320 | 0 / 11 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/12-20rps-r3-A-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/12-20rps-r3-A-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/12-20rps-r3-A-pool.json) |
| 30 / 1 / A | 2.776 | 0.014 | 0.040 | 0.188 | 2.324 | 0.0 | 3597 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/13-30rps-r1-A-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/13-30rps-r1-A-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/13-30rps-r1-A-pool.json) |
| 30 / 1 / B | 2.801 | 0.013 | 0.064 | 0.174 | 2.320 | 0.0 | 3601 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/14-30rps-r1-B-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/14-30rps-r1-B-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/14-30rps-r1-B-pool.json) |
| 30 / 2 / B | 2.902 | 0.013 | 0.054 | 0.170 | 2.423 | 0.0 | 3601 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/15-30rps-r2-B-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/15-30rps-r2-B-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/15-30rps-r2-B-pool.json) |
| 30 / 2 / A | 2.869 | 0.023 | 0.051 | 0.162 | 2.390 | 0.0 | 3594 | 0 / 2 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/16-30rps-r2-A-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/16-30rps-r2-A-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/16-30rps-r2-A-pool.json) |
| 30 / 3 / A | 2.763 | 0.013 | 0.034 | 0.194 | 2.279 | 0.0 | 3598 | 0 / 4 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/17-30rps-r3-A-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/17-30rps-r3-A-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/17-30rps-r3-A-pool.json) |
| 30 / 3 / B | 2.825 | 0.017 | 0.058 | 0.177 | 2.323 | 0.0 | 3601 | 0 / 1 / 0 | [发布](performance-results/rabbitmq-queue-ab/20261214-155818/18-30rps-r3-B-publisher.json) · [k6](performance-results/rabbitmq-queue-ab/20261214-155818/18-30rps-r3-B-k6.json) · [采样](performance-results/rabbitmq-queue-ab/20261214-155818/18-30rps-r3-B-pool.json) |

## 分档结论

| RPS | A 统计完整轮数 / 轮数 | B 统计完整轮数 / 轮数 | 拒绝 A / B | 调用方超时 A / B | 缺失 A / B | 三轮 p99 中位 A / B（ms） |
| ---: | --- | --- | --- | --- | --- | --- |
| 10 | 2/3、3/3 | 3 / 0 | 1 / 0 | 3 / 0 | 18.8 / 66.2 |
| 20 | 2/3、3/3 | 81 / 0 | 11 / 0 | 81 / 0 | 35.9 / 31.0 |
| 30 | 0/3、3/3 | 13 / 0 | 0 / 0 | 13 / 0 | 22.8 / 39.1 |

### 完整性与延迟结论

- **64 个等待位在这次测试中够用。** A 组共 21,605 次正确跳转、21,508 条落库，97 条缺失均对应发布池拒绝。B 组 21,605 次全部正确跳转并落库，拒绝、发布最终失败和调用方超时均为 0。队列采样峰值最高为 3，未观察到持续堆积，也无法由此确定所需的最小容量。
- **必须按事件 ID 核对超时和发布失败。** A 组的 12 条调用方超时与 7 条“未能确认统计消息已入队”均已落库，另有 97 条拒绝事件均没有落库。B 组虽然记录了 7 次单次 Confirm 等待超时，但最终没有发布失败。按调用结果直接计算丢失会把这些事件误判为缺失。
- **本次未看到排队耗尽 250 ms 预算。** B 组接受的任务均进入执行入口。10／20／30 RPS 的平均工作线程等待为 0.098／0.078／0.058 ms。A 组分别为 0.041／0.117／0.042 ms。B 组的短时排队没有在这批实测里转成调用方超时；自检已验证持续阻塞时会发生超时，并且取消后的任务会等工作线程取出才释放队列位置。
- **完整性改善，同时部分档位的 HTTP 尾延迟更高。** 三档 HTTP p95 中位数 A → B 分别为 11.4 → 14.8 ms、10.4 → 11.0 ms、9.5 → 10.5 ms。p99 在 10 RPS 增加 47.4 ms，在 20 RPS 降低 4.9 ms，在 30 RPS 增加 16.3 ms。样本每档只有三对，单轮突发不同，无法把 p99 差值全部归因于队列等待。
- **负载判断**：B 组通过了本机 30 RPS、每轮 120 秒、重复三次的最高测试档。18 轮均无 k6 漏发，主队列待消费与死信采样峰值均为 0，停测后都清空。A 组这次没有通过任何一个档位的三轮零缺失验收。更长稳态、高于 30 RPS 和不同工作负载下的处理上限尚未验证。默认仍为 A 组的容量 0，启用 B 组时显式设置容量 64。
