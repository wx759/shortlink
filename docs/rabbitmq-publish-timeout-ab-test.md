# RabbitMQ 发布总预算 A/B 对照实验

## 目标与初始状态

上一轮稳定性测试在 30 RPS 下完成 18,001 次正确跳转，最终有 9 个统计事件缺失。本次保持发布池、缓存和消费者配置一致，逐事件核对 250 ms 与 500 ms 两种总预算的发布结果与 MySQL 落库结果，同时比较 HTTP 尾延迟。[上一轮稳定性报告](rabbitmq-publish-stability-test.md)

| 条件 | A 组 | B 组 |
| --- | --- | --- |
| 发布总预算 | 250 ms | 500 ms |
| 发布池 | 4 个工作线程，`ArrayBlockingQueue(64)`，`AbortPolicy` | 相同 |
| Broker 发布确认 | 相关性 Confirm，最多 2 次发送尝试 | 相同 |
| 消费者 | 2 个并发、prefetch 10、手动 ACK，保留重试及死信策略 | 相同 |
| 流量 | k6 `constant-arrival-rate`，30 RPS × 600 秒，预分配 50 VU，禁止跟随重定向 | 相同 |
| 样本 | 100 条历史测试短链，前 20 条承担约 80%，检查 HTTP 302 和目标 Location | 相同 |
| 缓存 | Caffeine 开启、TTL 5 秒，正式短链开跑前 L1 为空；Redis 100 个正向地址键已验证存在 | 相同 |
| 预热与门槛 | 每轮重启应用，用专用短链进行 5 批、每批并发 8 次预热。等待 4 个发布线程均已创建、发布池空闲且三类 RabbitMQ 队列均为空，再采 Prometheus 和 MySQL 基线 | 相同 |
| 环境 | macOS arm64、JDK 17.0.21.1、k6 2.4.0，本机 Redis、MySQL、RabbitMQ，专用 RabbitMQ 虚拟主机 | 相同 |
| 其他 | 固定地区 `fixed`，关闭业务限流和逐条 SQL 日志，开启统计消费者确认日志及发布 JSONL 诊断 | 相同 |

同一份新聚合 JAR 的 SHA-256 为 `87cadb4bbdd16df3872f3f4b02c7ce47278a8fa9566b85c8d9a043871bc9117b`。仓库继续默认使用 250 ms；实验进程分别传入 `--short-link.stats.rabbitmq.publish-budget-ms=250` 和 `--short-link.stats.rabbitmq.publish-budget-ms=500`。JSONL 由测试进程启用，日常默认关闭。

## 发布链路与超时机制

1. `ShortLinkServiceImpl.recordVisit()` 生成访问事件的 UUID。生产者将同一个 ID 写入消息体和 AMQP `messageId`，后续发送尝试沿用它。
2. `RabbitStatsPublisher.publish()` 进入时用 `System.nanoTime()` 计算总截止时间，再把任务提交给发布池。线程池等待、调用 `RabbitTemplate.send()` 和等待 Confirm 都占用这个总预算。
3. 工作线程每次尝试前检查剩余预算及中断状态，再把当时的剩余时间除以剩余尝试次数，作为本次尝试的时间窗口。第一轮在几乎未排队时最多约 125 ms 或 250 ms。调用 `send()` 后仅用本次窗口内的剩余时间等 Confirm。可重试错误可能进入第二次尝试，进入前再次检查预算。
4. 调用方最多等到总截止时间，超时会调用 `Future.cancel(true)`。取消可能让尚未执行的任务不再执行，也可能只向工作的线程请求中断。发送已交给 Broker 时，取消不能撤回消息。
5. 只有工作线程拿到 ACK 且消息未被退回，才会记录工作线程发布成功。调用方若先超时，依然会记录调用失败。HTTP 跳转捕获统计异常后继续返回，因此发布失败可以和正确的 302 同时发生。

上一轮采到 18,001 次提交、18,001 次工作线程开始记录、18,000 次发送尝试。工作线程开始数与提交数相等，排除了“所有差额都来自任务尚未开始”的解释。发送尝试包含重试，不能把两列相减当成未发送事件数。上一轮消费记录有 17,992 个唯一 ID 和 8 个重复投递，配合 18,000 次主队列投递，说明有 9 个逻辑事件没有进入主队列的消费集合。旧 JAR 没有逐次记录工作线程在发送前看到的预算与中断状态，无法追溯这 9 个事件当时各自走了哪条分支。

本轮 JSONL 将调用方结果和工作线程结果分别记录，并以 `eventId`、调用序号和 `attemptNo` 关联。NanoTime 用于计算耗时，UTC 时间戳用于与 k6、RabbitMQ 和消费者日志对齐。文件由单独线程写入，若有诊断记录丢弃，分析脚本会拒绝对该轮下结论。以同一份 JAR 的 A/B 对比为准，因为两组都开启了诊断。

## 实验结论

**本次 500 ms 未减少统计缺失。** A1 落库 17,991 / 18,000（99.95%），B1 落库 17,750 / 17,981（98.72%）。两个档位里，缺失事件均未执行过 `RabbitTemplate.send()`。所有实际收到正确 302 的请求都按本轮事件数计入核对。

2026-12-14（北京时间）按 A1 → B1 运行，每轮实际安排 600 秒。A1 通过 k6 阈值。B1 有 20 次 `dropped_iterations`，k6 报 50 个 VU 已用尽，阈值失败。B1 另有一次 RabbitMQ 管理接口采样超时，其余采样和逐事件对账保留。漏发是未发出的 k6 迭代，未计入 B1 的 17,981 个实际事件。B1 先达到发布池容量、又出现压测端漏发，不能把两轮差值直接当作预算调整的独立影响。B1 未见预设改善，本次没有进入改善后的重复验证。

## HTTP 与发布池

| 轮次 | 预算（ms） | 请求/正确跳转 | 实际 RPS | 漏发 | 错误率 | P50 / P95 / P99（ms） | 活跃 / 等待峰值 | 提交 / 完成 | 拒绝 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A1 | 250 | 18,000 / 18,000 | 30.000 | 0 | 0.00% | 3.42 / 16.24 / 151.21 | 4 / 37 | 18,000 / 18,000 | 0 |
| B1 | 500 | 17,981 / 17,981 | 29.968 | 20 | 0.00% | 3.50 / 66.15 / 573.88 | 4 / 64 | 17,929 / 17,929 | 52 |

## 发布阶段耗时

每格依次为 **平均 / P50 / P95 / P99 / 最大**，单位 ms。发布总耗时按调用方从进入发布方法到返回计时，工作线程的结束状态另外记录。尝试耗时按实际进入尝试的样本计算。

| 轮次 | 线程池等待 | send | Confirm 等待 | 单次尝试 | 发布总耗时 |
| --- | --- | --- | --- | --- | --- |
| A1 | 0.767 / 0.019 / 0.079 / 3.955 / 241.118 | 0.326 / 0.088 / 0.246 / 0.583 / 615.299 | 3.336 / 1.695 / 7.340 / 41.106 / 481.055 | 3.883 / 1.952 / 7.965 / 46.460 / 615.429 | 4.795 / 2.023 / 8.479 / 72.338 / 483.637 |
| B1 | 5.381 / 0.019 / 0.340 / 291.300 / 1295.033 | 2.206 / 0.082 / 0.333 / 1.924 / 2915.179 | 4.933 / 1.719 / 13.418 / 72.475 / 702.660 | 7.455 / 1.981 / 15.654 / 91.922 / 2915.622 | 16.361 / 2.061 / 24.512 / 505.866 / 1831.307 |

## 发布与最终落库

| 轮次 | 唯一事件 | 实际 send 尝试 | 调用成功 / 失败 | 调用超时 | 取消请求 / 成功标记 | Confirm 超时 | Broker NACK | 提交后无 send | 唯一落库 / 缺失 | 重复投递 | 调用失败仍落库 | 调用成功但缺失 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A1 | 18,000 | 18,032 | 17,954 / 46 | 36 | 36 / 31 | 58 | 0 | 9 | 17,991 / 9 | 41 | 37 | 0 |
| B1 | 17,981 | 17,887 | 17,610 / 371 | 247 | 247 / 238 | 214 | 0 | 179 | 17,750 / 231 | 137 | 140 | 0 |

MySQL 按本轮所有生成的唯一事件 ID 查询，查询结果与消费者确认日志及去重表起止差值核对。发布失败按逻辑事件计数，Confirm 超时按尝试计数。发布池完成数包含排空中的 Future 任务，见事件日志中的工作线程开始、取消等字段。

| 轮次 | RabbitMQ Ready / Unacked / 重试 / 死信采样峰值 | MySQL 起始 / 最终 | k6 返回后首次采到主队列和重试均为空（秒） |
| --- | --- | --- | --- |
| A1 | 68 / 20 / 0 / 0 | 86,194 / 104,185 | 1 |
| B1 | 246 / 20 / 0 / 0 | 104,225 / 121,975 | 1 |

### 调用失败与无发送原因

失败按最后观测到的工作线程阶段归类，调用方是否超时另行统计。

| 轮次 | 调用失败的最终阶段 | 缺失事件的最终阶段 | 提交后无 send 的阶段 | 调用超时后工作线程仍成功 | send 返回后 Confirm 超时（其中最终落库） |
| --- | --- | --- | --- | --- | --- |
| A1 | `CONFIRM_INTERRUPTED` × 20、`CONFIRM_TIMEOUT` × 14、`TASK_NOT_STARTED` × 9、`TASK_STOPPED_BEFORE_ATTEMPT:BUDGET_EXHAUSTED` × 3 | `TASK_NOT_STARTED` × 9 | `TASK_NOT_STARTED` × 9 | 0 | 58（58） |
| B1 | `CONFIRM_INTERRUPTED` × 63、`CONFIRM_TIMEOUT` × 71、`TASK_NOT_STARTED` × 164、`TASK_REJECTED` × 52、`TASK_STOPPED_BEFORE_ATTEMPT:BUDGET_EXHAUSTED` × 21 | `TASK_NOT_STARTED` × 164、`TASK_REJECTED` × 52、`TASK_STOPPED_BEFORE_ATTEMPT:BUDGET_EXHAUSTED` × 15 | `TASK_NOT_STARTED` × 164、`TASK_STOPPED_BEFORE_ATTEMPT:BUDGET_EXHAUSTED` × 15 | 0 | 214（214） |

## 失败事件如何发生

**250 ms。** A1 的 9 个缺失事件全部在进入工作线程之前就被取消。以 `b3608b56-0149-4051-8174-e001868867d6` 为例，21:48:43.669 提交，约 253.58 ms 后调用方超时，取消被接受，整条记录没有 `TASK_STARTED` 或 `SEND_STARTED`。A1 另外 37 个调用失败事件最终都落了库。A1 的阶段原因不能回填到上一轮稳定性测试，上一轮的工作线程开始次数与提交数相同。

**500 ms。** B1 的 231 个缺失由三类组成：

- 52 个发布池拒绝。第一次采到等待位全满是在 21:59:01.229，4 个线程均活跃，64 个等待位均占用。
- 164 个任务提交后，调用方超时并取消，未执行工作线程代码。
- 15 个任务已开始执行，但第一次发送前预算已经耗尽。比如 `4081c15e-ef1f-4429-b710-567cde49b882` 的排队时间为 **500.08 ms**，工作线程记录 `BUDGET_EXHAUSTED` 后直接结束，从未调用 send。这复现了“已经开始但没有发送”的分支。

A1 的 58 次单次 Confirm 超时涉及 44 个事件。B1 的 214 次涉及 143 个事件。每次超时前，send 调用都已返回，对应事件最终全部查到落库。现有数据能验证逻辑事件到达过消费者。同一个事件多次尝试时，MySQL 行本身不能标出是哪次尝试先被消费。两轮都未观察到工作线程在调用方超时之后记录发布成功，但有 **27 个 A1** 和 **83 个 B1** 的调用方超时事件最终落库，所以不能把调用方超时当成 Broker 未收到。

B1 的 231 个缺失集中在 21:58 至 22:00，21:59 一分钟缺失 193 个。等待位满的前后，还出现了约 **2.92 秒**的单次 send 区间和一次 RabbitMQ 管理接口采样超时。B1 排队 P99 为 **291.30 ms**，高于 Confirm 等待 P99 的 **72.48 ms**，排队最长 **1,295.03 ms**。这些数字定位了失败经过的发布池等待和发送阶段，也显示了突发中的多个阶段同时变慢。当前没有同一时间轴的主机调度、JFR 和 Broker 内部诊断，无法把这次突发归因于 Broker、JVM 或主机调度中的某一项。预算限制代码还可以等待多久，线程实际恢复执行的时间以及 send 调用本身的耗时仍可能超过这个预算。

## 是否保留 500 ms

| 问题 | 本次证据 |
| --- | --- |
| 250 ms 是否过短 | A1 有 9 条因为调用方预算到期、任务尚未执行而缺失。说明 250 ms 无法覆盖这轮排队尖峰。 |
| 500 ms 是否解决了 9 条缺失 | 没有。B1 实际请求更少，缺失增至 231 条，最终发布失败从 46 增至 371。 |
| 500 ms 是否只是等得更久 | 发布总耗时 P99 从 72.34 增到 505.87 ms，HTTP P95/P99 从 16.24/151.21 ms 增到 66.15/573.88 ms，事件完成率未提高。 |
| 500 ms 是否更容易堆积 | B1 采到 64 个等待位全部占用，A1 峰值是 37。单对实验、且 B1 有漏发，不能确定预算本身造成了积压。 |
| 发布链路瓶颈在哪里 | 对缺失事件，直接瓶颈在发送前的发布池容量与排队。对尾延迟，还观察到 send 和 Confirm 等待尖峰。 |
| 是否改默认 500 ms | 不建议。保留默认 250 ms 和可配置项。两种预算都未满足零缺失。 |
| 下一步 | 重跑时继续按事件记录，并在相同时间轴补采 JVM 暂停与进程调度、RabbitMQ 连接与信道、Broker 流控和磁盘指标。需要完整到达率对照时，可先单独验证压测机的 VU 余量，再给两组统一相同上限。查清停顿来源后，如果仍要求 HTTP 跳转与统计零缺失同时成立，应评估可靠接收与补偿机制，避免把完整性依赖在继续延长同步等待上。 |

## 运行命令和原始数据

在仓库根目录用 JDK 17 执行。测试进程创建专用 RabbitMQ 虚拟主机，结束后清理。诊断用的 `publish-trace-file` 仅为这些测试进程设置。

```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export PATH="$JAVA_HOME/bin:$PATH"
export PYTHONDONTWRITEBYTECODE=1
VUS=50 python3 docs/run-rabbitmq-queue-ab.py --budget-pairs 1 --port 18089
```

本轮实际数据和分析入口：

```bash
python3 docs/analyze-rabbitmq-publish-timeout.py \
  docs/performance-results/rabbitmq-publish-timeout-ab/20261214-214742
```

- [原始目录](performance-results/rabbitmq-publish-timeout-ab/20261214-214742/) · [运行环境与 JAR SHA](performance-results/rabbitmq-publish-timeout-ab/20261214-214742/environment.json) · [逐轮汇总](performance-results/rabbitmq-publish-timeout-ab/20261214-214742/summary.json)。
- [A1 发布 JSONL](performance-results/rabbitmq-publish-timeout-ab/20261214-214742/01-30rps-r1-A-trace.jsonl) · [B1 发布 JSONL](performance-results/rabbitmq-publish-timeout-ab/20261214-214742/02-30rps-r1-B-trace.jsonl)。
- [A1 k6 原始时序](performance-results/rabbitmq-publish-timeout-ab/20261214-214742/01-30rps-r1-A-k6-points.json.gz) · [B1 k6 原始时序](performance-results/rabbitmq-publish-timeout-ab/20261214-214742/02-30rps-r1-B-k6-points.json.gz)。同目录保留每轮 Prometheus 起止快照、发布池和 RabbitMQ 逐点采样。
- [A1 MySQL 去重核对](performance-results/rabbitmq-publish-timeout-ab/20261214-214742/01-30rps-r1-A-mysql-event-ids.json) · [B1 MySQL 去重核对](performance-results/rabbitmq-publish-timeout-ab/20261214-214742/02-30rps-r1-B-mysql-event-ids.json) · [逐事件分析和失败清单](performance-results/rabbitmq-publish-timeout-ab/20261214-214742/event-analysis.json)。

Maven JDK 17 打包成功。现有发布监控检查通过，新增的受控检查确认已提交并开始的任务可在进入 send 前耗尽预算，JSONL 会保留该事件 ID 和停止阶段。本次 A1、B1 的诊断丢弃记录均为 0。
