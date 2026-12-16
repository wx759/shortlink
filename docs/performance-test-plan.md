# ShortLink 改造前后性能测试计划

## 最终对比，只做两项

用当前聚合 JAR 做两项独立 A/B。每项只变更一个参数，便于说明多级缓存和发布池分别带来了什么变化。每项复用 100 条有效测试短链，沿用前 20 条承担约 80% 请求的混合流量。

| 要回答的问题 | A 组 | B 组 | 固定负载 | 跑几次 |
| --- | --- | --- | --- | --- |
| 多级缓存能减少多少 Redis 地址读取？HTTP 尾延迟变了多少？ | 关闭 Caffeine，使用 Redis 地址缓存 | 开启 Caffeine，TTL 5 秒 | 20 RPS × 2 分钟，每轮约 2,400 次请求 | 三对，按 A→B、B→A、A→B 运行 |
| 有界队列能把统计落库率提高多少？ | 4 发布线程，队列容量 0（`SynchronousQueue`） | 4 发布线程，队列容量 64 | 30 RPS × 10 分钟，每轮约 18,000 次请求 | 先各一轮。需要确认差异是否可重复时，再反转顺序补一对 |

第二项两组都开启 Caffeine，发布总预算同为 **250 ms**。64 是实验组的启动参数，仓库默认容量仍为 0。第一项两组使用相同的发布配置，采用当前默认容量 0 和 250 ms 预算。单热点只用于开跑前冒烟。多级缓存测试的“Redis-only”指关闭本地地址缓存，Redis 仍可在缓存失效时回源 MySQL。

### 每轮怎么跑

1. 使用独立测试数据库和 RabbitMQ 虚拟主机。固定同一份聚合 JAR、样本、Caffeine TTL（开启时）、MySQL / Redis / RabbitMQ 配置，固定地区查询为 `fixed`，关闭业务限流。记录 JAR SHA、配置、k6 目标 RPS、时长和 VU。
2. 每轮用新 JVM 启动，正式短链在 Redis 都有正向地址缓存，开跑前本地缓存中没有这些正式样本。用单独的预热短链做 5 批、每批并发 8 次，检查发布池达到 4 线程且空闲，RabbitMQ 无待处理消息。预热完成后取 Prometheus 和 MySQL 基线。
3. k6 用 `constant-arrival-rate`，先预配 50 VU。检查正确的 `302` 和预期 `Location`，禁止跟随重定向。若有漏发或跳转失败，保留原始结果，再排查并补跑完整对照。仅当到达率一致且跳转正确时比较延迟。
4. 停止发请求后继续运行消费者，等发布线程池和 RabbitMQ 排空后再对账。分别记录实际请求、k6 漏发、正确跳转、最终发布失败、死信、排空时间及最终落库。

### 两项结果各怎么算

| 指标 | 计算方式 |
| --- | --- |
| HTTP P95 / P99 | 每轮记录 k6 原值。缓存三对实验分别取两组各自的 P95、P99 中位数，并保留逐轮结果供核查 |
| P95 / P99 下降比例 | `(A - B) / A × 100%`。负数表示 B 延迟上升 |
| Redis 地址读取 | 取 `shortlink.redirect.redis.lookups` 起止差值。比较每千次请求的读取次数，再用 `(A - B) / A × 100%` 算降幅。同时记录 L1 命中和 MySQL 地址回源 |
| 端到端统计落库率 | 本轮 MySQL 最终新增的唯一统计 `eventId` 数 ÷ 本轮实际 HTTP 请求数。另列正确跳转数和发布端生成的唯一事件数，三者可独立核对 |
| 统计缺失数 | 本轮实际 HTTP 请求数减去确认落库的唯一事件数，按 `eventId` 核对发布失败、调用方超时和重复投递。目标 100%，结果填写实测值 |

Redis 指标只统计**查长链接地址**的读取，UV/UIP 等 Redis 操作另有用途。发布 Confirm、消费者 ACK 和 MySQL 落库分别记录。即使调用方报告超时，消息仍可能落库。需要定位缺失时，两组同时开启事件级诊断，并用相同的诊断配置；缓存对照可保持事件诊断关闭。本轮稳态落库率适用于实测负载，Broker 中断、进程崩溃等故障场景需要单独验证。

最终只汇总两条结果，每条保留 **A 原值 / B 原值 / 差值**：

- 缓存对比：P95、P99、每千请求 Redis 地址读取、MySQL 地址回源。
- 消息对比：实际请求 / 正确跳转、唯一落库 / 缺失、落库率、发布失败、死信和排空时间。

### 现有文件怎么用

| 文件 | 用途 |
| --- | --- |
| [Caffeine 开关实测](caffeine-benchmark-2026-12-13.md) | 复用冷热状态、Caffeine 命中及 Redis 读取的计量口径 |
| [发布池队列 A/B](rabbitmq-publish-queue-ab-test.md) | 复用 0 与 64 队列的参数设置和采集方式 |
| [发布稳定性](rabbitmq-publish-stability-test.md) | 参考 30 RPS × 10 分钟与停发后的排空对账 |
| [发布超时诊断](rabbitmq-publish-timeout-ab-test.md) | 需要追查漏写时，参考如何按 `eventId` 核对 |
| [多租户公开跳转回归](tenant-redirect-regression-2026-12-15.md) | 查版本整体回归结果，保留其独立的实验口径 |

入口脚本集中在 [固定 RPS 混合负载](redirect-mixed-baseline.js)、[RabbitMQ 队列运行器](run-rabbitmq-queue-ab.py)和[事件级对账示例](analyze-rabbitmq-publish-timeout.py)。最终对比从仓库根目录运行 `python3 docs/run-tenant-redirect-regression.py --final-plan`，它会创建隔离环境并采集两项实验的结果。历史 TTL、双冷、缓存保护及发布预算记录保留用于诊断，最终对比直接从本页开始。

## 本轮结果（2026-12-15 至 16 日）

缓存三对、消息一对均已完成。**所有实际 HTTP 请求均返回正确的 302 和 Location，k6 没有漏发。** 两项对照分别只切换 Caffeine 开关或发布队列容量。

| 对照 | A 组实测 | B 组实测 | 差值 |
| --- | --- | --- | --- |
| 多级缓存，20 RPS × 2 分钟 × 三对 | P95/P99 5.48/7.61 ms；每千请求 1000.00 次 Redis 地址读取 | P95/P99 9.92/256.01 ms；每千请求 376.51 次 Redis 地址读取 | Redis 地址读取下降 **62.35%**；P95 增加 **80.92%**，P99 增加 **248.40 ms** |
| 发布队列，30 RPS × 10 分钟 × 一对 | 容量 0，落库 **17,990/18,000（99.9444%）**，缺失 10 | 容量 64，落库 **18,000/18,000（100.0000%）**，缺失 0 | 落库率 **+0.0556 个百分点**；缺失减少 10 条 |

- **缓存对照。** 表里取各组三轮的中位数。三轮合计，Redis 地址读取为 7,202/7,202 → 2,712/7,201，B 组 Caffeine 命中 4,489 次，两组 MySQL 地址回源均为 0。B 组统计落库 7,134/7,201，缺失 67 条，与该组三轮的发布池拒绝总数相同。缓存节省了 Redis 地址读取，这轮端到端尾延迟和落库完整率未改善。缓存轮关闭了逐事件记录，发布异常与每条缺失的归属以有事件记录的队列对照为依据。
- **消息对照。** A / B 的发布池拒绝为 10 / 0，最终发布失败为 14 / 0，调用方超时为 4 / 0，单次 Confirm 超时为 4 / 0。发布失败但最终落库为 4 / 0，重复投递为 4 / 0。A 组 10 条缺失均按 `eventId` 核实为线程池拒绝。两组队列最终清空，采样死信峰值分别为 0 / 0。容量 64 的实验结果适用于这一轮 30 RPS 稳态流量。
- **排空与延迟。** k6 返回后首次采到发布池和 RabbitMQ 空闲为 0.01 / 0.01 秒，观测值受采样刷新影响。队列组 HTTP P95/P99 为 5.96/10.67 → 5.50/8.54 ms。容量 64 组按秒采样的等待队列峰值为 0，单对实验可以报告实测落库率，无法确定最小所需容量。

[两项汇总](performance-results/final-performance-comparison/20261215-234335/comparison.json) · [八轮原始汇总](performance-results/final-performance-comparison/20261215-234335/summary.json) · [A 组事件对账](performance-results/final-performance-comparison/20261215-234335/a-queue-1-event-audit.json) · [B 组事件对账](performance-results/final-performance-comparison/20261215-234335/b-queue-1-event-audit.json)

### 尾延迟定位（2026-12-16）

用临时诊断 JAR 在隔离环境按请求采集查地址、访客去重、发布等待三个阶段，并以同一个 `eventId` 对齐发布线程记录。配置沿用混合流量 20 RPS、4 个发布线程、队列容量 0、250 ms 总预算。诊断结果用于定位耗时，常规性能数字仍以上一节为准。

- **最常拖慢请求的是发布等待。** 实际到达率接近 20 RPS 的第二对中，开启 Caffeine 的最慢 24 条里，18 条耗时最大的一段是发布等待，3 条主要耗在业务方法测量范围外，2 条在查地址，1 条在访客去重。两条以查地址为主的慢请求，耗时主要在 Redis 读取与回填，未测到明显锁等待。关闭组也捕获到 HTTP 约 652 ms 的请求，查地址 0.30 ms，发布阶段约 634 ms，其中一次 Confirm 等待约 292 ms。记录到的发布池拒绝是同一段压力下的结果，单次拒绝本身可以很快返回。
- **一次主机睡眠已确认。** 开启组第一轮在 11:03:29 合盖睡眠，11:07:25 恢复。该轮的实际平均到达率约 6.75 RPS，从缓存开关比较中剔除。该时间窗属于本轮诊断，原性能实验的尾延迟不能据此归因于睡眠。
- **JFR 补测。** 在防空闲睡眠下各测 90 秒，关闭 / 开启组 P99 为 20.54 / 27.01 ms，两组实际请求全部落库。开启组最慢的一条约 126 ms，与约 49 ms 的 GC 暂停重合。另有慢请求没有与 GC 或 JVM 安全点暂停重合。现有记录可以定位真正消耗时间的阶段，尚不能为全部尖峰确定同一个系统原因。

[逐请求计时与发布记录](performance-results/caffeine-tail-diagnostic/20261216-105840/diagnostic-summary.json) · [主机睡眠记录](performance-results/caffeine-tail-diagnostic/20261216-105840/host-sleep-evidence.txt) · [JFR 时间对齐](performance-results/caffeine-tail-jfr/20261216-111511/jfr-correlation.json)

### 固定发布队列容量后的缓存复测（2026-12-16）

使用同一份临时诊断 JAR，在本地独立 Redis、MySQL 测试库和 RabbitMQ 虚拟主机运行。每轮使用 100 条混合短链（约 80% 的请求访问前 20 条）、20 RPS × 60 秒。Redis 地址提前准备好，正式样本的 Caffeine 从空缓存开始，开启组 TTL 为 5 秒。完整跳转用一条独立短链预热并观察到 4 个发布线程，队列容量固定为 64，发布预算 250 ms，关闭业务限流并使用固定地区。仅查地址一对在同一诊断 JAR 中跳过访问统计和发布，在两条后端路径都直接验证跳转地址。所有轮次的 MySQL 地址回源为 0。以下延迟单位均为 ms。

| 实验 | 运行顺序 | HTTP P95 关闭 → 开启 | HTTP P99 关闭 → 开启 | 查地址 P50 关闭 → 开启 | 查地址 P95 关闭 → 开启 | 查地址 P99 关闭 → 开启 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 完整跳转第 1 对 | 开启 → 关闭 | 13.80 → 29.28 | 29.64 → 283.66 | 0.363 → 0.026 | 0.96 → 1.43 | 1.98 → 8.10 |
| 完整跳转第 2 对 | 关闭 → 开启 | 11.93 → 14.18 | 27.78 → 45.96 | 0.346 → 0.020 | 0.90 → 1.10 | 1.72 → 1.78 |
| 仅查地址 | 开启 → 关闭 | 7.09 → 9.78 | 18.15 → 109.56 | 0.879 → 0.061 | 2.32 → 3.22 | 3.95 → 13.54 |

- **Caffeine 命中的请求确实更快。** 开启组每轮 1,200 次请求中 742 次命中，剩余 458 次读 Redis。两轮命中请求的查地址 P95 为 0.054 / 0.040 ms，未命中请求的 P95 为 3.47 / 1.49 ms。未命中时应用以 Lua 同时读取地址和剩余 TTL，随后回填 Caffeine。关闭时直接用 Redis GET。计时涵盖整段路径，无法单独量出 Lua 的影响。
- **完整跳转最慢的请求主要花在其他阶段。** 开启组每轮最慢 12 条合计，9 条的最大耗时段是发布等待，5 条是 Redis 访客去重，10 条在业务方法的计时范围之外。开启第 1 轮有 6 次调用方超时，最终落库 1,199 / 1,200，第 2 轮无超时并全部落库。两个关闭轮次均落库 1,201 / 1,201。四轮均无发布池拒绝。
- **只查地址也能出现 HTTP 尖峰。** 单独的地址对照中，两组各完成 1,201 次请求，各自最慢 13 条里有 11 条主要耗在业务方法计时范围之外。开启组一条约 289 ms 的请求仅用约 13.54 ms 查地址。范围之外的时间由 k6 等待响应的时间与业务方法计时作差，现有数据无法定位这部分等待的具体来源。六轮均通过 302 和正确目标地址校验，k6 无漏发。

[完整跳转逐轮对照](performance-results/caffeine-controlled-retest/20261216-133454/controlled-comparison.json) · [完整跳转快照与汇总](performance-results/caffeine-controlled-retest/20261216-133454/summary.json) · [仅查地址逐轮对照](performance-results/caffeine-address-only-retest/20261216-134228/controlled-comparison.json)

## 历史方案与专项操作参考

首次本机执行及结果见 [2026-12-10 初测报告](performance-results/2026-12-10-initial-baseline.md)。该次初测在 20 RPS 出现 RabbitMQ 消费积压，100 条混合场景还出现统计发布失败；高于 20 RPS 的容量阶梯暂缓。

### 1. 先回答什么问题

本项目的短链跳转不是单纯查缓存：HTTP 请求查 Redis，构造访问统计，等待 RabbitMQ 发布确认（最多约 250 ms），然后返回 302；RabbitMQ 消费者稍后查询地域并写 MySQL。发布失败会记录警告并继续跳转。因此要同时回答两个问题：

1. **用户多久收到正确的 302？** 看请求延迟、成功率和实际吞吐。
2. **统计能否跟上请求？** 看消息积压、消费完成时间、数据库落库数量和失败消息。HTTP 成功不能代替统计成功。

当前 `performance/redirect-smoke.js` 适合功能冒烟；`performance/redirect-baseline.js` 用固定到达速率测基线。两者均不跟随 302 到目标网站。文中的 RPS 是每秒开始的请求数，不是虚拟用户数。

已有 100 条独立测试短链，保存在 [`performance-shortlinks.json`](performance-shortlinks.json)，其中前 20 条标为热点。它们的目标是带不同编号的本机 HTML 页面。压测只检查 302 与 `Location`，不跟随跳转。用 [`run-redirect-baseline.py`](run-redirect-baseline.py) 选择 `hot` 或 `mixed`，分别执行单热点和 100 条短链的混合场景。

**现有全局限流会干扰容量测量。** `short-link.flow-limit.enable=true`，匿名请求共用 `other` 计数键，每秒最多 20 次；过滤器覆盖 `/*`，超过限制时返回的限流响应可能仍是 HTTP 200。10 RPS 可用于当前配置下的初步验证；20 RPS 要留出其他请求的余量；30 RPS 及以上不能直接解释为缓存、线程池或数据库的容量。做 10 → 200 RPS 容量阶梯时，须在独立压测环境用启动参数 `--short-link.flow-limit.enable=false` 关闭这项业务限流，并在所有对比版本保持一致；另保留限流开启的功能测试。当前业务代码无需修改。

### 2. 所有版本共用的测法

| 场景 | 测试数据与负载 | 目的 |
| --- | --- | --- |
| 正确性冒烟 | 每个场景先用少量请求确认 302 和准确的 `Location`；另测不存在、过期、禁用的短链 | 防止错误跳转被算作性能提升 |
| 单条短链热缓存 | 一条有效短链；独立环境关闭业务限流后预热，再按 10、30、50 RPS 各测 2 分钟 | 得到最简单、可重复的跳转基线；现有一条短链即可开始 |
| 容量阶梯 | 在独立环境关闭业务限流后，按 10 → 20 → 50 → 100 → 200 RPS 逐档尝试，每档 2 分钟；接近异常档位时缩小步长重测 | 找到缓存、线程池、MQ、数据库链路的可持续范围和性能拐点；不是前后版本唯一的比较依据 |
| 稳态与积压 | 在不会丢请求的负载下持续 10 分钟；停止后继续观察队列直到清空 | 检查消费者是否长期落后，以及清空积压所需时间 |
| 突发流量 | 从稳态负载短时提升到约 2～3 倍，再恢复；记录实际发出量 | 暴露发布线程池拒绝、延迟尖峰和队列积压 |
| 多短链混合 | 准备约 100～1000 条有效短链；分别做均匀访问和少数热点链接占大部分请求 | 评估缓存容量、命中率、淘汰和数据库回源；目前数据不足，准备好样本再做 |
| 冷缓存 / 回源 | 只清除测试短链的跳转缓存，在相同初始状态下测首次访问；与热缓存分开报告 | 评估 Redis / MySQL 查询路径；不要清空整个 Redis，里面还有布隆过滤器等数据 |

固定档位的前后对比与容量阶梯要分别记录：前者在**同一 RPS**比较优化效果，后者寻找最高可持续负载。10 → 20 → 50 → 100 → 200 RPS 是试探顺序，不要求一定跑到 200。每个有效档位重复 3 次，比较中位结果和波动。第一次正式记录前要先验证负载机本身没有成为瓶颈。

“积压”指 RabbitMQ 主队列中等待处理的 `messages_ready` 随时间增长；`messages_unacknowledged` 是消费者已接收但尚未确认的消息。每档按预定时长完成请求，停发后另计队列清空时间并核对落库数。发现积压时先停止**升到更高档**；只有严重错误或资源危险才提前中止当前档。

容量阶梯出现以下情况就暂停加压、记录该档并定位原因：正确 302 失败或 HTTP 错误超过事先设定的容忍值；p95 / p99 在重复测量中明显跃升或超过事先设定的延迟目标；发布失败 / 线程池拒绝；RabbitMQ 主队列连续增长且停止施压后不能在合理时间清空；死信增长；Java、Redis、RabbitMQ 或 MySQL 资源明显饱和。出现 `dropped_iterations` 也要暂停，但**不能直接判定是服务拐点**：先检查 k6 预分配 VU 和负载机资源，再决定是调整压测端重跑，还是认定服务响应变慢。[k6 对丢失迭代的解释](https://grafana.com/docs/k6/latest/using-k6/scenarios/concepts/dropped-iterations/)。如果 50 RPS 正常、100 RPS 异常，就在两者之间补测，例如 60、75、90 RPS，缩小拐点范围。

### 3. 每轮记录什么

| 来源 | 必记指标 | 用来判断什么 |
| --- | --- | --- |
| k6 | 目标 / 实际 RPS、总请求数、正确 302 比例、p50 / p95 / p99 延迟、错误、`dropped_iterations` | 用户体验及负载是否真的按计划发出 |
| RabbitMQ | 主队列 `messages_ready`、`messages_unacknowledged`、消费者数、入队 / 确认速率；重试队列与死信队列数量；停止施压后的清空时间 | 生产与消费是否平衡、有无失败或长期积压 |
| MySQL | `t_link_stats_event_dedup` 测前 / 测后行数；慢查询、数据库 CPU、连接使用 / 等待、锁等待 | 统计是否落库，查询或写入是否成为瓶颈 |
| Redis | 跳转缓存命中 / 未命中、每秒命令数、延迟、内存与淘汰 | 缓存是否按预期工作、有无回源压力 |
| Java 进程 | CPU、堆、GC 暂停、线程数；发布任务的活跃线程 / 拒绝次数；HTTP 工作线程状态 | 区分应用侧资源瓶颈与缓存 / MQ / DB 瓶颈 |

聚合服务通过 Actuator 暴露 RabbitMQ 发布线程池与发布计时指标，采集方式见第 6 节。缺少的指标记为“待补采集”。`t_link_stats_event_dedup` 行数差只能在没有其他流量、队列已经清空时作为本轮落库数的核对依据。

### 4. 针对每项优化的专项对比

| 优化 | 必测场景 | 重点看什么 | 不能只看什么 |
| --- | --- | --- | --- |
| Caffeine 多级缓存 | 单条热点、多短链均匀 / 热点混合、缓存未命中、过期 / 更新 / 删除、多实例 | L1 命中率、Redis 查询量、数据库回源量、302 的 p95 / p99、堆与 GC；多实例下是否读到旧地址 | 只测一条热点链接会高估 L1 收益；延迟下降但返回旧地址不算成功 |
| Java 线程池 | 稳态和突发；分别记录 HTTP 线程、RabbitMQ 发布池、消费并发 | 活跃线程、排队 / 拒绝、CPU、p99、发布失败；每次只调整一组参数 | 只增大线程数或只看平均延迟。当前发布池为 4 个线程、无等待队列，满时可能拒绝任务 |
| RabbitMQ 消费能力 | 持续负载、突发后清空积压、失败重试与死信、消费者重启恢复 | 入队 / 确认速率、峰值积压、清空时间、事件落库差、重复 / 丢失 | HTTP 302 延迟；消费发生在响应之后。当前消费路径还包含外部地域查询，必须记录其耗时 / 失败或在各轮保持相同条件 |
| MySQL 查询与连接池 | 冷缓存跳转、统计持续写入、统计查询接口；在不同数据量下重复 | 查询计划与耗时、连接池活跃 / 空闲 / 等待、慢查询、锁等待、写入速率和队列积压 | 只用热缓存跳转：它可能几乎不查询 MySQL。连接池指标要先确认 ShardingSphere 下的实际数据源是否可观测 |

专项测试仍保留第 2 节的通用场景，才能比较改动是否使别的环节退化。例如 Caffeine 减少 Redis 查询后，RabbitMQ / MySQL 的统计写入量不应随之悄悄减少。

### 5. 执行顺序与比较规则

1. **现在**：固定当前源码和配置，完成单条短链热缓存的冒烟、固定 RPS、容量阶梯、稳态和突发测试；记录原始 k6 输出及服务指标。这是 Redis + RabbitMQ 基线。现有一条短链足够开始此阶段，但容量结论仅适用于这种单热点场景。
2. **扩展场景**：复用已保存的 100 条短链及目标 URL 映射，为 k6 增加多短链访问分布；以后每个版本复用同一数据集和访问分布。再增加冷缓存场景。
3. **逐项优化**：一次只改变一个因素，例如先上 Caffeine，再调发布池，再调消费并发，再调 MySQL。每次重跑通用场景和对应专项场景；必要时最后再测组合方案。
4. **比较前提**：记录 Git 提交、JAR、JDK / k6 / MySQL / Redis / RabbitMQ 版本、CPU / 内存、进程数、测试 URL 集合、缓存初始状态、流量档位、测试时间和后台任务。前后版本尽量在同一隔离环境测。开发机同时运行 k6 和全部服务的结果只适合做初步趋势判断，容量结论应把负载机与服务分开。
5. **判定结果**：同一 RPS、同一数据集下比较正确率和 p95 / p99；再比较能持续维持且不丢请求、不持续积压的最高档位。任一轮有错误、发布失败、死信增长或队列不能清空，不能仅凭更低的 HTTP 延迟宣称优化成功。

建议每轮保留一行记录：`版本 | 场景 | 目标/实际 RPS | 请求数 | 正确率 | p50/p95/p99 | dropped | 主/重试/死信队列峰值 | 清空秒数 | 落库事件增量 | CPU/GC | 备注`。为避免样本不足导致 p99 不稳定，少量请求只作功能验证，不作为性能结论。

### 6. RabbitMQ 发布链路专项实验

#### 正式测试前预热

1. 启动 MySQL、Redis、RabbitMQ 和聚合后端，确认健康检查通过。正式实验统一使用固定地区模式，避免高德 API 的网络波动。前后对照保持相同设置。未设置环境变量时，应用仍使用高德。

   ```sh
   SHORT_LINK_STATS_LOCALE_MODE=fixed java -jar aggregation/target/shortlink-aggregation.jar \
     --spring.profiles.active=local --short-link.flow-limit.enable=false
   ```

2. 准备一条专用预热短链，和正式测试数据分开。每批至少发起 4 个并发请求。建议用 8 个 k6 VU 短时突发，也可以用下列命令并发启动 8 个请求。把地址替换为实际的预热短链。

   ```sh
   WARMUP_URL='http://127.0.0.1:8003/替换成预热短码'
   for i in 1 2 3 4 5 6 7 8; do
     curl -fsS -o /dev/null "$WARMUP_URL" &
   done
   wait
   ```

3. 查询 `executor.pool.size`，确认 `stats-publisher` 已创建 4 个线程。若未达到 4，重复短时并发，再查询实际值。等待时间无法验证线程是否创建。
4. 停止预热，等 RabbitMQ 主队列、重试队列和死信队列的 `messages_ready` 与 `messages_unacknowledged` 都为 0。若死信队列已有消息，先保存并排查，待独立测试队列清空后再开跑。
5. 等系统稳定，如 `executor.active` 回到空闲、队列保持清空。记录正式开跑前的累计计数、Timer 的 `COUNT` 和 `TOTAL_TIME`，以及 MySQL 统计表行数。正式结果取本轮起止差值。预热请求和落库单独计数。

#### 实验安排

先在预热后以固定 **10 RPS** 跑 3 次，再以固定 **20 RPS** 跑 3 次。同一场景统一时长、短链集合、缓存初始状态、应用配置和预热流程。下面以混合场景、每次 2 分钟为例，每次运行前按上述步骤检查：

```sh
python3 docs/run-redirect-baseline.py mixed 10 --duration 2m
python3 docs/run-redirect-baseline.py mixed 20 --duration 2m
```

每轮各记录两次快照：开始前和停发并清空队列后。运行中另外采样发布线程池和队列，避免只看到结束时的空闲状态。

| 指标 | 用途 |
| --- | --- |
| HTTP p95 / p99、正确的 302 和 Location | 跳转响应时间与正确性 |
| `executor.active`、`executor.pool.size` | 运行中忙碌的发布线程数、实际线程池大小 |
| `executor.completed` | 已结束的发布任务数，含任务内部失败，取增量 |
| `executor.queued`、`executor.queue.remaining` | 当前使用 `SynchronousQueue`，两项通常为 0 |
| `shortlink.stats.publish.rejected` | 线程池拒绝次数，取增量 |
| `shortlink.stats.publish.total`、`shortlink.stats.publish.submit`、`shortlink.stats.publish.executor.wait` | 单次调用总耗时、提交动作耗时、提交到工作线程开始的耗时 |
| `shortlink.stats.publish.send`、`shortlink.stats.publish.confirm.wait` | 每次发送和等待确认的耗时，重试分别计量 |
| RabbitMQ `messages_ready`、`messages_unacknowledged` | 等待消费和已投递但尚未收到消费者 ACK 的消息数 |
| MySQL 最终落库增量 | 在队列清空后核对统计是否完整 |

#### 查询发布指标

以下命令针对本地聚合服务。Actuator 查询时，线程池用 `name:stats-publisher`，业务指标用 `routingKey:shortlink.stats`。另外两个标签值 `shortlink.stats.retry` 和 `shortlink.stats.dead` 用来单独观察转发。

```sh
base='http://127.0.0.1:8003/actuator/metrics'
curl -fsS --get "$base/executor.pool.size" --data-urlencode 'tag=name:stats-publisher'
curl -fsS --get "$base/shortlink.stats.publish.rejected" --data-urlencode 'tag=routingKey:shortlink.stats'
curl -fsS --get "$base/shortlink.stats.publish.confirm.wait" --data-urlencode 'tag=routingKey:shortlink.stats'
```

同样的方式可以替换为表中的任一指标名。发布 Counter 使用 `shortlink.stats.publish.` 前缀，各后缀含义如下：

| 后缀 | 含义 |
| --- | --- |
| `submitted` / `rejected` | 发布任务被接受 / 被线程池拒绝 |
| `attempts` | 工作线程实际开始的发布尝试，含重试 |
| `confirm.ack` / `confirm.nack` | 工作线程实际观察到的 Broker ACK / NACK |
| `confirm.timeout` / `confirm.error` | 单次确认等待超时 / 确认异常（含框架生成的否定确认） |
| `caller.timeout` | 调用方等完整发布任务超时，实际发布结果未知 |
| `success` / `failure` | 发布方法最终成功返回 / 失败结束，每次调用计一次 |

Timer 在 Actuator 中以秒报告累计 `TOTAL_TIME`。用 `ΔTOTAL_TIME / ΔCOUNT` 计算本轮平均；累计 `MAX` 不能直接用前后相减。若需要发布各阶段的 p95 / p99，可在两组运行中都启用相同的 Prometheus Timer 直方图配置，通过 `/actuator/prometheus` 采集。`executor.wait` 与 `submit` 的时间区间可能重叠，发布失败与取消时工作线程也可能尚未结束。因此用各指标的实测值分析，避免把 Timer 简单相加。Broker ACK 确认发布阶段，消费者 ACK 与 MySQL 最终落库需要分别核对。调用方取消发布任务后，RabbitMQ 仍有可能已收到消息。

#### 打包后运行发布自检

仓库当前未配置 JUnit。使用 JDK 17 打包聚合服务后，从仓库根目录运行以下检查。它覆盖发布重试、线程池拒绝、两种超时的计数和固定地区分支，使用模拟的 RabbitMQ 发送结果。

```sh
mvn -pl aggregation -am package
check_libs=$(mktemp -d)
app_jar="$PWD/aggregation/target/shortlink-aggregation.jar"
(cd "$check_libs" && jar xf "$app_jar" BOOT-INF/lib)
java -cp "project/target/test-classes:project/target/classes:$check_libs/BOOT-INF/lib/*" \
  com.nageoffer.shortlink.project.mq.producer.RabbitStatsMonitoringChecks
```

### 参考资料

- [k6 固定到达速率](https://grafana.com/docs/k6/latest/using-k6/scenarios/executors/constant-arrival-rate/)与 [dropped_iterations](https://grafana.com/docs/k6/latest/using-k6/scenarios/concepts/dropped-iterations/)
- [RabbitMQ 监控指标](https://www.rabbitmq.com/docs/monitoring)
- [Spring Boot Actuator 指标](https://docs.spring.io/spring-boot/reference/actuator/metrics.html)
- [MySQL EXPLAIN](https://dev.mysql.com/doc/refman/8.0/en/using-explain.html)
