# Shortlink 二次开发

## 项目介绍

这是基于 [nageoffer/shortlink](https://github.com/nageoffer/shortlink) 二次开发的、面向高并发场景的短链接系统，重点改造访问统计消息链路，并建立可重复的性能测试基线。

## 原项目与改造目标

原项目提供短链创建与跳转、管理控制台、访问统计，以及基于 Redis 和 MySQL 的存储能力。本仓库沿用这些业务功能，重点解决访问统计消息的确认、失败恢复和性能可观测性问题；后续将对缓存、线程池、RabbitMQ 消费和 MySQL 路径逐项优化，用相同测试场景比较效果。

## 核心改造内容

| 内容 | 当前状态 |
| --- | --- |
| RabbitMQ 消息链路 | **已实现，默认启用。**访问统计消息经交换机进入队列；发布端等待 RabbitMQ 确认，消费端在处理成功后确认消息，并提供重试、死信和事件去重。发布失败仍会继续跳转，第一版不保证统计事件零丢失。 |
| Redis Stream 回退 | **已实现。**启动时设置 `SHORT_LINK_STATS_TRANSPORT=redis` 即可切换；两种消息路径不会自动互相补发。 |
| 多级缓存 | **已接入。**有效短链的跳转地址使用 Caffeine 一级缓存、Redis 二级缓存，必要时查询 MySQL。 |
| 性能测试与优化 | **已完成 Redis 基线和 Caffeine 本机对照。**覆盖单热点和 100 条短链混合场景。Java 线程池、RabbitMQ 消费能力和 MySQL 优化仍待比较。 |

改造设计与后续事项见 [RabbitMQ 设计文档](docs/shortlink-rabbitmq-design.md) 和 [性能测评计划](docs/performance-test-plan.md)。

## 架构设计

跳转先查 Caffeine，再查 Redis。两级都未命中时检查布隆过滤器和空值缓存，必要时查询 MySQL 并回填缓存。查到有效地址后，应用照常尝试发布访问统计，再返回 `302`。

```mermaid
flowchart LR
    A[用户访问短链] --> L[Caffeine 本地缓存]
    L -->|命中| E[构建访问统计事件]
    L -->|未命中| B[Redis 跳转缓存]
    B -->|命中| E[构建访问统计事件]
    B -->|未命中| C[布隆过滤器 / 空值缓存]
    C -->|可能存在| D[查询 MySQL 并回填 Redis]
    C -->|确定不存在| N[302 到未找到页面]
    D -->|有效短链| E
    D -->|无有效短链| N
    E --> P[发布统计消息，最多等待 250 ms]
    P --> R[302 到原始网址]
```

**统计消息链路（默认 RabbitMQ）**：生产者和消费者代码目前都运行在同一个后端进程中；交换机和队列位于独立的 RabbitMQ 服务中。发布确认表示 RabbitMQ 接收了消息，不表示数据库统计已经完成。

```mermaid
flowchart LR
    H[后端 HTTP 请求线程] --> P[后端统计生产者 / 4 个发布线程]
    P --> X[RabbitMQ 交换机 shortlink.stats.exchange]
    X --> Q[RabbitMQ 主队列 shortlink.stats.queue]
    Q --> C[后端统计消费者 / 并发 2]
    C --> M[(MySQL 统计表)]
    C -->|临时失败| T[重试队列]
    C -->|超过重试次数| F[死信队列]
```

需要切换统计消息传输方式时，见下方「本地部署」。

Caffeine 默认启用，每个实例最多缓存 10,000 条有效跳转地址，写入后最多保留 5 秒，且受 Redis 键的剩余有效期约束。缓存命中直接使用地址。MySQL 回源、改址、分组迁移和回收站操作使用同一条短链的 Redisson 写锁，统计消费者使用同一把锁的读锁。只改分组或展示属性会保留正向缓存。

影响跳转的变更提交后会清理 Redis 与当前实例的本地缓存。Redis 删除默认尝试两次，仍失败时记录错误与指标，并安排一次延迟补偿。接口返回数据库更新结果。补偿队列在进程内，进程退出或补偿仍失败时需要人工处理。多实例各自维护本地缓存，其他实例靠本地条目到期刷新。

| 启动参数 | 用途 |
| --- | --- |
| `--short-link.redirect-cache.local.enabled=false` | 关闭 Caffeine，使用 Redis 基线 |
| `--short-link.redirect-cache.local.maximum-size=10000` | 设置单实例条数上限 |
| `--short-link.redirect-cache.local.ttl-seconds=5` | 设置本地条目的最长有效期 |
| `--short-link.redirect-cache.redis.delete-attempts=2` | 设置提交后同步缓存清理尝试次数 |
| `--short-link.redirect-cache.redis.retry-delay-ms=5000` | 设置后台补偿延迟 |

## 性能测试

下表是接入 Caffeine 前的 Redis 基线初测。JDK 17 聚合服务、MySQL、Redis、RabbitMQ 和 k6 均运行在同一台开发机。测试时临时关闭全局限流与逐条 SQL 日志；每个主要条件运行一次。

- **场景**：重复访问同一条有效短链；或访问 100 条有效短链，其中前 20 条承接 80% 的请求。
- **指标**：目标/实际 RPS、正确的 `302` 与 `Location`、p95/p99 跳转延迟、k6 丢弃迭代数、RabbitMQ 待消费消息与清空时间、MySQL 统计事件增量。
- **脚本**：[单热点 k6](performance/redirect-baseline.js)、[混合 k6](docs/redirect-mixed-baseline.js)、[运行与采样工具](docs/run-redirect-baseline.py)、[100 条测试短链](docs/performance-shortlinks.json)。

| 场景 | 目标 RPS / 时长 | 正确跳转 | p95 / p99（毫秒） | 待消费峰值 | 最终统计落库 |
| --- | --- | ---: | ---: | ---: | ---: |
| 单热点 | 10 / 1 分钟 | 600 / 600 | 15.2 / 31.1 | 0 | 600 |
| 100 条混合 | 10 / 1 分钟 | 601 / 601 | 14.3 / 86.3 | 0 | 601 |
| 单热点 | 20 / 30 秒 | 601 / 601 | 12.8 / 22.0 | 127 | 601 |
| 100 条混合 | 20 / 30 秒 | 600 / 600 | 30.3 / 229.9 | 123 | **591** |

10 RPS 的两种场景在本轮均正确跳转、全部落库且没有待消费积压。20 RPS 两种场景都出现消费积压；混合场景这轮还出现 9 条统计缺失。HTTP 全部正确跳转，因此不能只凭 `302` 成功率判断统计链路健康。初测报告及原始数据位于本机 `docs/performance-results/`；该目录目前被 `.gitignore` 忽略。后续应补齐发布和消费耗时指标，在相同条件下重复测试，再进行优化前后对比。

对比 Caffeine 时，用同一 JAR 分别关闭和开启本地缓存，固定短链数据、请求速率、预热方式和 RabbitMQ 配置。使用 `/actuator/metrics` 下的 `cache.gets`（筛选 `cache:shortlink.redirect.local`）、`shortlink.redirect.redis.lookups`、`shortlink.redirect.mysql.lookups` 和 `shortlink.redirect.lock`，同时比较跳转 p95/p99、RabbitMQ 队列和统计落库数。

实测配置、数据和复现步骤见 [Caffeine 与 Redis 本机对照](docs/caffeine-benchmark-2026-12-13.md)。

## 本地部署

本项目在 macOS 上用聚合模式运行，默认使用 MySQL、Redis 和 RabbitMQ。所有命令都从仓库根目录执行，除非步骤明确要求进入其他目录。需要 JDK 17、Maven、Node.js 和 npm。

### 第一次运行（只做一次）

已经完成某一步的安装或初始化，就跳过该步；不要重复导入 `link-data.sql`。

1. 安装依赖并启动 MySQL：

   ```sh
   brew install mysql@8.0 redis rabbitmq maven openjdk@17 node
   brew services start mysql@8.0
   ```

   全新安装的 Homebrew MySQL，root 初始没有密码。运行 `"$(brew --prefix mysql@8.0)/bin/mysql" -u root`，在 MySQL 提示符中执行 `ALTER USER 'root'@'localhost' IDENTIFIED BY 'root';`，然后执行 `exit`。已有 MySQL 时，确认本地账号密码与配置中的 `root/root` 一致。

2. 创建数据库并导入表结构和示例账号（仅首次初始化数据库时执行）：

   ```sh
   "$(brew --prefix mysql@8.0)/bin/mysql" -u root -p -e "CREATE DATABASE IF NOT EXISTS link CHARACTER SET utf8mb4"
   "$(brew --prefix mysql@8.0)/bin/mysql" -u root -p link < resources/database/link.sql
   "$(brew --prefix mysql@8.0)/bin/mysql" -u root -p link < resources/database/link-data.sql
   ```

3. 编辑 `$(brew --prefix)/etc/redis.conf`，将 `# requirepass foobared` 改为 `requirepass 123456`，然后启动 Redis 和 RabbitMQ：

   ```sh
   brew services start redis
   brew services start rabbitmq
   ```

   如果 Redis 原本已经在运行，并且刚修改了密码配置，额外执行一次 `brew services restart redis` 让配置生效。

4. **打包一次后端**。如果仓库已有 `aggregation/target/shortlink-aggregation.jar`，且后端源码与该 JAR 对应，可以跳过。从旧版 JAR 切换到当前 RabbitMQ 代码时必须重新打包。当前 Lombok 版本需要 JDK 17；仓库的 `mvnw` 缺少配套文件，因此使用系统的 `mvn`：

   ```sh
   export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
   mvn -pl aggregation -am package -DskipTests
   ```

5. 如果要运行前端，安装一次前端依赖：

   ```sh
   cd console-vue
   npm ci
   cd ..
   ```

完成后按下一节启动。**以后只有后端代码或构建配置变化、或者 JAR 不存在时，才重新执行第 4 步的打包命令。**普通的停止、重启、重新打开终端都不用打包。

如果使用的是**旧版已初始化**的 `link` 数据库，首次启用 RabbitMQ 前先检查是否有去重表：

```sh
"$(brew --prefix mysql@8.0)/bin/mysql" -u root -p -N -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='link' AND table_name='t_link_stats_event_dedup'"
```

输出 `0` 才执行一次下面的迁移；输出 `1` 就跳过。首次导入当前 `link.sql` 的数据库已包含此表。

```sh
"$(brew --prefix mysql@8.0)/bin/mysql" -u root -p link < resources/database/migrations/001-link-stats-event-dedup.sql
```

### 以后每次运行

首次切换到多租户版本时，在启动新 JAR 之前先备份数据库、停止旧版管理写入，再执行租户迁移。新库也在导入示例数据后执行一次。迁移只在升级时运行，日常重启可以跳过。

```sh
read -r -s MYSQL_PWD
export MYSQL_PWD
python3 resources/database/migrations/migrate-tenants.py \
  --database link --mysql "$(brew --prefix mysql@8.0)/bin/mysql"
unset MYSQL_PWD
```

首版只启动 `aggregation`，控制台负责创建租户、选择租户和添加成员。详见[多租户方案与验证步骤](docs/shortlink-multi-tenant-refactor-outline-v1.4.md)。

1. 确保 MySQL、Redis 和 RabbitMQ 正在运行。如果已经启动，`brew services start` 会提示 `already started`，可以直接继续：

   ```sh
   brew services start mysql@8.0
   brew services start redis
   brew services start rabbitmq
   ```

2. 在一个终端启动后端（默认使用 RabbitMQ 处理统计消息）。如果以前执行过 `export SHORT_LINK_STATS_TRANSPORT=redis`，先执行 `unset SHORT_LINK_STATS_TRANSPORT`：

   ```sh
   "$(brew --prefix openjdk@17)/bin/java" -jar aggregation/target/shortlink-aggregation.jar --spring.profiles.active=local
   ```

   等待日志出现 `Started AggregationServiceApplication`。后端地址是 `http://127.0.0.1:8003`；可访问 `http://127.0.0.1:8003/actuator/health` 检查状态。保持这个终端运行。

3. 如果要运行前端，在**另一个终端**执行：

   ```sh
   cd console-vue
   npm run dev
   ```

   打开 Vite 输出的地址（通常是 `http://localhost:5173`）。前端将 `/api` 请求代理到后端。示例账号是 `admin`，密码是 `admin123456`。

### 可选：临时改用 Redis Stream 处理统计消息

如果 RabbitMQ 暂时不可用，先停掉正在运行的后端，再用下面的命令启动；恢复 RabbitMQ 时改回上一节的命令。两种模式不需要重新打包。

```sh
SHORT_LINK_STATS_TRANSPORT=redis "$(brew --prefix openjdk@17)/bin/java" -jar aggregation/target/shortlink-aggregation.jar --spring.profiles.active=local
```

本地配置关闭了 Nacos 服务发现。MySQL 使用 `root/root`，Redis 密码为 `123456`，Homebrew RabbitMQ 使用本机默认账号 `guest/guest`；这些是本地开发配置。

### 停止服务与检查端口

先在前端、后端各自的终端按 `Ctrl+C`，再停止本地依赖。

```sh
brew services stop mysql@8.0
brew services stop redis
brew services stop rabbitmq
```

这些服务也可以保持运行，下次无需重新启动。

如果后端提示 `Port 8003 was already in use`，用 `lsof -nP -iTCP:8003 -sTCP:LISTEN` 查看监听进程。已有本项目的后端在运行时，可以直接使用它，或者先停掉旧实例再启动。

如果使用 Docker 运行依赖，可在仓库根目录执行 `docker compose up -d --wait`。首次创建数据库卷时会自动导入 SQL，停止时执行 `docker compose down`。也可以只运行 `docker compose up -d --wait rabbitmq`，继续使用本机的 MySQL 和 Redis。

从 Compose 启动 RabbitMQ 后，在**启动后端的同一终端**设置下列默认开发账号。如果 Compose 使用了自定义账号，则填相同的值。

```sh
export RABBITMQ_USER=shortlink RABBITMQ_PASSWORD=shortlink-local
```

Compose 的管理界面是 `http://127.0.0.1:15672`。`RABBITMQ_HOST` 和 `RABBITMQ_PORT` 可覆盖本地地址 `127.0.0.1:5672`。

### 统计消息切换与恢复

默认使用 RabbitMQ。处理中等待发布确认的预算默认是 250 毫秒，发布异常会记日志并继续跳转。消费失败消息最多进行 3 次显式延迟重试，随后进入 `shortlink.stats.dlq`。人工补发要保留原始 `eventId`。第一版没有 Outbox，发布失败或进程退出时未送出的统计事件可能丢失。

启动命令中设置 `SHORT_LINK_STATS_TRANSPORT=redis` 使用 Redis Stream；不设置时使用 RabbitMQ。切换前先暂停旧路径的流量并核对旧队列里的消息。两条路径不会自动互相补发，Redis 中残留的旧消息也不能直接当作待消费消息重放。


## 原项目致谢

本项目基于 [nageoffer/shortlink 原仓库](https://github.com/nageoffer/shortlink) 二次开发。感谢原项目提供短链业务实现、前端控制台和项目文档；原项目介绍与教程见 [官方文档](https://nageoffer.com/shortlink/) 和 [视频教程](https://nageoffer.com/shortlink/video/)。

本仓库保留原项目的 [Apache License 2.0](LICENSE)，使用和再分发请遵循其中条款。
