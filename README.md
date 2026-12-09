[![build status](https://github.com/opengoofy/hippo4j/actions/workflows/ci.yml/badge.svg?event=push)](https://github.com/opengoofy/hippo4j)
[![codecov](https://codecov.io/gh/opengoofy/hippo4j/branch/develop/graph/badge.svg?token=WBUVJN107I)](https://codecov.io/gh/opengoofy/hippo4j)
![maven](https://img.shields.io/maven-central/v/com.alibaba.otter/canal.svg)
[![license](https://img.shields.io/badge/license-Apache--2.0-green.svg)](http://www.apache.org/licenses/LICENSE-2.0)
![](https://img.shields.io/github/contributors/opengoofy/hippo4j)
[![percentage of issues still open](http://isitmaintained.com/badge/open/opengoofy/hippo4j.svg)](http://isitmaintained.com/project/opengoofy/hippo4j "percentage of issues still open")

![GitHub last commit (branch)](https://img.shields.io/github/last-commit/opengoofy/hippo4j/develop?color=orange)

## 简介

![](https://oss.open8gu.com/image-20231115133642504.png)

短链接（Short Link）是指将一个原始的长 URL（Uniform Resource Locator）通过特定的算法或服务转化为一个更短、易于记忆的
URL。短链接通常只包含几个字符，而原始的长 URL 可能会非常长。

短链接的原理非常简单，通过一个原始链接生成个相对短的链接，然后通过访问短链接跳转到原始链接。

> 📢 新项目
>
> [Ragent AI（点击跳转）](https://nageoffer.com/ragent) —— 企业级 Agentic RAG 项目，拿个 offer 社群在 AI 领域的首个开源作品。架构设计、代码实现保持一贯的高标准，适合写进校招/社招简历。毕竟现在哪家公司不关注 AI？

如果更细节一些的话，那就是：

1. **生成唯一标识符**：当用户输入或提交一个长 URL 时，短链接服务会生成一个唯一的标识符或者短码。
2. **将标识符与长 URL 关联**：短链接服务将这个唯一标识符与用户提供的长 URL 关联起来，并将其保存在数据库或者其他持久化存储中。
3. **创建短链接**：将生成的唯一标识符加上短链接服务的域名（例如：http://nurl.ink ）作为前缀，构成一个短链接。
4. **重定向**：当用户访问该短链接时，短链接服务接收到请求后会根据唯一标识符查找关联的长 URL，然后将用户重定向到这个长 URL。
5. **跟踪统计**：一些短链接服务还会提供访问统计和分析功能，记录访问量、来源、地理位置等信息。

短链接经常出现在咱们日常生活中，大家总是能在某些活动节日里收到各种营销短信，里边就会出现短链接。帮助企业在营销活动中，识别用户行为、点击率等关键信息监控。

![](https://oss.open8gu.com/IMG_9858-20231126.jpg)

主要作用包括但不限于以下几个方面：

- **提升用户体验**：用户更容易记忆和分享短链接，增强了用户的体验。
- **节省空间**：短链接相对于长 URL 更短，可以节省字符空间，特别是在一些限制字符数的场合，如微博、短信等。
- **美化**：短链接通常更美观、简洁，不会包含一大串字符。
- **统计和分析**：可以追踪短链接的访问情况，了解用户的行为和喜好。

## 本地开发启动

本项目在 macOS 上可用聚合模式运行。需要 JDK 17、Maven、Node.js、npm、MySQL 8、Redis 和 RabbitMQ。

### 日常启动

如果数据库已经初始化，直接按以下顺序启动。所有命令从项目根目录执行。

1. 启动 MySQL、Redis 和 RabbitMQ。

   ```sh
   brew services start mysql@8.0
   brew services start redis
   brew services start rabbitmq
   ```

   已有 `link` 数据库、且是第一次运行 RabbitMQ 版时，从项目根目录执行一次去重表迁移。首次导入新版 `link.sql` 的数据库已经包含这张表。

   ```sh
   "$(brew --prefix mysql@8.0)/bin/mysql" -h 127.0.0.1 -u root -p link < resources/database/migrations/001-link-stats-event-dedup.sql
   ```

2. 在一个终端启动后端。首次打包、修改后端代码或没有 JAR 时，先执行下方的打包命令。

   ```sh
   "$(brew --prefix openjdk@17)/bin/java" -jar aggregation/target/shortlink-aggregation.jar --spring.profiles.active=local
   ```

   等待日志显示 `Started AggregationServiceApplication`。后端监听 `http://127.0.0.1:8003`，本地生成的短链使用这个地址。

3. 在另一个终端启动前端。

   ```sh
   cd console-vue
   npm run dev
   ```

   打开 Vite 输出的地址（通常是 `http://localhost:5173`）。前端将 `/api` 请求代理到 `8003`。示例账号为 `admin`，密码为 `admin123456`。

### 首次安装和初始化

1. 在 macOS 上安装并启动本地依赖（已有 MySQL 8、Redis 和 Maven 的话可跳过安装）：

   ```sh
   brew install mysql@8.0 redis rabbitmq maven openjdk@17
   brew services start mysql@8.0
   export PATH="$(brew --prefix mysql@8.0)/bin:$PATH"
   ```

   Homebrew 首次安装 MySQL 时，root 默认没有密码。先执行 `mysql -u root`，在 MySQL 提示符内运行 `ALTER USER 'root'@'localhost' IDENTIFIED BY 'root';`，然后 `exit`。如果已有 MySQL 实例，确保本地开发账号和下方配置一致。

   回到仓库根目录，创建数据库并导入表结构和示例账号：

   ```sh
   mysql -u root -p -e "CREATE DATABASE IF NOT EXISTS link CHARACTER SET utf8mb4"
   mysql -u root -p link < resources/database/link.sql
   mysql -u root -p link < resources/database/link-data.sql
   ```

   Redis 需要设置与项目一致的密码。在 `/opt/homebrew/etc/redis.conf` 中将 `# requirepass foobared` 改为 `requirepass 123456`，然后启动：

   ```sh
   brew services start redis
   ```

2. 在项目根目录编译并打包聚合服务。当前的 Lombok 版本需要用 JDK 17 编译。仓库的 `mvnw` 缺少配套文件，使用系统安装的 `mvn`。

   ```sh
   export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
   mvn -pl aggregation -am package -DskipTests
   ```

   本地配置关闭 Nacos 服务发现。MySQL 为 `root/root`，Redis 密码为 `123456`，这些是本机开发配置。

3. 从项目根目录安装前端依赖，之后按「日常启动」运行前后端。

   ```sh
   cd console-vue
   npm ci
   ```

### 停止服务与检查端口

先在前端、后端各自的终端按 `Ctrl+C`，再停止本地依赖。

```sh
brew services stop mysql@8.0
brew services stop redis
brew services stop rabbitmq
```

如果后端提示 `Port 8003 was already in use`，用 `lsof -nP -iTCP:8003 -sTCP:LISTEN` 查看监听进程。已有本项目的后端在运行时，可以直接使用它，或者先停掉旧实例再启动。

如果使用 Docker 运行依赖，可在仓库根目录执行 `docker compose up -d --wait`。首次创建数据库卷时会自动导入 SQL，停止时执行 `docker compose down`。也可以只运行 `docker compose up -d --wait rabbitmq`，继续使用本机的 MySQL 和 Redis。

从 Compose 启动 RabbitMQ 后，在**启动后端的同一终端**设置下列默认开发账号。如果 Compose 使用了自定义账号，则填相同的值。

```sh
export RABBITMQ_USER=shortlink RABBITMQ_PASSWORD=shortlink-local
```

Compose 的管理界面是 `http://127.0.0.1:15672`。`RABBITMQ_HOST` 和 `RABBITMQ_PORT` 可覆盖本地地址 `127.0.0.1:5672`。

### 统计消息切换与恢复

默认使用 RabbitMQ。处理中等待发布确认的预算默认是 250 毫秒，发布异常会记日志并继续跳转。消费失败消息最多进行 3 次显式延迟重试，随后进入 `shortlink.stats.dlq`。人工补发要保留原始 `eventId`。第一版没有 Outbox，发布失败或进程退出时未送出的统计事件可能丢失。

设置 `SHORT_LINK_STATS_TRANSPORT=redis` 并重启可以切回 Redis Stream。切换前先暂停旧路径的流量并核对旧队列里的消息。两条路径不会自动互相补发，Redis 中残留的旧消息也不能直接当作待消费消息重放。

## 官方文档

- 什么是 SaaS 短链接系统：[https://nageoffer.com/shortlink](https://nageoffer.com/shortlink)
- 🔥SaaS 短链接视频教程：[https://nageoffer.com/shortlink/video](https://nageoffer.com/shortlink/video)

---

在线体验地址：[SaaS短链接演示环境](http://shortlink.nageoffer.com)

受限于网络安全规则，短链接跳转的目标网址仅支持 [拿个offer](https://nageoffer.com)、[知乎](https://zhihu.com)、[掘金](https://juejin.cn)、[博客园](https://cnblogs.com) 域名下所属链接。

---

## 技术架构

在系统设计中，采用最新 JDK17 + SpringBoot3&SpringCloud 微服务架构，构建高并发、大数据量下仍然能提供高效可靠的短链接生成服务。

通过学习短链接项目，不仅能了解其运作机制，还能接触最新技术体系带来的新特性，从而拓展技术视野并提升自身技术水平。

![](https://oss.open8gu.com/image-20231026132606180.png)

## 加群沟通

开源不易，右上角点个 Star 鼓励一下吧！

如果大家想要实时关注 SaaS 短链接更新的文章以及分享的干货的话，可以关注我的公众号：`马丁玩编程`。

使用过程中有任何问题，或者对项目有什么建议，添加好友备注：`link`，领取项目学习资料，和 `4000+` 志同道合的朋友交流讨论。

![](https://oss.open8gu.com/martin-tryoffer.png)

## 项目质量怎么样？

短链接项目采用 SaaS 方式开发。"SaaS"代表“软件即服务”（Software as a Service），与传统的软件模型不同，SaaS
不需要用户在本地安装和维护软件，而是通过互联网直接访问在线应用程序。

既然是 SaaS 系统，那势必会带来 N 多个问题。在我看来，问题即项目亮点。一起来看下：

1. **海量并发**：可能会面对大量用户同时访问的情况，尤其在高峰期，这会对系统的性能和响应速度提出很高的要求。
2. **海量存储**：可能需要存储大量的用户数据，包括数据库、缓存等，需要足够的存储空间和高效的存储管理方案。
3. **多租户场景**：通常支持多个租户共享同一套系统，需要保证租户间的数据隔离、安全性和性能。
4. **数据安全性**：需要保证用户数据的安全性和隐私，防止未经授权的访问和数据泄露。
5. **扩展性&可伸缩性**：需要具备良好的扩展性，以应对用户数量和业务规模的增长。

项目实现过程中会充分考虑以上问题，最终实现高可用、可扩展、支持海并发以及存储的 SaaS 短链接系统。另外，会额外交付精美前端控制台页面，学生可用于校招、毕设等场景。

可谓是出门面试，必备好项目！

## 如何学习？

我个人是偏向于通过文档进行学习，在写 12306 铁路购票系统的时候，写了大量的源码、设计以及从零到一的文档。最终呈现给用户的就是，内容接近`130`篇，文字`20万`的 12306 文档库。

但是部分用户在学习过程中，更希望能够通过项目视频学习搭配文档的形式学习。大家都知道，咱们这里只要建议合理都会支持。所以我在开始写 SaaS 短链接项目时，结合大家的建议和想法，最终呈现给大家下面的成果。

视频大概在 80 小节上下，课程总时长在 20-30 小时左右。跟着视频目录看下去，绝对能从零到一复刻出支持海量并发、海量存储的 SaaS 短链接系统。

> 如果要问，那就是项目代码是我从零到一录视频时写的。

短链接视频学习地址：[手摸手视频学习SaaS短链接项目](https://nageoffer.com/shortlink/video/)

![](https://oss.open8gu.com/image-20231122173916783.png)
