# HMDP

HMDP 是一个面向本地生活服务场景的点评与优惠券平台。项目提供商户浏览、探店内容、用户关注、优惠券秒杀、附近商户检索等功能，并使用 Redis 与 Kafka 解决缓存、高并发、异步下单、分布式锁、Feed 流与地理位置查询等问题。

## 功能特性

- 手机验证码登录、Redis Token 会话与登录状态续期
- 商户分类、商户详情、按类型分页查询与附近商户检索
- 商户缓存、缓存穿透防护与主动失效
- 探店笔记发布、热门排行、点赞榜单与用户主页
- 用户关注、共同关注与关注动态 Feed 流
- 普通优惠券与秒杀优惠券
- Lua 脚本校验秒杀资格，Kafka 异步处理订单
- Redisson 分布式锁与全局唯一 ID
- Redis Bitmap 用户签到统计
- HyperLogLog UV 统计示例

## 技术栈

| 分类 | 技术 |
| --- | --- |
| 后端框架 | Spring Boot 2.7、Spring MVC |
| 数据访问 | MyBatis-Plus、MySQL |
| 缓存与中间件 | Redis、Redisson、Kafka |
| 工具库 | Hutool、Lombok |
| 构建工具 | Maven |
| 前端 | Vue 2、Element UI、Axios、Nginx |

## 核心设计

```mermaid
flowchart LR
    Client["Web Client"] --> Nginx["Nginx :8080"]
    Nginx --> API["Spring Boot API :8081"]
    API --> MySQL[("MySQL")]
    API --> Redis[("Redis")]
    API --> Kafka["Kafka"]
    Redis --> Cache["Cache / GEO / Bitmap / ZSet"]
    Kafka --> Worker["Voucher Order Consumer"]
    Worker --> MySQL
```

- **缓存查询**：商户详情使用缓存空值防止缓存穿透，商户更新后主动删除缓存。
- **附近商户**：使用 Redis GEO 保存商户坐标并按距离查询。
- **秒杀下单**：Lua 脚本原子校验库存与重复下单，通过 Kafka 发送订单事件并异步落库。消费失败会自动重试，超过重试次数后进入死信主题。
- **社交功能**：使用 Set 计算共同关注，使用 ZSet 实现点赞排行与滚动分页 Feed。
- **用户签到**：使用 Bitmap 保存每日签到状态并统计连续签到天数。

## 项目结构

```text
.
├── hmdp.sql                         # MySQL 初始化脚本
├── pom.xml
├── src/main/java/com/hmdp
│   ├── config                       # MVC、MyBatis、Redisson 配置
│   ├── controller                   # REST API
│   ├── entity                       # 数据模型
│   ├── event                        # Kafka 事件模型
│   ├── interceptor                  # 登录与 Token 续期拦截器
│   ├── mapper                       # MyBatis-Plus Mapper
│   ├── messaging                    # Kafka 生产者与消费者
│   ├── service                      # 业务服务
│   └── utils                        # 缓存、分布式锁、ID 等工具
└── src/main/resources
    ├── application.yaml
    ├── mapper
    ├── seckill.lua                  # 秒杀资格校验
    ├── seckill_rollback.lua         # Kafka 发送失败时回滚 Redis 预扣
    └── unlock.lua                   # 分布式锁释放
```

完整后端位于 `master` 分支，静态前端与 Nginx 资源位于 `init` 分支的 `src/main/resources/nginx-1.18.0`。

## 环境要求

- JDK 11+
- Maven 3.8+
- MySQL 8+
- Redis 5+
- Kafka 3+
- Nginx 1.18+，仅运行前端时需要

## 快速开始

### 1. 克隆仓库

```bash
git clone https://github.com/YEK1NDAR1/hmdp.git
cd hmdp
```

### 2. 初始化 MySQL

创建 `hmdp` 数据库，并导入项目根目录下的 `hmdp.sql`：

```sql
CREATE DATABASE hmdp CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
```

```bash
mysql -u root -p hmdp < hmdp.sql
```

已有数据库升级到 Kafka 版本时，需要增加订单幂等唯一索引：

```sql
ALTER TABLE tb_voucher_order
    ADD UNIQUE INDEX uk_user_voucher (user_id, voucher_id);
```

### 3. 配置连接信息

应用支持通过环境变量覆盖本地连接配置：

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `MYSQL_URL` | `jdbc:mysql://127.0.0.1:3306/hmdp?...` | MySQL JDBC URL |
| `MYSQL_USERNAME` | `root` | MySQL 用户名 |
| `MYSQL_PASSWORD` | 空 | MySQL 密码 |
| `REDIS_HOST` | `127.0.0.1` | Redis 地址 |
| `REDIS_PORT` | `6379` | Redis 端口 |
| `REDIS_PASSWORD` | 空 | Redis 密码 |
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Kafka Broker 地址 |
| `KAFKA_CONSUMER_GROUP` | `hmdp-voucher-order` | 秒杀订单消费者组 |
| `KAFKA_VOUCHER_ORDER_TOPIC` | `hmdp.voucher-order.created` | 秒杀订单主题 |

PowerShell 示例：

```powershell
$env:MYSQL_USERNAME="root"
$env:MYSQL_PASSWORD="your-mysql-password"
$env:REDIS_PASSWORD="your-redis-password"
$env:KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:9092"
```

Bash 示例：

```bash
export MYSQL_USERNAME=root
export MYSQL_PASSWORD=your-mysql-password
export REDIS_PASSWORD=your-redis-password
export KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092
```

### 4. 启动 Kafka

启动一个可通过 `127.0.0.1:9092` 访问的 Kafka Broker。应用启动时会自动创建：

- `hmdp.voucher-order.created`：秒杀订单事件主题
- `hmdp.voucher-order.created.DLT`：消费失败后的死信主题

### 5. 启动后端

```bash
mvn spring-boot:run
```

后端默认监听：

```text
http://127.0.0.1:8081
```

### 6. 启动前端

将 `init` 分支作为独立工作目录检出：

```bash
git worktree add ../hmdp-web init
```

进入 `../hmdp-web/src/main/resources/nginx-1.18.0`，启动 Nginx。前端默认访问地址：

```text
http://127.0.0.1:8080
```

## 主要接口

| 模块 | 接口示例 |
| --- | --- |
| 用户 | `POST /user/code`、`POST /user/login`、`POST /user/sign` |
| 商户 | `GET /shop/{id}`、`GET /shop/of/type`、`PUT /shop` |
| 探店 | `GET /blog/hot`、`POST /blog`、`PUT /blog/like/{id}` |
| 关注 | `PUT /follow/{id}/{isFollow}`、`GET /follow/common/{id}` |
| 优惠券 | `GET /voucher/list/{shopId}`、`POST /voucher/seckill` |
| 秒杀订单 | `POST /voucher-order/seckill/{id}` |

## 构建

```bash
mvn clean package -DskipTests
```

构建产物位于 `target/hmdp-1.0-SNAPSHOT.jar`。
