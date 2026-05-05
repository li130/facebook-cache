# Facebook-Cache

Facebook 论文"[Scaling Memcache at Facebook](https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala)"中**租约机制（Lease）**的 Java 实现。基于 Redis + 原子 Lua 脚本，在缓存与数据库之间保证最终一致性，内置缓存击穿/穿透/雪崩防护。

## 核心机制

每个缓存键在 Redis 中存储为一个 **Hash**，包含三个字段：

| 字段 | 含义 |
|---|---|
| `value` | 缓存的真实数据 |
| `lockUntil` | 租约到期时间戳（Unix秒），0 表示无锁或被标记删除 |
| `lockOwner` | 持有租约的客户端标识（UUID） |

### 租约工作流程

```
Client A                    Redis                    Client B
  |                          |                         |
  |--- GET_SCRIPT(key, A) -->|                         |
  |<-- {null, 'LOCKED'} -----|                         |
  |                          |<--- GET_SCRIPT(key, B) -|
  |                          |---- {null, 'A'} ------->|
  |                          |                         |
  |  (A 获得锁，去 DB 加载)   |   (B 得知锁被 A 持有)    |
  |                          |                         |
  |--- SET_SCRIPT(key, A) -->|   (B 等待或返回旧值)     |
  |                          |                         |
  |                          |<--- GET_SCRIPT(key, B) -|
  |                          |---- {value, null}------>|
```

1. **首次查询**：Client A 执行 `GET_SCRIPT`，发现 key 不存在，原子性地获得锁（`lockUntil` 设为未来时间，`lockOwner` 设为自己），返回 `{null, 'LOCKED'}`，A 去数据库加载数据
2. **并发查询**：Client B 同时执行 `GET_SCRIPT`，发现锁已被 A 持有（`lockOwner='A'`，`lockUntil` 未过期），返回 `{null, 'A'}`
3. **弱一致性**（默认）：B 进入轮询等待；如果等待期间出现了旧值就返回旧值，A 加载完数据后通过 `SET_SCRIPT` 原子写入并释放锁
4. **强一致性**：B 必须等待直到 A 写入完成，保证返回最新数据

### 删除（tagAsDeleted）

不直接删 key，而是将 `lockUntil` 设为 0，设置一个短暂的 `delay` TTL（默认 10s）。这段时间内，正在进行的读操作可以正常完成，之后 key 自动过期。新来的请求发现缓存不存在，会重新从数据库加载。

## 快速开始

### 依赖

- Java 17+
- Redis（localhost:6379）
- Spring Boot 3.2.2

### 基本使用

```java
RedisClient redisClient = RedisClient.create("redis://127.0.0.1:6379");
RocksCacheOptions options = RocksCacheOptions.defaultOptions();
RocksCacheClient cache = new RocksCacheClient(redisClient, options);

// 单个键获取
String user = cache.fetch(
    "user:1001",
    Duration.ofSeconds(300),
    () -> {
        // 从数据库加载，缓存未命中时才会执行
        return db.queryUser(1001);
    }
);

// 数据库更新后，标记缓存为删除
db.updateUser(1001, newData);
cache.tagAsDeleted("user:1001");

// 带类型的获取（自动 JSON 序列化）
User user = cache.fetch(
    "user:1001",
    Duration.ofSeconds(300),
    () -> db.queryUser(1001),
    User.class
);

// 批量获取
String[] keys = {"order:1", "order:2", "order:3"};
Map<Integer, String> orders = cache.fetchBatch(
    keys,
    Duration.ofSeconds(300),
    indices -> db.queryOrders(indices)
);

// 批量删除
cache.tagAsDeletedBatch(new String[]{"order:1", "order:2"});

// 使用完毕后关闭
cache.close();
redisClient.shutdown();
```

## 配置项

所有配置通过 `RocksCacheOptions.Builder` 设置：

```java
RocksCacheOptions options = RocksCacheOptions.builder()
    .delay(Duration.ofSeconds(10))              // 删除延迟，默认 10s
    .emptyExpire(Duration.ofSeconds(60))         // 空值缓存 TTL，默认 60s
    .lockExpire(Duration.ofSeconds(3))           // 分布式锁 TTL，默认 3s
    .lockSleep(Duration.ofMillis(100))           // 等待锁的轮询间隔，默认 100ms
    .randomExpireAdjustment(0.1)                 // TTL 随机因子，默认 0.1（防雪崩）
    .strongConsistency(true)                     // 开启强一致性，默认 false
    .disableCacheRead(true)                      // 缓存读降级（Redis 宕机时使用）
    .disableCacheDelete(true)                    // 缓存删除降级
    .waitReplicas(1)                             // WAIT 命令副本数，默认 0
    .waitReplicasTimeout(Duration.ofSeconds(3))  // WAIT 超时
    .build();
```

## 两种一致性模式

### 弱一致性（默认）

- 优先返回缓存值，即使它可能稍旧
- 无缓存时，获得锁的客户端同步加载，其他客户端等待后返回旧值（如有）或等待他人加载完成
- 有旧值但锁被自己持有时，**异步刷新**，立即返回旧值，不阻塞当前线程
- 适用场景：对延迟敏感、允许短暂不一致

### 强一致性

```java
RocksCacheOptions options = RocksCacheOptions.builder()
    .strongConsistency(true)
    .build();
```

- 调用 `fetch()` 必定返回最新数据
- 若其他客户端持锁，当前线程**阻塞等待**直到数据更新完毕
- 代价：响应时间可能增加
- 适用场景：对数据一致性要求严格

### 强一致性专用方法

```java
String owner = UUID.randomUUID().toString();
cache.lockForUpdate("key", owner);      // 加锁
db.update(...);                          // 更新数据库
cache.tagAsDeleted("key");              // 标记缓存失效
cache.unlockForUpdate("key", owner);    // 解锁
```

## 缓存防护

三种经典的缓存问题均有内置防护：

| 问题 | 防护手段 |
|---|---|
| **缓存击穿**（热点key失效，大量请求打到DB） | `SingleFlight`（进程内合并）+ 分布式租约（跨进程互斥） |
| **缓存穿透**（查询不存在的数据，每次都穿透到DB） | 空值缓存（`emptyExpire`，默认 60s），过期后可选择删除或保留空值占位 |
| **缓存雪崩**（大量 key 同时过期） | 实际 TTL = `expire - delay - random(0, adjustment * expire)`，每个 key 的过期时间被随机打散 |

## 架构总览

```
src/main/java/com/wuuees/li/
├── FacebookCacheApplication.java   # Spring Boot 入口
├── RocksCacheClient.java           # 核心客户端（638行），所有缓存操作入口
├── RocksCacheOptions.java          # Builder 模式配置
├── exception/
│   └── RocksCacheException.java    # 运行时异常
├── function/
│   ├── DataLoader.java             # 单键数据加载器（@FunctionalInterface）
│   └── BatchDataLoader.java        # 批量数据加载器
├── script/
│   └── LuaScripts.java             # 7个原子 Lua 脚本（GET/SET/DELETE/LOCK/UNLOCK + 批量变体）
├── utils/
│   └── SingleFlight.java           # 进程内重复调用合并（ConcurrentHashMap + CompletableFuture）
└── example/
    └── SimpleExample.java          # 使用示例
```

### 组件关系

```
RocksCacheClient
├── SingleFlight          ← 进程内去重，同一 key 只执行一次
├── RedisCommands         ← Lettuce 同步客户端，执行 Lua 脚本
├── LuaScripts            ← 7 个原子脚本，操作 Hash 的 value/lockUntil/lockOwner
├── RocksCacheOptions     ← 控制一致性模式、TTL 策略、降级开关
└── DataLoader            ← 用户提供的回调，真正从数据库加载数据
```

### Redis 连接

客户端使用 **Lettuce**（`io.lettuce.core.RedisClient`）直连 Redis，不经过 Spring Data Redis Template。项目中虽有 Redisson 依赖，但实际未使用——所有操作均通过 Lettuce + 自定义 Lua 脚本完成。

## 构建与运行

```bash
# 编译 + 测试
./mvnw test

# 运行单个测试
./mvnw test -Dtest=FacebookCacheApplicationTests

# 打包
./mvnw clean package

# 启动应用（需本地 Redis）
./mvnw spring-boot:run
```

## 依赖

| 依赖 | 版本 | 用途 |
|---|---|---|
| Spring Boot Starter Web | 3.2.2 | Web 框架 |
| Spring Boot Starter Data Redis | 3.2.2 | Lettuce 驱动 |
| Redisson Spring Boot Starter | 3.24.3 | 未使用，可移除 |
| Jackson | 内嵌 | JSON 序列化 |
| Lettuce | 内嵌（Spring Data Redis 带入） | Redis 客户端 |
