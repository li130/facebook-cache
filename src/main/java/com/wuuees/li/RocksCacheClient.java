package com.wuuees.li;


import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.wuuees.li.exception.RocksCacheException;
import com.wuuees.li.function.BatchDataLoader;
import com.wuuees.li.function.DataLoader;
import com.wuuees.li.script.LuaScripts;
import com.wuuees.li.utils.SingleFlight;
import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 基于 Facebook 租约机制的 Redis 缓存客户端，通过分布式锁和原子 Lua 脚本保证缓存与 DB 的最终一致性。
 * 支持弱一致性（默认）和强一致性两种模式，内置缓存击穿/穿透/雪崩防护。
 */
public class RocksCacheClient implements AutoCloseable {


    private static final Logger logger = LoggerFactory.getLogger(RocksCacheClient.class);
    private static final String LOCKED = "LOCKED";

    private final StatefulRedisConnection<String, String> connection;
    private final RedisCommands<String, String> syncCommands;
    private final RocksCacheOptions options;
    private final ObjectMapper objectMapper;
    private final SingleFlight<String> singleFlight;

    /**
     * @param redisClient Redis 客户端
     * @param options     缓存选项
     */
    public RocksCacheClient(RedisClient redisClient, RocksCacheOptions options) {
        this.connection = redisClient.connect();
        this.syncCommands = connection.sync();
        this.options = options;
        this.objectMapper = new ObjectMapper();
        this.singleFlight = new SingleFlight<>();
    }


    /**
     * 获取类型化数据，自动进行 JSON 序列化/反序列化。
     *
     * @param key    缓存键
     * @param expire 过期时间
     * @param loader 数据加载器
     * @param type   目标类型
     * @param <T>    数据类型
     * @return 缓存或加载的数据，未命中返回 null
     */
    public <T> T fetch(String key, Duration expire, DataLoader<T> loader, Class<T> type) {
        try {
            String json = fetch(key, expire, () -> {
                T data = loader.load();
                return data == null ? "" : objectMapper.writeValueAsString(data);
            });

            if (json == null || json.isEmpty()) {
                return null;
            }
            return objectMapper.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new RocksCacheException("键的数据序列化/反序列化失败：" + key, e);
        } catch (Exception e) {
            throw new RocksCacheException("获取键的类型化数据失败：" + key, e);
        }
    }

    /**
     * 将缓存键标记为已删除（延迟过期）。
     */
    public void tagAsDeleted(String key) {
        if (options.isDisableCacheDelete()) {
            return;
        }

        logger.debug("正在将键标记为已删除：{}", key);

        try {
            String[] keys = {key};
            String[] args = {String.valueOf(options.getDelay().getSeconds())};

            evalScript(LuaScripts.DELETE_SCRIPT, keys, args);

            if (options.getWaitReplicas() > 0) {
                Long replicas = syncCommands.waitForReplication(
                        options.getWaitReplicas(),
                        options.getWaitReplicasTimeout().toMillis()
                );
                if (replicas < options.getWaitReplicas()) {
                    throw new RocksCacheException(
                            String.format("等待 %d 个副本失败。实际副本数：%d", options.getWaitReplicas(), replicas)
                    );
                }
            }
        } catch (Exception e) {
            throw new RocksCacheException("将键标记为已删除失败：" + key, e);
        }
    }

    /**
     * 直接读取缓存值，不经过锁/租约逻辑。
     */
    public String rawGet(String key) {
        return syncCommands.hget(key, "value");
    }

    /**
     * 直接设置缓存值，不经过锁/租约逻辑。
     */
    public void rawSet(String key, String value, Duration expire) {
        syncCommands.hset(key, "value", value);
        syncCommands.expire(key, expire.getSeconds());
    }

    /**
     * 锁定缓存键以进行更新（强一致性模式专用）。
     */
    public void lockForUpdate(String key, String owner) {
        String[] keys = {key};
        long lockUntil = System.currentTimeMillis() / 1000 + options.getLockExpire().getSeconds();
        String[] args = {owner, String.valueOf(lockUntil)};

        Object result = evalScript(LuaScripts.LOCK_SCRIPT, keys, args);
        if (!LOCKED.equals(result)) {
            throw new RocksCacheException(String.format("键 %s 已被 %s 锁定", key, result)
            );
        }
    }

    /**
     * 统一的缓存获取入口。通过 {@code singleFlight} 合并对同一 key 的并发请求，
     * 根据配置选择直接穿透（disableCacheRead）、强一致性或弱一致性模式。
     *
     * @param key    缓存键
     * @param expire 缓存过期时间
     * @param loader 数据加载器
     * @return 缓存或加载的数据
     * @throws RocksCacheException 当获取数据失败时抛出
     */
    public String fetch(String key, Duration expire, DataLoader<String> loader) {
        try {
            return singleFlight.execute(key, () -> {
                try {
                    if (options.isDisableCacheRead()) {
                        return loadData(loader);
                    } else if (options.isStrongConsistency()) {
                        return strongFetch(key, expire, loader);
                    } else {
                        return weakFetch(key, expire, loader);
                    }
                } catch (Exception e) {
                    throw new RocksCacheException("获取失败：" + key, e);
                }
            });
        } catch (Exception e) {
            throw new RocksCacheException("获取键的数据失败：" + key, e);
        }
    }

    /**
     * 解锁缓存键（强一致性模式专用）。
     */
    public void unlockForUpdate(String key, String owner) {
        String[] keys = {key};
        String[] args = {owner, String.valueOf(options.getLockExpire().getSeconds())};

        evalScript(LuaScripts.UNLOCK_SCRIPT, keys, args);
    }



    // ========== 批量操作 ==========

    /**
     * 批量获取缓存数据。
     */
    public Map<Integer, String> fetchBatch(String[] keys, Duration expire, BatchDataLoader<String> loader) {
        try {
            if (options.isDisableCacheRead()) {
                return loader.load(allIndices(keys.length));
            } else if (options.isStrongConsistency()) {
                return strongFetchBatch(keys, expire, loader);
            } else {
                return weakFetchBatch(keys, expire, loader);
            }
        } catch (Exception e) {
            throw new RocksCacheException("批量获取数据失败", e);
        }
    }

    /**
     * 批量标记缓存键为已删除。
     */
    public void tagAsDeletedBatch(String[] keys) {
        if (options.isDisableCacheDelete()) {
            return;
        }

        logger.debug("批量删除键：{}", Arrays.toString(keys));

        try {
            String[] args = {String.valueOf(options.getDelay().getSeconds())};
            evalScript(LuaScripts.DELETE_BATCH_SCRIPT, keys, args);

            if (options.getWaitReplicas() > 0) {
                Long replicas = syncCommands.waitForReplication(
                        options.getWaitReplicas(),
                        options.getWaitReplicasTimeout().toMillis()
                );
                if (replicas < options.getWaitReplicas()) {
                    throw new RocksCacheException(
                            String.format("等待 %d 个副本失败。实际副本数：%d",
                                    options.getWaitReplicas(), replicas)
                    );
                }
            }
        } catch (Exception e) {
            throw new RocksCacheException("将键标记为已删除失败", e);
        }
    }


    // ========== 私有方法 ==========

    // 弱一致性：优先返回已有缓存（即使可能稍旧）；若无缓存且锁被他人持有则等待，若获得锁则同步加载
    private String weakFetch(String key, Duration expire, DataLoader<String> loader) {
        logger.debug("Weak fetch for key: {}", key);

        String owner = generateOwner();
        List<Object> result = luaGet(key, owner);

        // 如果被其他锁持有，则等待
        while (result.get(0) == null && !LOCKED.equals(result.get(1))) {
            logger.debug("Key {} locked by other, sleeping {}", key, options.getLockSleep());
            sleep(options.getLockSleep());
            result = luaGet(key, owner);
        }

        String value = (String) result.get(0);
        Object lockStatus = result.get(1);

        if (!LOCKED.equals(lockStatus)) {
            // 正常值，直接返回
            return value;
        }

        if (value == null) {
            // 无旧值，同步获取
            return fetchNew(key, expire, owner, loader);
        }

        // 有旧值，异步获取并返回旧值
        CompletableFuture.runAsync(() -> {
            try {
                fetchNew(key, expire, owner, loader);
            } catch (Exception e) {
                logger.error("Async fetch failed for key: {}", key, e);
            }
        });

        return value;
    }


    // 强一致性：阻塞等待直到获取锁，保证返回最新数据
    private String strongFetch(String key, Duration expire, DataLoader<String> loader) {
        logger.debug("强一致性获取，键：{}", key);

        String owner = generateOwner();
        List<Object> result = luaGet(key, owner);

        // 如果被其他锁持有，则等待
        while (result.get(1) != null && !LOCKED.equals(result.get(1))) {
            logger.debug("被其他锁持有，休眠中 {}", options.getLockSleep());
            sleep(options.getLockSleep());
            result = luaGet(key, owner);
        }

        if (!LOCKED.equals(result.get(1))) {
            // 正常值
            return (String) result.get(0);
        }

        // 获得了锁，获取新数据
        return fetchNew(key, expire, owner, loader);
    }



    // 批量弱一致性：将 key 按 value/lockStatus 分为 toGet/toFetch/toFetchAsync 三类，异步刷新旧值，同步加载缺失值
    private Map<Integer, String> weakFetchBatch(String[] keys, Duration expire, BatchDataLoader<String> loader) throws Exception {
        logger.debug("Weak fetch batch for keys: {}", Arrays.toString(keys));

        Map<Integer, String> result = new HashMap<>();
        String owner = generateOwner();
        List<Integer> toGet = new ArrayList<>();
        List<Integer> toFetch = new ArrayList<>();
        List<Integer> toFetchAsync = new ArrayList<>();

        // 无休眠从 Redis 读取
        List<List<Object>> batchResults = luaGetBatch(keys, owner);
        for (int i = 0; i < batchResults.size(); i++) {
            List<Object> r = batchResults.get(i);
            String value = (String) r.get(0);
            Object lockStatus = r.get(1);

            if (value == null) {
                if (LOCKED.equals(lockStatus)) {
                    toFetch.add(i);
                } else {
                    toGet.add(i);
                }
                continue;
            }

            if (LOCKED.equals(lockStatus)) {
                toFetchAsync.add(i);
            }

            result.put(i, value);
        }

        // 异步获取旧值
        if (!toFetchAsync.isEmpty()) {
            List<Integer> asyncList = new ArrayList<>(toFetchAsync);
            CompletableFuture.runAsync(() -> {
                try {
                    fetchBatchNew(keys, asyncList.stream().mapToInt(i -> i).toArray(), expire, owner, loader);
                } catch (Exception e) {
                    logger.error("Async batch fetch failed", e);
                }
            });
            toFetchAsync.clear();
        }

        // 同步获取锁定的条目
        if (!toFetch.isEmpty()) {
            Map<Integer, String> fetched = fetchBatchNew(keys, toFetch.stream().mapToInt(i -> i).toArray(), expire, owner, loader);
            result.putAll(fetched);
            toFetch.clear();
        }

        // 等待被其他锁持有的条目
        if (!toGet.isEmpty()) {
            for (int idx : toGet) {
                List<Object> r = luaGet(keys[idx], owner);
                while (r.get(0) == null && !LOCKED.equals(r.get(1))) {
                    logger.debug("Batch: key {} locked by other, sleeping", keys[idx]);
                    sleep(options.getLockSleep());
                    r = luaGet(keys[idx], owner);
                }

                if (!LOCKED.equals(r.get(1))) {
                    result.put(idx, (String) r.get(0));
                } else if (r.get(0) == null) {
                    toFetch.add(idx);
                } else {
                    toFetchAsync.add(idx);
                    result.put(idx, (String) r.get(0));
                }
            }
        }

        // 第二次异步获取
        if (!toFetchAsync.isEmpty()) {
            List<Integer> asyncList = new ArrayList<>(toFetchAsync);
            CompletableFuture.runAsync(() -> {
                try {
                    fetchBatchNew(keys, asyncList.stream().mapToInt(i -> i).toArray(), expire, owner, loader);
                } catch (Exception e) {
                    logger.error("Async batch fetch 2 failed", e);
                }
            });
        }

        // 第二次同步获取
        if (!toFetch.isEmpty()) {
            Map<Integer, String> fetched = fetchBatchNew(keys, toFetch.stream().mapToInt(i -> i).toArray(), expire, owner, loader);
            result.putAll(fetched);
        }

        return result;
    }


    // 加载新数据并原子写入 Redis（处理空值占位），异常时释放锁
    private String fetchNew(String key, Duration expire, String owner, DataLoader<String> loader) {
        try {
            String result = loadData(loader);

            Duration actualExpire = expire;
            if (result == null || result.isEmpty()) {
                if (options.getEmptyExpire().isZero()) {
                    // 如果空值过期时间为0，则删除该键
                    syncCommands.del(key);
                    return "";
                }
                actualExpire = options.getEmptyExpire();
            }

            luaSet(key, result != null ? result : "", owner, actualExpire);
            return result;

        } catch (Exception e) {
            unlockForUpdate(key, owner);
            throw new RocksCacheException("Failed to fetch new data for key: " + key, e);
        }
    }


    // 批量加载新数据并原子写入 Redis（处理空值占位与防雪崩过期计算）
    private Map<Integer, String> fetchBatchNew(String[] keys, int[] indices, Duration expire, String owner, BatchDataLoader<String> loader) throws Exception {
        Map<Integer, String> data = loader.load(indices);
        if (data == null) {
            data = new HashMap<>();
        }

        List<String> batchKeys = new ArrayList<>();
        List<String> batchValues = new ArrayList<>();
        List<String> batchExpires = new ArrayList<>();

        for (int idx : indices) {
            String value = data.get(idx);
            Duration actualExpire = calculateExpire(expire);

            if (value == null || value.isEmpty()) {
                if (options.getEmptyExpire().isZero()) {
                    syncCommands.del(keys[idx]);
                    continue;
                }
                actualExpire = options.getEmptyExpire();
                if (value == null) {
                    data.put(idx, "");
                }
            }

            batchKeys.add(keys[idx]);
            batchValues.add(value != null ? value : "");
            batchExpires.add(String.valueOf(actualExpire.getSeconds()));
        }

        if (!batchKeys.isEmpty()) {
            luaSetBatch(batchKeys.toArray(new String[0]), batchValues.toArray(new String[0]),
                    batchExpires.toArray(new String[0]), owner);
        }

        return data;
    }



    // 批量强一致性：阻塞等待所有被他人锁定的 key，保证返回的全是最新数据
    private Map<Integer, String> strongFetchBatch(String[] keys, Duration expire, BatchDataLoader<String> loader) throws Exception {
        logger.debug("强一致性批量获取，键：{}", Arrays.toString(keys));

        Map<Integer, String> result = new HashMap<>();
        String owner = generateOwner();
        List<Integer> toGet = new ArrayList<>();
        List<Integer> toFetch = new ArrayList<>();

        // 无休眠从 Redis 读取
        List<List<Object>> batchResults = luaGetBatch(keys, owner);
        for (int i = 0; i < batchResults.size(); i++) {
            List<Object> r = batchResults.get(i);
            Object lockStatus = r.get(1);

            if (lockStatus == null) {
                // 正常值
                result.put(i, (String) r.get(0));
                continue;
            }

            if (!LOCKED.equals(lockStatus)) {
                // 被其他锁持有
                toGet.add(i);
                continue;
            }

            // 我们获得了锁
            toFetch.add(i);
        }

        // 获取我们锁定的条目
        if (!toFetch.isEmpty()) {
            Map<Integer, String> fetched = fetchBatchNew(keys, toFetch.stream().mapToInt(i -> i).toArray(), expire, owner, loader);
            result.putAll(fetched);
            toFetch.clear();
        }

        // 等待被其他锁持有的条目
        if (!toGet.isEmpty()) {
            for (int idx : toGet) {
                List<Object> r = luaGet(keys[idx], owner);
                while (r.get(1) != null && !LOCKED.equals(r.get(1))) {
                    logger.debug("批量：被其他锁持有，休眠中");
                    sleep(options.getLockSleep());
                    r = luaGet(keys[idx], owner);
                }

                if (!LOCKED.equals(r.get(1))) {
                    result.put(idx, (String) r.get(0));
                } else {
                    toFetch.add(idx);
                }
            }
        }

        // 获取剩余的条目
        if (!toFetch.isEmpty()) {
            Map<Integer, String> fetched = fetchBatchNew(keys, toFetch.stream().mapToInt(i -> i).toArray(), expire, owner, loader);
            result.putAll(fetched);
        }

        return result;
    }

    private Duration calculateExpire(Duration expire) {
        double adjustment = options.getRandomExpireAdjustment();
        long expireSeconds = expire.getSeconds();
        long delaySeconds = options.getDelay().getSeconds();

        // Random adjustment for cache avalanche prevention
        double randomFactor = ThreadLocalRandom.current().nextDouble() * adjustment;
        long adjustedSeconds = expireSeconds - delaySeconds - (long) (randomFactor * expireSeconds);

        return Duration.ofSeconds(Math.max(1, adjustedSeconds));
    }

    private List<List<Object>> luaGetBatch(String[] keys, String owner) {
        long now = System.currentTimeMillis() / 1000;
        long lockUntil = now + options.getLockExpire().getSeconds();

        String[] args = {String.valueOf(now), String.valueOf(lockUntil), owner};

        @SuppressWarnings("unchecked")
        List<Object> rawResult = (List<Object>) evalScript(LuaScripts.GET_BATCH_SCRIPT, keys, args);

        List<List<Object>> result = new ArrayList<>();
        for (Object item : rawResult) {
            @SuppressWarnings("unchecked")
            List<Object> pair = (List<Object>) item;
            result.add(pair);
        }

        logger.debug("Lua get batch result: {}", result);
        return result;
    }


    private void sleep(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RocksCacheException("Sleep interrupted", e);
        }
    }

    private List<Object> luaGet(String key, String owner) {
        long now = System.currentTimeMillis() / 1000;
        long lockUntil = now + options.getLockExpire().getSeconds();

        String[] keys = {key};
        String[] args = {String.valueOf(now), String.valueOf(lockUntil), owner};

        @SuppressWarnings("unchecked")
        List<Object> result = (List<Object>) evalScript(LuaScripts.GET_SCRIPT, keys, args);

        logger.debug("Lua get result for key {}: {}", key, result);
        return result;
    }

    private void luaSet(String key, String value, String owner, Duration expire) {
        Duration adjustedExpire = calculateExpire(expire);

        String[] keys = {key};
        String[] args = {value, owner, String.valueOf(adjustedExpire.getSeconds())};

        evalScript(LuaScripts.SET_SCRIPT, keys, args);
    }

    private String loadData(DataLoader<String> loader) throws Exception {
        return loader.load();
    }

    private String generateOwner() {
        return UUID.randomUUID().toString();
    }

    private void luaSetBatch(String[] keys, String[] values, String[] expires, String owner) {
        List<String> args = new ArrayList<>();
        args.add(owner);
        args.addAll(Arrays.asList(values));
        args.addAll(Arrays.asList(expires));

        evalScript(LuaScripts.SET_BATCH_SCRIPT, keys, args.toArray(new String[0]));
    }

    private Object evalScript(String script, String[] keys, String[] args) {
        try {
            return syncCommands.eval(
                    script,
                    ScriptOutputType.MULTI,
                    keys,
                    args
            );
        } catch (Exception e) {
            logger.error("执行 Lua 脚本失败", e);
            throw new RocksCacheException("执行 Lua 脚本失败", e);
        }
    }

    @Override
    public void close() {
        if (connection != null) {
            connection.close();
        }
    }

    private int[] allIndices(int length) {
        int[] indices = new int[length];
        for (int i = 0; i < length; i++) {
            indices[i] = i;
        }
        return indices;
    }
}
