package com.wuuees.li.example;

import com.wuuees.li.RocksCacheClient;
import com.wuuees.li.RocksCacheOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import io.lettuce.core.RedisClient;

import java.time.Duration;

/**
 * 演示 RocksCacheClient 用法的简单示例。
 */
public class SimpleExample {

    private static final Logger logger = LoggerFactory.getLogger(SimpleExample.class);

    public static void main(String[] args) {
        // 连接到 Redis（带密码）
        RedisClient redisClient = RedisClient.create("redis://127.0.0.1:6379");

        // 使用默认选项创建缓存客户端
        RocksCacheOptions options = RocksCacheOptions.defaultOptions();
        RocksCacheClient cacheClient = new RocksCacheClient(redisClient, options);

        try {
            // 示例 1：基本获取
            logger.info("=== 示例 1：基本获取 ===");
            String key1 = "user:1001";
            String result1 = cacheClient.fetch(key1, Duration.ofSeconds(300), () -> {
                logger.info("从数据库加载数据，键：{}", key1);
                simulateDbQuery(100);
                return "User{id=1001, name='Alice'}";
            });
            logger.info("第一次获取结果：{}", result1);

            // 第二次获取应命中缓存
            String result2 = cacheClient.fetch(key1, Duration.ofSeconds(300), () -> {
                logger.info("此调用不应被执行（缓存命中）");
                return "不应看到此信息";
            });
            logger.info("第二次获取结果（来自缓存）：{}", result2);

            // 示例 2：更新和删除缓存
            logger.info("\n=== 示例 2：更新和删除缓存 ===");
            String key2 = "product:2001";
            String product = cacheClient.fetch(key2, Duration.ofSeconds(300), () -> {
                logger.info("从数据库加载产品信息");
                simulateDbQuery(100);
                return "Product{id=2001, name='Laptop', price=5999}";
            });
            logger.info("产品加载完成：{}", product);

            // 模拟数据库更新
            logger.info("正在更新数据库中的产品信息...");
            simulateDbQuery(50);

            // 将缓存标记为已删除
            cacheClient.tagAsDeleted(key2);
            logger.info("缓存已标记为删除");

            // 再次获取（弱一致性：返回旧值 + 异步更新）
            String updatedProduct = cacheClient.fetch(key2, Duration.ofSeconds(300), () -> {
                logger.info("从数据库加载更新后的产品信息");
                simulateDbQuery(100);
                return "Product{id=2001, name='Laptop Pro', price=6999}";
            });
            logger.info("更新后的产品信息：{}", updatedProduct);

            // 等待异步更新完成
            Thread.sleep(300);

            // 再次获取以查看新值
            String finalProduct = cacheClient.fetch(key2, Duration.ofSeconds(300), () -> {
                logger.info("此调用不应被执行");
                return "不应看到此信息";
            });
            logger.info("异步更新后的产品信息：{}", finalProduct);

            // 示例 3：空值缓存（防穿透）
            logger.info("\n=== 示例 3：空值缓存（防穿透）===");
            String key3 = "user:9999";
            String nonExistUser = cacheClient.fetch(key3, Duration.ofSeconds(300), () -> {
                logger.info("从数据库查询不存在的用户");
                simulateDbQuery(100);
                return ""; // 空结果
            });
            logger.info("不存在的用户结果：'{}'", nonExistUser);

            // 第二次查询应命中缓存（不再查询数据库）
            String nonExistUser2 = cacheClient.fetch(key3, Duration.ofSeconds(300), () -> {
                logger.info("此调用不应被执行（空值已缓存）");
                return "不应看到此信息";
            });
            logger.info("第二次查询结果：'{}'", nonExistUser2);

            // 示例 4：批量操作
            logger.info("\n=== 示例 4：批量操作 ===");
            String[] batchKeys = {"order:1", "order:2", "order:3"};
            var batchResult = cacheClient.fetchBatch(batchKeys, Duration.ofSeconds(300), indices -> {
                logger.info("批量加载订单，索引：{}", java.util.Arrays.toString(indices));
                simulateDbQuery(150);
                var data = new java.util.HashMap<Integer, String>();
                for (int idx : indices) {
                    data.put(idx, "Order{id=" + (idx + 1) + ", total=" + (100 * (idx + 1)) + "}");
                }
                return data;
            });
            logger.info("批量获取结果：{}", batchResult);

            logger.info("\n=== 所有示例运行成功！ ===");

        } catch (Exception e) {
            logger.error("发生错误", e);
        } finally {
            cacheClient.close();
            redisClient.shutdown();
        }
    }

    private static void simulateDbQuery(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
