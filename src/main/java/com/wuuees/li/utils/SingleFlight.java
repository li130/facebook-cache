package com.wuuees.li.utils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * SingleFlight 模式：同一 key 的并发请求合并为一次执行，防缓存击穿。
 */
public class SingleFlight<T> {

    private static final Logger log = LoggerFactory.getLogger(SingleFlight.class);

    private final Map<String, CompletableFuture<T>> calls = new ConcurrentHashMap<>();
    private final Map<String, Lock> locks = new ConcurrentHashMap<>();


    /**
     * 对同一 key 的所有并发请求，仅执行一次 supplier，其余等待共享结果。
     */
    public T execute(String key, Supplier<T> supplier) throws Exception {
        // 快速路径：检查是否已有调用正在进行中
        CompletableFuture<T> existingCall = calls.get(key);
        if (existingCall != null) {
            try {
                return existingCall.get();
            } catch (Exception e) {
                log.debug("等待现有调用失败，键：{}", key, e);
                throw e;
            }
        }

        // 慢路径：获取锁并双重检查
        Lock lock = locks.computeIfAbsent(key, k -> new ReentrantLock());
        lock.lock();
        try {
            existingCall = calls.get(key);
            if (existingCall != null) {
                try {
                    return existingCall.get();
                } catch (Exception e) {
                    log.debug("等待现有调用失败，键：{}", key, e);
                    throw e;
                }
            }

            // 创建新的调用
            CompletableFuture<T> newCall = new CompletableFuture<>();
            calls.put(key, newCall);

            try {
                T result = supplier.get();
                newCall.complete(result);
                return result;
            } catch (Exception e) {
                newCall.completeExceptionally(e);
                throw e;
            }
        } finally {
            lock.unlock();
            calls.remove(key);
            locks.remove(key);
        }
    }

}
