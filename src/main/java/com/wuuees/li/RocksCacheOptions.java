package com.wuuees.li;

import java.time.Duration;


/**
 * RocksCache 配置选项（Builder 模式）。控制租约时间、一致性模式、缓存降级等行为。
 */

public class RocksCacheOptions {

    /** 标记删除后延迟过期时间（默认 10s） */
    private final Duration delay;
    /** 空值缓存 TTL，防缓存穿透（默认 60s） */
    private final Duration emptyExpire;
    /** 分布式锁过期时间，应设为数据加载时间上限（默认 3s） */
    private final Duration lockExpire;
    /** 等待锁释放的轮询间隔（默认 100ms） */
    private final Duration lockSleep;
    /** WAIT 命令等待的副本数，0 表示不启用（默认 0） */
    private final int waitReplicas;
    /** WAIT 命令超时（默认 3s） */
    private final Duration waitReplicasTimeout;
    /** 过期时间随机调整因子，防缓存雪崩（默认 0.1） */
    private final double randomExpireAdjustment;
    /** 缓存读降级开关，Redis 宕机时设为 true */
    private final boolean disableCacheRead;
    /** 缓存删除降级开关，Redis 宕机时设为 true */
    private final boolean disableCacheDelete;
    /** 强一致性模式开关，启用后性能较差但保证数据一致（默认 false） */
    private final boolean strongConsistency;


    private RocksCacheOptions(Builder builder) {
        this.delay = builder.delay;
        this.emptyExpire = builder.emptyExpire;
        this.lockExpire = builder.lockExpire;
        this.lockSleep = builder.lockSleep;
        this.waitReplicas = builder.waitReplicas;
        this.waitReplicasTimeout = builder.waitReplicasTimeout;
        this.randomExpireAdjustment = builder.randomExpireAdjustment;
        this.disableCacheRead = builder.disableCacheRead;
        this.disableCacheDelete = builder.disableCacheDelete;
        this.strongConsistency = builder.strongConsistency;
    }

    /**
     * Creates a new builder with default options.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Creates default options.
     */
    public static RocksCacheOptions defaultOptions() {
        return new Builder().build();
    }

    // Getters
    public Duration getDelay() { return delay; }
    public Duration getEmptyExpire() { return emptyExpire; }
    public Duration getLockExpire() { return lockExpire; }
    public Duration getLockSleep() { return lockSleep; }
    public int getWaitReplicas() { return waitReplicas; }
    public Duration getWaitReplicasTimeout() { return waitReplicasTimeout; }
    public double getRandomExpireAdjustment() { return randomExpireAdjustment; }
    public boolean isDisableCacheRead() { return disableCacheRead; }
    public boolean isDisableCacheDelete() { return disableCacheDelete; }
    public boolean isStrongConsistency() { return strongConsistency; }


    /**
     * Builder for RocksCacheOptions.
     */
    public static class Builder {
        private Duration delay = Duration.ofSeconds(10);
        private Duration emptyExpire = Duration.ofSeconds(60);
        private Duration lockExpire = Duration.ofSeconds(3);
        private Duration lockSleep = Duration.ofMillis(100);
        private int waitReplicas = 0;
        private Duration waitReplicasTimeout = Duration.ofMillis(3000);
        private double randomExpireAdjustment = 0.1;
        private boolean disableCacheRead = false;
        private boolean disableCacheDelete = false;
        private boolean strongConsistency = false;

        public Builder delay(Duration delay) {
            this.delay = delay;
            return this;
        }

        public Builder emptyExpire(Duration emptyExpire) {
            this.emptyExpire = emptyExpire;
            return this;
        }

        public Builder lockExpire(Duration lockExpire) {
            this.lockExpire = lockExpire;
            return this;
        }

        public Builder lockSleep(Duration lockSleep) {
            this.lockSleep = lockSleep;
            return this;
        }

        public Builder waitReplicas(int waitReplicas) {
            this.waitReplicas = waitReplicas;
            return this;
        }

        public Builder waitReplicasTimeout(Duration waitReplicasTimeout) {
            this.waitReplicasTimeout = waitReplicasTimeout;
            return this;
        }

        public Builder randomExpireAdjustment(double randomExpireAdjustment) {
            this.randomExpireAdjustment = randomExpireAdjustment;
            return this;
        }

        public Builder disableCacheRead(boolean disableCacheRead) {
            this.disableCacheRead = disableCacheRead;
            return this;
        }

        public Builder disableCacheDelete(boolean disableCacheDelete) {
            this.disableCacheDelete = disableCacheDelete;
            return this;
        }

        public Builder strongConsistency(boolean strongConsistency) {
            this.strongConsistency = strongConsistency;
            return this;
        }

        public RocksCacheOptions build() {
            if (delay == null || delay.isZero() || lockExpire == null || lockExpire.isZero()) {
                throw new IllegalArgumentException(
                        "缓存选项错误：Delay 和 LockExpire 不能为 0。请使用 RocksCacheOptions.defaultOptions() 获取默认选项。"
                );
            }
            return new RocksCacheOptions(this);
        }
    }
}
