package com.wuuees.li.script;

/**
 * RocksCache 原子 Lua 脚本集，所有操作通过 Redis Hash 的 lockUntil/lockOwner 字段实现租约机制。
 */
public final class LuaScripts {

    private LuaScripts(){

    }

    /**
     * 删除脚本：通过将lockUntil设置为0并设置过期时间，将密钥标记为已删除。
     * KEYS[1]：缓存密钥
     * ARGV[1]：延迟时间（秒）
     */
    public static final String DELETE_SCRIPT=
            "redis.call('HSET' , KEYS[1] , 'lockUntil' , 0)\n" +
            "redis.call('HDEL' , KEYS[1] , 'lockOwner')\n" +
            "redis.call('EXPIRE', KEYS[1], ARGV[1])";



    /**
     * 获取脚本：检索值并在必要时获取锁。
     *
     * KEYS[1]：缓存密钥
     * ARGV[1]：当前时间戳
     * ARGV[2]：锁定直到时间戳
     * ARGV[3]：锁所有者
     *
     * 返回：{value，lockUntil}或{value，'LOCKED'}
     */
    public static final String GET_SCRIPT=
            "local v = redis.call('HGET', KEYS[1], 'value')\n" +
            "local lu = redis.call('HGET', KEYS[1], 'lockUntil')\n" +
            "if lu ~= false and tonumber(lu) < tonumber(ARGV[1]) or lu == false and v == false then\n" +
            "    redis.call('HSET', KEYS[1], 'lockUntil', ARGV[2])\n" +
            "    redis.call('HSET', KEYS[1], 'lockOwner', ARGV[3])\n" +
            "    return { v, 'LOCKED' }\n" +
            "end\n" +
            "return {v, lu}";


    /**
     * 设置脚本：设置值并释放锁。
     *
     * KEYS[1]：缓存密钥
     * ARGV[1]：要设置的值
     * ARGV[2]：锁所有者
     * ARGV[3]：过期时间（秒）
     */
    public static final String SET_SCRIPT =
            "local o = redis.call('HGET', KEYS[1], 'lockOwner')\n" +
                    "if o ~= ARGV[2] then\n" +
                    "    return\n" +
                    "end\n" +
                    "redis.call('HSET', KEYS[1], 'value', ARGV[1])\n" +
                    "redis.call('HDEL', KEYS[1], 'lockUntil')\n" +
                    "redis.call('HDEL', KEYS[1], 'lockOwner')\n" +
                    "redis.call('EXPIRE', KEYS[1], ARGV[3])";

    /**
     * 锁脚本：在严格强一致性模式下获取锁。
     *
     * KEYS[1]：缓存密钥
     * ARGV[1]：锁所有者
     * ARGV[2]：锁定直到时间戳
     *
     * 返回：如果成功，则返回“LOCKED”，如果失败，则返回当前锁所有者
     */
    public static final String LOCK_SCRIPT =
            "local lu = redis.call('HGET', KEYS[1], 'lockUntil')\n" +
                    "local lo = redis.call('HGET', KEYS[1], 'lockOwner')\n" +
                    "if lu == false or tonumber(lu) < tonumber(ARGV[2]) or lo == ARGV[1] then\n" +
                    "    redis.call('HSET', KEYS[1], 'lockUntil', ARGV[2])\n" +
                    "    redis.call('HSET', KEYS[1], 'lockOwner', ARGV[1])\n" +
                    "    return 'LOCKED'\n" +
                    "end\n" +
                    "return lo";

    /**
     * 解锁脚本：释放锁。
     *
     * KEYS[1]：缓存密钥
     * ARGV[1]：锁所有者
     * ARGV[2]：过期时间（秒）
     */
    public static final String UNLOCK_SCRIPT =
            "local lo = redis.call('HGET', KEYS[1], 'lockOwner')\n" +
                    "if lo == ARGV[1] then\n" +
                    "    redis.call('HSET', KEYS[1], 'lockUntil', 0)\n" +
                    "    redis.call('HDEL', KEYS[1], 'lockOwner')\n" +
                    "    redis.call('EXPIRE', KEYS[1], ARGV[2])\n" +
                    "end";

    /**
     * 批处理获取脚本：检索多个值，并在必要时获取锁。
     *
     * KEYS:缓存键数组
     * ARGV[1]：当前时间戳
     * ARGV[2]：锁定直到时间戳
     * ARGV[3]：锁所有者
     *
     * 返回：{value，lockUntil}或{value，'LOCKED'}的数组
     */
    public static final String GET_BATCH_SCRIPT =
            "local rets = {}\n" +
                    "for i, key in ipairs(KEYS) do\n" +
                    "    local v = redis.call('HGET', key, 'value')\n" +
                    "    local lu = redis.call('HGET', key, 'lockUntil')\n" +
                    "    if lu ~= false and tonumber(lu) < tonumber(ARGV[1]) or lu == false and v == false then\n" +
                    "        redis.call('HSET', key, 'lockUntil', ARGV[2])\n" +
                    "        redis.call('HSET', key, 'lockOwner', ARGV[3])\n" +
                    "        table.insert(rets, { v, 'LOCKED' })\n" +
                    "    else\n" +
                    "        table.insert(rets, {v, lu})\n" +
                    "    end\n" +
                    "end\n" +
                    "return rets";

    /**
     * 批处理设置脚本：设置多个值并释放锁。
     *
     * KEYS:缓存键数组
     * ARGV[1]：锁所有者
     * ARGV[2..n+1]：要设置的值
     * ARGV[n+2..2n+1]：过期时间（秒）
     */
    public static final String SET_BATCH_SCRIPT =
            "local n = #KEYS\n" +
                    "for i, key in ipairs(KEYS) do\n" +
                    "    local o = redis.call('HGET', key, 'lockOwner')\n" +
                    "    if o ~= ARGV[1] then\n" +
                    "        return\n" +
                    "    end\n" +
                    "    redis.call('HSET', key, 'value', ARGV[i+1])\n" +
                    "    redis.call('HDEL', key, 'lockUntil')\n" +
                    "    redis.call('HDEL', key, 'lockOwner')\n" +
                    "    redis.call('EXPIRE', key, ARGV[i+1+n])\n" +
                    "end";

    /**
     * 批量删除脚本：将多个密钥标记为已删除。
     *
     * KEYS:缓存键数组
     * ARGV[1]：延迟时间（秒）
     */
    public static final String DELETE_BATCH_SCRIPT =
            "for i, key in ipairs(KEYS) do\n" +
                    "    redis.call('HSET', key, 'lockUntil', 0)\n" +
                    "    redis.call('HDEL', key, 'lockOwner')\n" +
                    "    redis.call('EXPIRE', key, ARGV[1])\n" +
                    "end";

}
