package com.wuuees.li.function;

import java.util.Map;

/**
 * 批量数据加载器。缓存批量未命中时调用，按索引返回对应数据。
 */
@FunctionalInterface
public interface BatchDataLoader<T> {


    /**
     * @param indices 缓存中缺失的键索引
     * @return 索引到数据的映射，缺失的索引视为 null/空
     */
    Map<Integer, T> load(int[] indices) throws Exception;
}
