package com.wuuees.li.function;

public interface DataLoader<T> {

    /**
     * 从数据源加载数据，缓存未命中时调用。返回 null 或空字符串表示空值。
     */
    T load() throws Exception;


}
