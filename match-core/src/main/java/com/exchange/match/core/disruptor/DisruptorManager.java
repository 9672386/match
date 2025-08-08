package com.exchange.match.core.disruptor;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Disruptor管理器
 * 负责管理所有分片Disruptor，提供分片路由功能
 */
@Slf4j
public class DisruptorManager {
    
    private final int shardCount;
    private final ConcurrentMap<Integer, ShardDisruptor> shardDisruptors;
    private final AtomicInteger activeShardCount;
    
    public DisruptorManager(int shardCount) {
        this.shardCount = shardCount;
        this.shardDisruptors = new ConcurrentHashMap<>();
        this.activeShardCount = new AtomicInteger(0);
        
        initializeShards();
        log.info("DisruptorManager initialized with {} shards", shardCount);
    }
    
    /**
     * 初始化所有分片
     */
    private void initializeShards() {
        for (int i = 0; i < shardCount; i++) {
            try {
                ShardDisruptor shardDisruptor = new ShardDisruptor(i, calculateBufferSize());
                shardDisruptors.put(i, shardDisruptor);
                activeShardCount.incrementAndGet();
                log.info("Shard {} initialized", i);
            } catch (Exception e) {
                log.error("Failed to initialize shard {}", i, e);
            }
        }
    }
    
    /**
     * 计算缓冲区大小（2的幂）
     */
    private int calculateBufferSize() {
        // 默认使用1024，可以根据需要调整
        return 1024;
    }
    
    /**
     * 获取指定分片的Disruptor
     */
    public ShardDisruptor getShardDisruptor(int shardId) {
        return shardDisruptors.get(shardId);
    }
    
    /**
     * 发布事件到指定分片
     */
    public void publishEvent(MatchEvent event) {
        int shardId = event.getShardId();
        ShardDisruptor shardDisruptor = getShardDisruptor(shardId);
        
        if (shardDisruptor != null) {
            shardDisruptor.publishEvent(event);
        } else {
            log.error("ShardDisruptor not found for shardId: {}", shardId);
        }
    }
    
    /**
     * 获取分片数量
     */
    public int getShardCount() {
        return shardCount;
    }
    
    /**
     * 获取活跃分片数量
     */
    public int getActiveShardCount() {
        return activeShardCount.get();
    }
    
    /**
     * 关闭所有分片
     */
    public void shutdown() {
        log.info("Shutting down DisruptorManager...");
        
        for (ShardDisruptor shardDisruptor : shardDisruptors.values()) {
            try {
                shardDisruptor.shutdown();
            } catch (Exception e) {
                log.error("Error shutting down shard: {}", shardDisruptor.getShardId(), e);
            }
        }
        
        shardDisruptors.clear();
        activeShardCount.set(0);
        
        log.info("DisruptorManager shutdown completed");
    }
    
    /**
     * 获取统计信息
     */
    public ManagerStats getStats() {
        long totalPublished = 0;
        long totalProcessed = 0;
        
        for (ShardDisruptor shardDisruptor : shardDisruptors.values()) {
            ShardDisruptor.ShardStats stats = shardDisruptor.getStats();
            totalPublished += stats.getPublishedCount();
            totalProcessed += stats.getProcessedCount();
        }
        
        return ManagerStats.builder()
                .shardCount(shardCount)
                .activeShardCount(activeShardCount.get())
                .totalPublishedCount(totalPublished)
                .totalProcessedCount(totalProcessed)
                .build();
    }
    
    /**
     * 管理器统计信息
     */
    @lombok.Data
    @lombok.Builder
    public static class ManagerStats {
        private int shardCount;
        private int activeShardCount;
        private long totalPublishedCount;
        private long totalProcessedCount;
    }
}
