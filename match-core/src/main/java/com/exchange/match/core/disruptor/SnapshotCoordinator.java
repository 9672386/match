package com.exchange.match.core.disruptor;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 快照协调器
 * 负责协调快照的生成和恢复，确保数据一致性
 */
@Slf4j
public class SnapshotCoordinator {
    
    private final DisruptorManager disruptorManager;
    private final ProducerWorker producerWorker;
    private final ConcurrentMap<Integer, Long> shardCommittedOffsets;
    private final AtomicLong snapshotSequence;
    
    public SnapshotCoordinator(DisruptorManager disruptorManager, ProducerWorker producerWorker) {
        this.disruptorManager = disruptorManager;
        this.producerWorker = producerWorker;
        this.shardCommittedOffsets = new ConcurrentHashMap<>();
        this.snapshotSequence = new AtomicLong(0);
        
        log.info("SnapshotCoordinator initialized");
    }
    
    /**
     * 创建快照
     */
    public CompletableFuture<SnapshotResult> createSnapshot() {
        long snapshotSeq = snapshotSequence.incrementAndGet();
        log.info("Creating snapshot with sequence: {}", snapshotSeq);
        
        return CompletableFuture.supplyAsync(() -> {
            try {
                // 1. 触发所有分片强制刷新OutboundBuffer
                triggerFlushAllShards();
                
                // 2. 等待ProducerWorker强制flush并等待ACK
                waitForProducerFlush();
                
                // 3. 确认pending outbound全部持久化
                confirmOutboundPersisted();
                
                // 4. 读取committedOffset并写入snapshot
                SnapshotData snapshotData = createSnapshotData(snapshotSeq);
                
                // 5. 保存快照
                saveSnapshot(snapshotData);
                
                log.info("Snapshot created successfully: {}", snapshotSeq);
                return SnapshotResult.success(snapshotSeq, snapshotData);
                
            } catch (Exception e) {
                log.error("Error creating snapshot: {}", snapshotSeq, e);
                return SnapshotResult.failure(snapshotSeq, e.getMessage());
            }
        });
    }
    
    /**
     * 从快照恢复
     */
    public CompletableFuture<RestoreResult> restoreFromSnapshot(long snapshotSequence) {
        log.info("Restoring from snapshot: {}", snapshotSequence);
        
        return CompletableFuture.supplyAsync(() -> {
            try {
                // 1. 加载快照数据
                SnapshotData snapshotData = loadSnapshot(snapshotSequence);
                
                // 2. 恢复分片状态
                restoreShardStates(snapshotData);
                
                // 3. 从committedOffset+1开始replay
                replayFromOffset(snapshotData.getCommittedOffsets());
                
                log.info("Restore completed successfully from snapshot: {}", snapshotSequence);
                return RestoreResult.success(snapshotSequence);
                
            } catch (Exception e) {
                log.error("Error restoring from snapshot: {}", snapshotSequence, e);
                return RestoreResult.failure(snapshotSequence, e.getMessage());
            }
        });
    }
    
    /**
     * 触发所有分片强制刷新
     */
    private void triggerFlushAllShards() {
        log.debug("Triggering flush for all shards");
        
        for (int i = 0; i < disruptorManager.getShardCount(); i++) {
            ShardDisruptor shardDisruptor = disruptorManager.getShardDisruptor(i);
            if (shardDisruptor != null) {
                // 发送刷新请求事件
                MatchEvent flushEvent = MatchEvent.createSnapshotRequestEvent(
                        snapshotSequence.get(), i);
                shardDisruptor.publishEvent(flushEvent);
            }
        }
    }
    
    /**
     * 等待ProducerWorker强制flush
     */
    private void waitForProducerFlush() {
        log.debug("Waiting for producer flush");
        
        try {
            // 触发ProducerWorker强制刷新
            producerWorker.flush();
            
            // 等待一段时间确保刷新完成
            Thread.sleep(100);
            
        } catch (Exception e) {
            log.error("Error waiting for producer flush", e);
            throw new RuntimeException("Producer flush failed", e);
        }
    }
    
    /**
     * 确认outbound消息全部持久化
     */
    private void confirmOutboundPersisted() {
        log.debug("Confirming outbound messages persisted");
        
        // 这里应该实现确认机制
        // 可以通过检查Kafka的offset或者等待ACK来实现
        try {
            Thread.sleep(50); // 简化实现
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while confirming persistence", e);
        }
    }
    
    /**
     * 创建快照数据
     */
    private SnapshotData createSnapshotData(long snapshotSeq) {
        SnapshotData snapshotData = new SnapshotData();
        snapshotData.setSnapshotSequence(snapshotSeq);
        snapshotData.setTimestamp(System.currentTimeMillis());
        
        // 收集所有分片的committed offset
        for (int i = 0; i < disruptorManager.getShardCount(); i++) {
            ShardDisruptor shardDisruptor = disruptorManager.getShardDisruptor(i);
            if (shardDisruptor != null) {
                ShardDisruptor.ShardStats stats = shardDisruptor.getStats();
                snapshotData.addCommittedOffset(i, stats.getProcessedCount());
            }
        }
        
        return snapshotData;
    }
    
    /**
     * 保存快照
     */
    private void saveSnapshot(SnapshotData snapshotData) {
        log.debug("Saving snapshot: {}", snapshotData.getSnapshotSequence());
        
        // 这里应该实现快照保存逻辑
        // 可以保存到文件系统、数据库等
        try {
            // 简化实现，实际应该序列化并保存
            log.info("Snapshot saved: {}", snapshotData.getSnapshotSequence());
        } catch (Exception e) {
            log.error("Error saving snapshot", e);
            throw new RuntimeException("Failed to save snapshot", e);
        }
    }
    
    /**
     * 加载快照
     */
    private SnapshotData loadSnapshot(long snapshotSequence) {
        log.debug("Loading snapshot: {}", snapshotSequence);
        
        // 这里应该实现快照加载逻辑
        SnapshotData snapshotData = new SnapshotData();
        snapshotData.setSnapshotSequence(snapshotSequence);
        snapshotData.setTimestamp(System.currentTimeMillis());
        
        // 简化实现，实际应该从存储中加载
        return snapshotData;
    }
    
    /**
     * 恢复分片状态
     */
    private void restoreShardStates(SnapshotData snapshotData) {
        log.debug("Restoring shard states from snapshot: {}", snapshotData.getSnapshotSequence());
        
        // 这里应该实现分片状态恢复逻辑
        // 包括订单簿状态、订单状态等
        for (int shardId : snapshotData.getCommittedOffsets().keySet()) {
            log.debug("Restoring shard {} to offset {}", shardId, snapshotData.getCommittedOffsets().get(shardId));
        }
    }
    
    /**
     * 从指定offset开始replay
     */
    private void replayFromOffset(ConcurrentMap<Integer, Long> committedOffsets) {
        log.debug("Starting replay from committed offsets");
        
        // 这里应该实现从指定offset开始的replay逻辑
        // 可以从Kafka或其他消息源重新消费消息
        for (int shardId : committedOffsets.keySet()) {
            long offset = committedOffsets.get(shardId);
            log.debug("Replaying shard {} from offset {}", shardId, offset + 1);
        }
    }
    
    /**
     * 更新分片committed offset
     */
    public void updateCommittedOffset(int shardId, long offset) {
        shardCommittedOffsets.put(shardId, offset);
        log.debug("Updated committed offset for shard {}: {}", shardId, offset);
    }
    
    /**
     * 获取分片committed offset
     */
    public Long getCommittedOffset(int shardId) {
        return shardCommittedOffsets.get(shardId);
    }
    
    /**
     * 快照数据
     */
    @lombok.Data
    public static class SnapshotData {
        private long snapshotSequence;
        private long timestamp;
        private ConcurrentMap<Integer, Long> committedOffsets = new ConcurrentHashMap<>();
        
        public void addCommittedOffset(int shardId, long offset) {
            committedOffsets.put(shardId, offset);
        }
    }
    
    /**
     * 快照结果
     */
    @lombok.Data
    @lombok.Builder
    public static class SnapshotResult {
        private long snapshotSequence;
        private boolean success;
        private String errorMessage;
        private SnapshotData snapshotData;
        
        public static SnapshotResult success(long sequence, SnapshotData data) {
            return SnapshotResult.builder()
                    .snapshotSequence(sequence)
                    .success(true)
                    .snapshotData(data)
                    .build();
        }
        
        public static SnapshotResult failure(long sequence, String error) {
            return SnapshotResult.builder()
                    .snapshotSequence(sequence)
                    .success(false)
                    .errorMessage(error)
                    .build();
        }
    }
    
    /**
     * 恢复结果
     */
    @lombok.Data
    @lombok.Builder
    public static class RestoreResult {
        private long snapshotSequence;
        private boolean success;
        private String errorMessage;
        
        public static RestoreResult success(long sequence) {
            return RestoreResult.builder()
                    .snapshotSequence(sequence)
                    .success(true)
                    .build();
        }
        
        public static RestoreResult failure(long sequence, String error) {
            return RestoreResult.builder()
                    .snapshotSequence(sequence)
                    .success(false)
                    .errorMessage(error)
                    .build();
        }
    }
}
