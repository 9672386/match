package com.exchange.match.core.disruptor;

import com.exchange.match.core.cache.Symbol;
import com.exchange.match.core.matcher.MatchEngineShard;
import com.lmax.disruptor.BusySpinWaitStrategy;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 分片Disruptor
 * 每个分片一个Disruptor，RingBuffer size为2的幂，采用BusySpin/Yield等低延迟WaitStrategy
 */
@Slf4j
public class ShardDisruptor {
    
    private final int shardId;
    private final Disruptor<MatchEvent> disruptor;
    private final RingBuffer<MatchEvent> ringBuffer;
    private final AtomicLong publishedCount;
    private final AtomicLong processedCount;
    
    // 配置参数
    private final int bufferSize;
    private final String shardName;
    
    public ShardDisruptor(int shardId, int bufferSize) {
        this.shardId = shardId;
        this.bufferSize = bufferSize;
        this.shardName = "Shard-" + shardId;
        this.publishedCount = new AtomicLong(0);
        this.processedCount = new AtomicLong(0);
        
        // 创建Disruptor，使用BusySpinWaitStrategy以获得最低延迟
        this.disruptor = new Disruptor(
                () -> new MatchEvent(),
                bufferSize,
                DaemonThreadFactory.INSTANCE, ProducerType.SINGLE,
                new BusySpinWaitStrategy()
        );
        
        // 设置事件处理器（撮合线程）
        this.disruptor.handleEventsWith(new MatchEngineShard(shardId, createDefaultSymbol()));
        
        // 启动Disruptor
        this.ringBuffer = disruptor.start();
        
        log.info("ShardDisruptor {} initialized with buffer size: {}", shardName, bufferSize);
    }
    
    /**
     * 创建默认交易对
     */
    private Symbol createDefaultSymbol() {
        return Symbol.builder()
                .symbolId((long) shardId)
                .symbolName("SYMBOL-" + shardId)
                .baseCurrency("BTC")
                .quoteCurrency("USDT")
                .status(1)
                .build();
    }
    
    /**
     * 发布事件到RingBuffer
     */
    public void publishEvent(MatchEvent event) {
        try {
            long sequence = ringBuffer.next();
            try {
                MatchEvent ringEvent = ringBuffer.get(sequence);
                // 复制事件数据
                copyEvent(event, ringEvent);
            } finally {
                ringBuffer.publish(sequence);
                publishedCount.incrementAndGet();
            }
        } catch (Exception e) {
            log.error("Error publishing event to shard {}: {}", shardId, event, e);
        }
    }
    
    /**
     * 复制事件数据
     */
    private void copyEvent(MatchEvent source, MatchEvent target) {
        target.setEventType(source.getEventType());
        target.setSequence(source.getSequence());
        target.setTimestamp(source.getTimestamp());
        target.setShardId(source.getShardId());
        target.setOrder(source.getOrder());
        target.setTradePrice(source.getTradePrice());
        target.setTradeAmount(source.getTradeAmount());
        target.setMakerOrderId(source.getMakerOrderId());
        target.setTakerOrderId(source.getTakerOrderId());
        target.setRejectReason(source.getRejectReason());
        target.setSnapshotSequence(source.getSnapshotSequence());
        target.setSnapshotData(source.getSnapshotData());
        target.setKafkaTopic(source.getKafkaTopic());
        target.setKafkaKey(source.getKafkaKey());
        target.setKafkaValue(source.getKafkaValue());
        target.setMetadata(source.getMetadata());
    }
    
    /**
     * 获取分片ID
     */
    public int getShardId() {
        return shardId;
    }
    
    /**
     * 获取分片名称
     */
    public String getShardName() {
        return shardName;
    }
    
    /**
     * 获取缓冲区大小
     */
    public int getBufferSize() {
        return bufferSize;
    }
    
    /**
     * 获取已发布事件数量
     */
    public long getPublishedCount() {
        return publishedCount.get();
    }
    
    /**
     * 获取已处理事件数量
     */
    public long getProcessedCount() {
        return processedCount.get();
    }
    
    /**
     * 更新已处理事件数量
     */
    public void incrementProcessedCount() {
        processedCount.incrementAndGet();
    }
    
    /**
     * 关闭Disruptor
     */
    public void shutdown() {
        try {
            disruptor.shutdown();
            log.info("ShardDisruptor {} shutdown", shardName);
        } catch (Exception e) {
            log.error("Error shutting down ShardDisruptor {}", shardName, e);
        }
    }
    
    /**
     * 获取统计信息
     */
    public ShardStats getStats() {
        return ShardStats.builder()
                .shardId(shardId)
                .shardName(shardName)
                .bufferSize(bufferSize)
                .publishedCount(publishedCount.get())
                .processedCount(processedCount.get())
                .build();
    }
    
    /**
     * 分片统计信息
     */
    @lombok.Data
    @lombok.Builder
    public static class ShardStats {
        private int shardId;
        private String shardName;
        private int bufferSize;
        private long publishedCount;
        private long processedCount;
    }
}
