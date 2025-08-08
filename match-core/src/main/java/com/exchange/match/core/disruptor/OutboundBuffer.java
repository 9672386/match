package com.exchange.match.core.disruptor;

import com.lmax.disruptor.BusySpinWaitStrategy;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.util.DaemonThreadFactory;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 出站缓冲区
 * 使用Disruptor RingBuffer实现高性能的出站事件处理
 */
@Slf4j
public class OutboundBuffer {
    
    private final int shardId;
    private final Disruptor<OutboundEvent> disruptor;
    private final RingBuffer<OutboundEvent> ringBuffer;
    private final AtomicLong addedCount;
    private final AtomicLong sentCount;
    private final AtomicLong droppedCount;
    
    // 配置参数
    private final int bufferSize;
    private final String bufferName;
    
    public OutboundBuffer(int shardId) {
        this.shardId = shardId;
        this.bufferSize = 1024; // 2的幂
        this.bufferName = "OutboundBuffer-" + shardId;
        this.addedCount = new AtomicLong(0);
        this.sentCount = new AtomicLong(0);
        this.droppedCount = new AtomicLong(0);
        
        // 创建Disruptor，使用BusySpinWaitStrategy以获得最低延迟
        this.disruptor = new Disruptor<OutboundEvent>(
                OutboundEvent::new,
                bufferSize,
                DaemonThreadFactory.INSTANCE, ProducerType.SINGLE,
                new BusySpinWaitStrategy()
        );
        
        // 设置事件处理器（消费者线程）
        this.disruptor.handleEventsWith(new OutboundEventHandler());
        
        // 启动Disruptor
        this.ringBuffer = disruptor.start();
        
        log.info("OutboundBuffer {} initialized with buffer size: {}", bufferName, bufferSize);
    }
    
    /**
     * 添加事件到缓冲区
     */
    public boolean addEvent(OutboundEvent event) {
        try {
            long sequence = ringBuffer.next();
            try {
                OutboundEvent ringEvent = ringBuffer.get(sequence);
                // 复制事件数据
                copyEvent(event, ringEvent);
            } finally {
                ringBuffer.publish(sequence);
                addedCount.incrementAndGet();
            }
            return true;
        } catch (Exception e) {
            log.error("Error adding event to buffer", e);
            droppedCount.incrementAndGet();
            return false;
        }
    }
    
    /**
     * 复制事件数据
     */
    private void copyEvent(OutboundEvent source, OutboundEvent target) {
        target.setEventType(source.getEventType());
        target.setSequence(source.getSequence());
        target.setTimestamp(source.getTimestamp());
        target.setShardId(source.getShardId());
        target.setOrderId(source.getOrderId());
        target.setUserId(source.getUserId());
        target.setSymbolId(source.getSymbolId());
        target.setPrice(source.getPrice());
        target.setAmount(source.getAmount());
        target.setTradePrice(source.getTradePrice());
        target.setTradeAmount(source.getTradeAmount());
        target.setMakerOrderId(source.getMakerOrderId());
        target.setTakerOrderId(source.getTakerOrderId());
        target.setOrderStatus(source.getOrderStatus());
        target.setRejectReason(source.getRejectReason());
        target.setKafkaTopic(source.getKafkaTopic());
        target.setKafkaKey(source.getKafkaKey());
        target.setKafkaValue(source.getKafkaValue());
        target.setMetadata(source.getMetadata());
    }
    
    /**
     * 强制刷新缓冲区
     */
    public void flush() {
        try {
            // Disruptor会自动处理事件，这里只需要等待处理完成
            log.debug("Flushing outbound buffer for shard {}", shardId);
        } catch (Exception e) {
            log.error("Error flushing buffer", e);
        }
    }
    
    /**
     * 获取缓冲区大小
     */
    public int size() {
        return (int) (ringBuffer.getBufferSize() - ringBuffer.remainingCapacity());
    }
    
    /**
     * 检查缓冲区是否为空
     */
    public boolean isEmpty() {
        return ringBuffer.remainingCapacity() == ringBuffer.getBufferSize();
    }
    
    /**
     * 检查缓冲区是否已满
     */
    public boolean isFull() {
        return ringBuffer.remainingCapacity() == 0;
    }
    
    /**
     * 获取分片ID
     */
    public int getShardId() {
        return shardId;
    }
    
    /**
     * 获取缓冲区名称
     */
    public String getBufferName() {
        return bufferName;
    }
    
    /**
     * 关闭缓冲区
     */
    public void shutdown() {
        try {
            disruptor.shutdown();
            log.info("OutboundBuffer {} shutdown", bufferName);
        } catch (Exception e) {
            log.error("Error shutting down OutboundBuffer {}", bufferName, e);
        }
    }
    
    /**
     * 获取统计信息
     */
    public BufferStats getStats() {
        return BufferStats.builder()
                .shardId(shardId)
                .bufferName(bufferName)
                .bufferSize(bufferSize)
                .currentSize(size())
                .addedCount(addedCount.get())
                .sentCount(sentCount.get())
                .droppedCount(droppedCount.get())
                .build();
    }
    
    /**
     * 更新已发送事件数量
     */
    public void incrementSentCount() {
        sentCount.incrementAndGet();
    }
    
    /**
     * 出站事件处理器
     */
    private class OutboundEventHandler implements com.lmax.disruptor.EventHandler<OutboundEvent> {
        @Override
        public void onEvent(OutboundEvent event, long sequence, boolean endOfBatch) throws Exception {
            try {
                // 这里应该将事件发送到Kafka
                // 简化实现，实际应该通过ProducerWorker发送
                log.debug("Processing outbound event: {}", event.getEventType());
                incrementSentCount();
                
                // 这里可以添加实际的Kafka发送逻辑
                // 或者通过回调机制传递给ProducerWorker
                
            } catch (Exception e) {
                log.error("Error processing outbound event", e);
            }
        }
    }
    
    /**
     * 缓冲区统计信息
     */
    @lombok.Data
    @lombok.Builder
    public static class BufferStats {
        private int shardId;
        private String bufferName;
        private int bufferSize;
        private int currentSize;
        private long addedCount;
        private long sentCount;
        private long droppedCount;
    }
}
