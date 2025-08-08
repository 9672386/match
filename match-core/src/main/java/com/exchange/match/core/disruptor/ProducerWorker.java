package com.exchange.match.core.disruptor;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 生产者工作线程
 * 处理OutboundBuffer中的事件并向Kafka发送，控制batch window与batch size
 */
@Slf4j
public class ProducerWorker implements Runnable {
    
    private final int workerId;
    private final KafkaProducer<String, byte[]> producer;
    private final List<OutboundBuffer> outboundBuffers;
    private final AtomicBoolean running;
    private final AtomicLong sentCount;
    private final AtomicLong errorCount;
    
    // 配置参数
    private final int batchSize;
    private final long batchWindowMs;
    private final String defaultTopic;
    
    public ProducerWorker(int workerId, 
                        KafkaProducer<String, byte[]> producer,
                        List<OutboundBuffer> outboundBuffers,
                        int batchSize,
                        long batchWindowMs,
                        String defaultTopic) {
        this.workerId = workerId;
        this.producer = producer;
        this.outboundBuffers = outboundBuffers;
        this.batchSize = batchSize;
        this.batchWindowMs = batchWindowMs;
        this.defaultTopic = defaultTopic;
        this.running = new AtomicBoolean(true);
        this.sentCount = new AtomicLong(0);
        this.errorCount = new AtomicLong(0);
        
        log.info("ProducerWorker {} initialized with batchSize: {}, batchWindowMs: {}", 
                workerId, batchSize, batchWindowMs);
    }
    
    @Override
    public void run() {
        log.info("ProducerWorker {} started", workerId);
        
        try {
            while (running.get()) {
                try {
                    // 由于OutboundBuffer现在使用Disruptor自动处理事件
                    // ProducerWorker主要负责监控和统计，实际的事件处理由Disruptor自动完成
                    monitorOutboundBuffers();
                    
                    // 短暂休眠，避免空转
                    Thread.sleep(10);
                    
                } catch (Exception e) {
                    log.error("Error in ProducerWorker {}", workerId, e);
                    errorCount.incrementAndGet();
                }
            }
        } finally {
            log.info("ProducerWorker {} stopped. Sent {} messages, {} errors", 
                    workerId, sentCount.get(), errorCount.get());
        }
    }
    
    /**
     * 监控OutboundBuffer状态
     */
    private void monitorOutboundBuffers() {
        try {
            int totalEvents = 0;
            int totalErrors = 0;
            
            for (OutboundBuffer buffer : outboundBuffers) {
                OutboundBuffer.BufferStats stats = buffer.getStats();
                totalEvents += stats.getSentCount();
                totalErrors += stats.getDroppedCount();
                
                // 记录缓冲区状态
                if (stats.getCurrentSize() > 0) {
                    log.debug("Buffer {} has {} events pending", 
                            stats.getBufferName(), stats.getCurrentSize());
                }
            }
            
            // 更新统计信息
            sentCount.set(totalEvents);
            errorCount.set(totalErrors);
            
        } catch (Exception e) {
            log.error("Error monitoring outbound buffers", e);
        }
    }
    
    /**
     * 发送单个事件到Kafka（用于手动发送）
     */
    public CompletableFuture<RecordMetadata> sendEvent(OutboundEvent event) {
        try {
            String topic = event.getKafkaTopic() != null ? event.getKafkaTopic() : defaultTopic;
            String key = event.getKafkaKey() != null ? event.getKafkaKey() : event.getOrderId();
            byte[] value = serializeEvent(event);
            
            ProducerRecord<String, byte[]> record = new ProducerRecord<>(topic, key, value);
            
            return CompletableFuture.supplyAsync(() -> {
                try {
                    return producer.send(record).get();
                } catch (Exception e) {
                    log.error("Error sending event to Kafka", e);
                    throw new RuntimeException(e);
                }
            });
            
        } catch (Exception e) {
            log.error("Error preparing event for Kafka", e);
            return CompletableFuture.failedFuture(e);
        }
    }
    
    /**
     * 序列化事件
     */
    private byte[] serializeEvent(OutboundEvent event) {
        // 这里应该根据实际需求实现序列化
        // 可以使用JSON、Protobuf等格式
        try {
            // 简化实现，实际应该使用proper序列化
            String json = String.format(
                "{\"eventType\":\"%s\",\"orderId\":\"%s\",\"timestamp\":%d}",
                event.getEventType(),
                event.getOrderId(),
                event.getTimestamp()
            );
            return json.getBytes("UTF-8");
        } catch (Exception e) {
            log.error("Error serializing event", e);
            return new byte[0];
        }
    }
    
    /**
     * 强制刷新所有缓冲区
     */
    public void flush() {
        log.info("Flushing all outbound buffers...");
        
        for (OutboundBuffer buffer : outboundBuffers) {
            try {
                // 由于OutboundBuffer使用Disruptor，flush操作会等待所有事件处理完成
                buffer.flush();
            } catch (Exception e) {
                log.error("Error flushing buffer", e);
            }
        }
        
        log.info("Flush completed");
    }
    
    /**
     * 停止生产者工作线程
     */
    public void stop() {
        running.set(false);
        log.info("ProducerWorker {} stop requested", workerId);
    }
    
    /**
     * 获取统计信息
     */
    public WorkerStats getStats() {
        return WorkerStats.builder()
                .workerId(workerId)
                .sentCount(sentCount.get())
                .errorCount(errorCount.get())
                .batchSize(batchSize)
                .batchWindowMs(batchWindowMs)
                .build();
    }
    
    /**
     * 工作线程统计信息
     */
    @lombok.Data
    @lombok.Builder
    public static class WorkerStats {
        private int workerId;
        private long sentCount;
        private long errorCount;
        private int batchSize;
        private long batchWindowMs;
    }
}
