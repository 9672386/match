package com.exchange.match.core.disruptor;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 事件分发线程（Router）
 * 从Kafka ingress消费消息并将消息路由到相应分片的Disruptor
 */
@Slf4j
public class EventRouter implements Runnable {
    
    private final KafkaConsumer<String, byte[]> consumer;
    private final DisruptorManager disruptorManager;
    private final AtomicBoolean running;
    private final AtomicLong messageCount;
    private final AtomicLong errorCount;
    
    // 配置参数
    private final int pollTimeoutMs;
    private final int maxBatchSize;
    private final String topic;
    
    public EventRouter(KafkaConsumer<String, byte[]> consumer, 
                      DisruptorManager disruptorManager,
                      String topic,
                      int pollTimeoutMs,
                      int maxBatchSize) {
        this.consumer = consumer;
        this.disruptorManager = disruptorManager;
        this.topic = topic;
        this.pollTimeoutMs = pollTimeoutMs;
        this.maxBatchSize = maxBatchSize;
        this.running = new AtomicBoolean(true);
        this.messageCount = new AtomicLong(0);
        this.errorCount = new AtomicLong(0);
    }
    
    @Override
    public void run() {
        log.info("EventRouter started for topic: {}", topic);
        
        try {
            while (running.get()) {
                try {
                    // 从Kafka消费消息
                    ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(pollTimeoutMs));
                    
                    if (!records.isEmpty()) {
                        processRecords(records);
                    }
                    
                } catch (Exception e) {
                    log.error("Error in EventRouter", e);
                    errorCount.incrementAndGet();
                }
            }
        } finally {
            log.info("EventRouter stopped. Processed {} messages, {} errors", 
                    messageCount.get(), errorCount.get());
        }
    }
    
    /**
     * 处理从Kafka消费的记录
     */
    private void processRecords(ConsumerRecords<String, byte[]> records) {
        int processedCount = 0;
        
        for (ConsumerRecord<String, byte[]> record : records) {
            try {
                // 解析消息并路由到相应的分片
                MatchEvent event = parseKafkaMessage(record);
                if (event != null) {
                    routeEvent(event);
                    processedCount++;
                }
                
                // 控制批处理大小
                if (processedCount >= maxBatchSize) {
                    break;
                }
                
            } catch (Exception e) {
                log.error("Error processing record: {}", record, e);
                errorCount.incrementAndGet();
            }
        }
        
        messageCount.addAndGet(processedCount);
        
        if (processedCount > 0) {
            log.debug("Processed {} messages in batch", processedCount);
        }
    }
    
    /**
     * 解析Kafka消息为MatchEvent
     */
    private MatchEvent parseKafkaMessage(ConsumerRecord<String, byte[]> record) {
        try {
            // 这里应该根据实际的消息格式进行解析
            // 示例实现，实际应该根据protobuf或其他序列化格式解析
            String key = record.key();
            byte[] value = record.value();
            
            // 根据key确定分片ID（简单的hash分片）
            int shardId = Math.abs(key.hashCode()) % disruptorManager.getShardCount();
            
            // 创建Kafka消息事件
            MatchEvent event = MatchEvent.builder()
                    .eventType(EventType.KAFKA_MESSAGE)
                    .sequence(System.nanoTime())
                    .timestamp(System.currentTimeMillis())
                    .shardId(shardId)
                    .kafkaTopic(record.topic())
                    .kafkaKey(key)
                    .kafkaValue(value)
                    .build();
            
            return event;
            
        } catch (Exception e) {
            log.error("Error parsing Kafka message", e);
            return null;
        }
    }
    
    /**
     * 将事件路由到相应的分片Disruptor
     */
    private void routeEvent(MatchEvent event) {
        try {
            int shardId = event.getShardId();
            ShardDisruptor shardDisruptor = disruptorManager.getShardDisruptor(shardId);
            
            if (shardDisruptor != null) {
                // 发布事件到分片Disruptor
                shardDisruptor.publishEvent(event);
            } else {
                log.error("ShardDisruptor not found for shardId: {}", shardId);
            }
            
        } catch (Exception e) {
            log.error("Error routing event to shard: {}", event.getShardId(), e);
            errorCount.incrementAndGet();
        }
    }
    
    /**
     * 停止路由器
     */
    public void stop() {
        running.set(false);
        log.info("EventRouter stop requested");
    }
    
    /**
     * 获取统计信息
     */
    public RouterStats getStats() {
        return RouterStats.builder()
                .messageCount(messageCount.get())
                .errorCount(errorCount.get())
                .topic(topic)
                .build();
    }
    
    /**
     * 路由器统计信息
     */
    @lombok.Data
    @lombok.Builder
    public static class RouterStats {
        private long messageCount;
        private long errorCount;
        private String topic;
    }
}
