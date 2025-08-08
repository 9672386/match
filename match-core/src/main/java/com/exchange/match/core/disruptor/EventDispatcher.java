package com.exchange.match.core.disruptor;

import com.exchange.match.core.cache.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 事件分发线程（EventDispatcher）
 * 专门负责从Kafka ingress消费消息并分发到相应分片的Disruptor
 * 这是架构中的第一层，负责消息的路由和分发
 */
@Slf4j
public class EventDispatcher implements Runnable {
    
    private final KafkaConsumer<String, byte[]> consumer;
    private final DisruptorManager disruptorManager;
    private final AtomicBoolean running;
    private final AtomicLong messageCount;
    private final AtomicLong errorCount;
    private final AtomicLong orderCount;
    private final AtomicLong cancelCount;
    
    // 配置参数
    private final int pollTimeoutMs;
    private final int maxBatchSize;
    private final String topic;
    private final int shardCount;
    
    public EventDispatcher(KafkaConsumer<String, byte[]> consumer, 
                         DisruptorManager disruptorManager,
                         String topic,
                         int pollTimeoutMs,
                         int maxBatchSize) {
        this.consumer = consumer;
        this.disruptorManager = disruptorManager;
        this.topic = topic;
        this.pollTimeoutMs = pollTimeoutMs;
        this.maxBatchSize = maxBatchSize;
        this.shardCount = disruptorManager.getShardCount();
        this.running = new AtomicBoolean(true);
        this.messageCount = new AtomicLong(0);
        this.errorCount = new AtomicLong(0);
        this.orderCount = new AtomicLong(0);
        this.cancelCount = new AtomicLong(0);
        
        log.info("EventDispatcher initialized with {} shards", shardCount);
    }
    
    @Override
    public void run() {
        log.info("EventDispatcher started for topic: {}", topic);
        
        try {
            while (running.get()) {
                try {
                    // 从Kafka消费消息
                    ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(pollTimeoutMs));
                    
                    if (!records.isEmpty()) {
                        processBatch(records);
                    }
                    
                } catch (Exception e) {
                    log.error("Error in EventDispatcher", e);
                    errorCount.incrementAndGet();
                }
            }
        } finally {
            log.info("EventDispatcher stopped. Processed {} messages, {} errors", 
                    messageCount.get(), errorCount.get());
        }
    }
    
    /**
     * 批量处理消息
     */
    private void processBatch(ConsumerRecords<String, byte[]> records) {
        int processedCount = 0;
        
        for (ConsumerRecord<String, byte[]> record : records) {
            try {
                // 解析消息并路由到相应的分片
                MatchEvent event = parseMessage(record);
                if (event != null) {
                    dispatchEvent(event);
                    processedCount++;
                    
                    // 更新统计信息
                    updateStats(event);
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
     * 解析消息为MatchEvent
     */
    private MatchEvent parseMessage(ConsumerRecord<String, byte[]> record) {
        try {
            String key = record.key();
            byte[] value = record.value();
            
            // 根据消息类型解析
            if (isOrderMessage(key, value)) {
                return parseOrderMessage(record);
            } else if (isCancelMessage(key, value)) {
                return parseCancelMessage(record);
            } else if (isAmendMessage(key, value)) {
                return parseAmendMessage(record);
            } else {
                // 默认作为Kafka消息处理
                return parseKafkaMessage(record);
            }
            
        } catch (Exception e) {
            log.error("Error parsing message", e);
            return null;
        }
    }
    
    /**
     * 判断是否为订单消息
     */
    private boolean isOrderMessage(String key, byte[] value) {
        // 这里应该根据实际的消息格式判断
        // 简化实现，根据key前缀判断
        return key != null && key.startsWith("ORDER_");
    }
    
    /**
     * 判断是否为撤单消息
     */
    private boolean isCancelMessage(String key, byte[] value) {
        return key != null && key.startsWith("CANCEL_");
    }
    
    /**
     * 判断是否为改单消息
     */
    private boolean isAmendMessage(String key, byte[] value) {
        return key != null && key.startsWith("AMEND_");
    }
    
    /**
     * 解析订单消息
     */
    private MatchEvent parseOrderMessage(ConsumerRecord<String, byte[]> record) {
        try {
            String key = record.key();
            byte[] value = record.value();
            
            // 计算分片ID
            int shardId = calculateShardId(key);
            
            // 解析订单数据（简化实现）
            Order order = parseOrderFromMessage(key, value);
            
            // 创建下单事件
            MatchEvent event = MatchEvent.createOrderPlaceEvent(order, shardId);
            
            return event;
            
        } catch (Exception e) {
            log.error("Error parsing order message", e);
            return null;
        }
    }
    
    /**
     * 解析撤单消息
     */
    private MatchEvent parseCancelMessage(ConsumerRecord<String, byte[]> record) {
        try {
            String key = record.key();
            
            // 从key中提取订单ID
            String orderId = extractOrderIdFromKey(key);
            
            // 计算分片ID
            int shardId = calculateShardId(key);
            
            // 创建撤单事件
            MatchEvent event = MatchEvent.createOrderCancelEvent(orderId, shardId);
            
            return event;
            
        } catch (Exception e) {
            log.error("Error parsing cancel message", e);
            return null;
        }
    }
    
    /**
     * 解析改单消息
     */
    private MatchEvent parseAmendMessage(ConsumerRecord<String, byte[]> record) {
        try {
            String key = record.key();
            byte[] value = record.value();
            
            // 计算分片ID
            int shardId = calculateShardId(key);
            
            // 解析订单数据
            Order order = parseOrderFromMessage(key, value);
            
            // 创建改单事件
            MatchEvent event = MatchEvent.builder()
                    .eventType(EventType.ORDER_AMEND)
                    .sequence(Order.generateSequence())
                    .timestamp(System.currentTimeMillis())
                    .shardId(shardId)
                    .order(order)
                    .build();
            
            return event;
            
        } catch (Exception e) {
            log.error("Error parsing amend message", e);
            return null;
        }
    }
    
    /**
     * 解析Kafka消息
     */
    private MatchEvent parseKafkaMessage(ConsumerRecord<String, byte[]> record) {
        try {
            String key = record.key();
            byte[] value = record.value();
            
            // 根据key确定分片ID
            int shardId = calculateShardId(key);
            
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
     * 计算分片ID
     */
    private int calculateShardId(String key) {
        if (key == null) {
            return 0;
        }
        
        // 根据业务需求实现分片策略
        // 这里使用简单的hash分片
        return Math.abs(key.hashCode()) % shardCount;
    }
    
    /**
     * 从消息中解析订单数据
     */
    private Order parseOrderFromMessage(String key, byte[] value) {
        // 这里应该根据实际的消息格式解析
        // 简化实现，创建示例订单
        return Order.builder()
                .orderId(key)
                .userId("USER_" + key.hashCode())
                .symbolId((long) Math.abs(key.hashCode()) % 10)
                .price(new BigDecimal("50000"))
                .amount(new BigDecimal("1.0"))
                .side(Order.SIDE_BUY)
                .orderType(Order.ORDER_TYPE_LIMIT)
                .status(Order.STATUS_PENDING)
                .timestamp(System.currentTimeMillis())
                .clientOrderId(key)
                .sequence(Order.generateSequence())
                .build();
    }
    
    /**
     * 从key中提取订单ID
     */
    private String extractOrderIdFromKey(String key) {
        // 简化实现，实际应该根据key格式解析
        return key.replace("CANCEL_", "").replace("AMEND_", "");
    }
    
    /**
     * 分发事件到相应分片
     */
    private void dispatchEvent(MatchEvent event) {
        try {
            int shardId = event.getShardId();
            ShardDisruptor shardDisruptor = disruptorManager.getShardDisruptor(shardId);
            
            if (shardDisruptor != null) {
                // 发布事件到分片Disruptor
                shardDisruptor.publishEvent(event);
                log.debug("Event dispatched to shard {}: {}", shardId, event.getEventType());
            } else {
                log.error("ShardDisruptor not found for shardId: {}", shardId);
            }
            
        } catch (Exception e) {
            log.error("Error dispatching event to shard: {}", event.getShardId(), e);
            errorCount.incrementAndGet();
        }
    }
    
    /**
     * 更新统计信息
     */
    private void updateStats(MatchEvent event) {
        switch (event.getEventType()) {
            case ORDER_PLACE:
                orderCount.incrementAndGet();
                break;
            case ORDER_CANCEL:
                cancelCount.incrementAndGet();
                break;
            default:
                break;
        }
    }
    
    /**
     * 停止分发器
     */
    public void stop() {
        running.set(false);
        log.info("EventDispatcher stop requested");
    }
    
    /**
     * 获取统计信息
     */
    public DispatcherStats getStats() {
        return DispatcherStats.builder()
                .messageCount(messageCount.get())
                .errorCount(errorCount.get())
                .orderCount(orderCount.get())
                .cancelCount(cancelCount.get())
                .topic(topic)
                .shardCount(shardCount)
                .build();
    }
    
    /**
     * 分发器统计信息
     */
    @lombok.Data
    @lombok.Builder
    public static class DispatcherStats {
        private long messageCount;
        private long errorCount;
        private long orderCount;
        private long cancelCount;
        private String topic;
        private int shardCount;
    }
}
