package com.exchange.match.core;

import com.exchange.match.core.cache.Order;
import com.exchange.match.core.disruptor.*;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 撮合引擎
 * 整合所有组件，提供高性能的订单撮合服务
 */
@Slf4j
public class MatchEngine {
    
    private final int shardCount;
    private final DisruptorManager disruptorManager;
    private final EventDispatcher eventDispatcher;
    private final ProducerWorker producerWorker;
    private final SnapshotCoordinator snapshotCoordinator;
    private final ExecutorService executorService;
    private final AtomicBoolean running;
    
    // Kafka配置
    private final String kafkaBootstrapServers;
    private final String consumerTopic;
    private final String producerTopic;
    
    public MatchEngine(int shardCount, String kafkaBootstrapServers, 
                      String consumerTopic, String producerTopic) {
        this.shardCount = shardCount;
        this.kafkaBootstrapServers = kafkaBootstrapServers;
        this.consumerTopic = consumerTopic;
        this.producerTopic = producerTopic;
        this.executorService = Executors.newFixedThreadPool(3);
        this.running = new AtomicBoolean(false);
        
        // 初始化组件
        this.disruptorManager = new DisruptorManager(shardCount);
        this.producerWorker = createProducerWorker();
        this.snapshotCoordinator = new SnapshotCoordinator(disruptorManager, producerWorker);
        this.eventDispatcher = createEventDispatcher();
        
        log.info("MatchEngine initialized with {} shards", shardCount);
    }
    
    /**
     * 启动撮合引擎
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            log.info("Starting MatchEngine...");
            
            try {
                // 启动ProducerWorker
                executorService.submit(producerWorker);
                
                // 启动EventDispatcher
                executorService.submit(eventDispatcher);
                
                log.info("MatchEngine started successfully");
                
            } catch (Exception e) {
                log.error("Error starting MatchEngine", e);
                running.set(false);
                throw new RuntimeException("Failed to start MatchEngine", e);
            }
        }
    }
    
    /**
     * 停止撮合引擎
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            log.info("Stopping MatchEngine...");
            
            try {
                // 停止EventDispatcher
                if (eventDispatcher != null) {
                    eventDispatcher.stop();
                }
                
                // 停止ProducerWorker
                if (producerWorker != null) {
                    producerWorker.stop();
                }
                
                // 关闭DisruptorManager
                if (disruptorManager != null) {
                    disruptorManager.shutdown();
                }
                
                // 关闭线程池
                executorService.shutdown();
                
                log.info("MatchEngine stopped successfully");
                
            } catch (Exception e) {
                log.error("Error stopping MatchEngine", e);
            }
        }
    }
    
    /**
     * 提交订单
     */
    public void submitOrder(Order order) {
        if (!running.get()) {
            throw new IllegalStateException("MatchEngine is not running");
        }
        
        try {
            // 计算分片ID
            int shardId = calculateShardId(order);
            
            // 创建下单事件
            MatchEvent event = MatchEvent.createOrderPlaceEvent(order, shardId);
            
            // 发布到相应分片
            disruptorManager.publishEvent(event);
            
            log.debug("Order submitted: {} to shard {}", order.getOrderId(), shardId);
            
        } catch (Exception e) {
            log.error("Error submitting order: {}", order.getOrderId(), e);
            throw new RuntimeException("Failed to submit order", e);
        }
    }
    
    /**
     * 撤销订单
     */
    public void cancelOrder(String orderId) {
        if (!running.get()) {
            throw new IllegalStateException("MatchEngine is not running");
        }
        
        try {
            // 计算分片ID（这里简化处理，实际应该根据订单ID确定）
            int shardId = Math.abs(orderId.hashCode()) % shardCount;
            
            // 创建撤单事件
            MatchEvent event = MatchEvent.createOrderCancelEvent(orderId, shardId);
            
            // 发布到相应分片
            disruptorManager.publishEvent(event);
            
            log.debug("Order cancellation submitted: {} to shard {}", orderId, shardId);
            
        } catch (Exception e) {
            log.error("Error canceling order: {}", orderId, e);
            throw new RuntimeException("Failed to cancel order", e);
        }
    }
    
    /**
     * 创建快照
     */
    public CompletableFuture<SnapshotCoordinator.SnapshotResult> createSnapshot() {
        if (!running.get()) {
            throw new IllegalStateException("MatchEngine is not running");
        }
        
        return snapshotCoordinator.createSnapshot();
    }
    
    /**
     * 从快照恢复
     */
    public CompletableFuture<SnapshotCoordinator.RestoreResult> restoreFromSnapshot(long snapshotSequence) {
        return snapshotCoordinator.restoreFromSnapshot(snapshotSequence);
    }
    
    /**
     * 计算分片ID
     */
    private int calculateShardId(Order order) {
        // 这里应该根据业务需求实现分片策略
        // 可以基于symbolId、userId等进行分片
        if (order.getSymbolId() != null) {
            return Math.abs(order.getSymbolId().hashCode()) % shardCount;
        } else {
            return Math.abs(order.getOrderId().hashCode()) % shardCount;
        }
    }
    
    /**
     * 创建EventDispatcher
     */
    private EventDispatcher createEventDispatcher() {
        try {
            // 创建Kafka Consumer
            Properties consumerProps = new Properties();
            consumerProps.put("bootstrap.servers", kafkaBootstrapServers);
            consumerProps.put("group.id", "match-engine-dispatcher");
            consumerProps.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
            consumerProps.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
            consumerProps.put("auto.offset.reset", "latest");
            consumerProps.put("enable.auto.commit", "false");
            
            KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(consumerProps);
            consumer.subscribe(java.util.Arrays.asList(consumerTopic));
            
            return new EventDispatcher(consumer, disruptorManager, consumerTopic, 100, 1000);
            
        } catch (Exception e) {
            log.error("Error creating EventDispatcher", e);
            throw new RuntimeException("Failed to create EventDispatcher", e);
        }
    }
    
    /**
     * 创建ProducerWorker
     */
    private ProducerWorker createProducerWorker() {
        try {
            // 创建Kafka Producer
            Properties producerProps = new Properties();
            producerProps.put("bootstrap.servers", kafkaBootstrapServers);
            producerProps.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            producerProps.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
            producerProps.put("acks", "all");
            producerProps.put("retries", 3);
            producerProps.put("batch.size", 16384);
            producerProps.put("linger.ms", 1);
            producerProps.put("buffer.memory", 33554432);
            
            KafkaProducer<String, byte[]> producer = new KafkaProducer<>(producerProps);
            
            // 创建OutboundBuffer列表
            List<OutboundBuffer> outboundBuffers = new ArrayList<>();
            for (int i = 0; i < shardCount; i++) {
                outboundBuffers.add(new OutboundBuffer(i));
            }
            
            return new ProducerWorker(0, producer, outboundBuffers, 100, 10, producerTopic);
            
        } catch (Exception e) {
            log.error("Error creating ProducerWorker", e);
            throw new RuntimeException("Failed to create ProducerWorker", e);
        }
    }
    
    /**
     * 获取引擎统计信息
     */
    public EngineStats getStats() {
        DisruptorManager.ManagerStats disruptorStats = disruptorManager.getStats();
        ProducerWorker.WorkerStats producerStats = producerWorker.getStats();
        
        return EngineStats.builder()
                .shardCount(shardCount)
                .activeShardCount(disruptorStats.getActiveShardCount())
                .totalPublishedCount(disruptorStats.getTotalPublishedCount())
                .totalProcessedCount(disruptorStats.getTotalProcessedCount())
                .sentCount(producerStats.getSentCount())
                .errorCount(producerStats.getErrorCount())
                .running(running.get())
                .build();
    }
    
    /**
     * 引擎统计信息
     */
    @lombok.Data
    @lombok.Builder
    public static class EngineStats {
        private int shardCount;
        private int activeShardCount;
        private long totalPublishedCount;
        private long totalProcessedCount;
        private long sentCount;
        private long errorCount;
        private boolean running;
    }
}
