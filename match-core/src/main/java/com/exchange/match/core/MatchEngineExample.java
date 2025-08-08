package com.exchange.match.core;

import com.exchange.match.core.cache.Order;
import com.exchange.match.core.disruptor.SnapshotCoordinator;
import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.util.concurrent.CompletableFuture;

/**
 * 撮合引擎使用示例
 * 展示如何使用高性能撮合引擎架构
 */
@Slf4j
public class MatchEngineExample {
    
    public static void main(String[] args) {
        // 配置参数
        int shardCount = 4; // 4个分片
        String kafkaBootstrapServers = "localhost:9092";
        String consumerTopic = "order-ingress";
        String producerTopic = "match-events";
        
        // 创建撮合引擎
        MatchEngine matchEngine = new MatchEngine(shardCount, kafkaBootstrapServers, 
                                                consumerTopic, producerTopic);
        
        try {
            // 启动引擎
            log.info("Starting MatchEngine...");
            matchEngine.start();
            
            // 等待引擎启动
            Thread.sleep(2000);
            
            // 创建测试订单
            createTestOrders(matchEngine);
            
            // 等待处理
            Thread.sleep(5000);
            
            // 创建快照
            log.info("Creating snapshot...");
            CompletableFuture<SnapshotCoordinator.SnapshotResult> snapshotFuture = 
                    matchEngine.createSnapshot();
            
            SnapshotCoordinator.SnapshotResult snapshotResult = snapshotFuture.get();
            if (snapshotResult.isSuccess()) {
                log.info("Snapshot created successfully: {}", snapshotResult.getSnapshotSequence());
            } else {
                log.error("Snapshot creation failed: {}", snapshotResult.getErrorMessage());
            }
            
            // 获取统计信息
            MatchEngine.EngineStats stats = matchEngine.getStats();
            log.info("Engine Stats: {}", stats);
            
            // 等待一段时间
            Thread.sleep(3000);
            
        } catch (Exception e) {
            log.error("Error in MatchEngine example", e);
        } finally {
            // 停止引擎
            log.info("Stopping MatchEngine...");
            matchEngine.stop();
        }
    }
    
    /**
     * 创建测试订单
     */
    private static void createTestOrders(MatchEngine matchEngine) {
        try {
            // 创建买单
            Order buyOrder1 = Order.builder()
                    .orderId("BUY001")
                    .userId("USER001")
                    .symbolId(1L)
                    .price(new BigDecimal("50000"))
                    .amount(new BigDecimal("1.0"))
                    .side(Order.SIDE_BUY)
                    .orderType(Order.ORDER_TYPE_LIMIT)
                    .status(Order.STATUS_PENDING)
                    .timestamp(System.currentTimeMillis())
                    .clientOrderId("CLIENT001")
                    .sequence(Order.generateSequence())
                    .build();
            
            Order buyOrder2 = Order.builder()
                    .orderId("BUY002")
                    .userId("USER002")
                    .symbolId(1L)
                    .price(new BigDecimal("50100"))
                    .amount(new BigDecimal("0.5"))
                    .side(Order.SIDE_BUY)
                    .orderType(Order.ORDER_TYPE_LIMIT)
                    .status(Order.STATUS_PENDING)
                    .timestamp(System.currentTimeMillis())
                    .clientOrderId("CLIENT002")
                    .sequence(Order.generateSequence())
                    .build();
            
            // 创建卖单
            Order sellOrder1 = Order.builder()
                    .orderId("SELL001")
                    .userId("USER003")
                    .symbolId(1L)
                    .price(new BigDecimal("50000"))
                    .amount(new BigDecimal("0.8"))
                    .side(Order.SIDE_SELL)
                    .orderType(Order.ORDER_TYPE_LIMIT)
                    .status(Order.STATUS_PENDING)
                    .timestamp(System.currentTimeMillis())
                    .clientOrderId("CLIENT003")
                    .sequence(Order.generateSequence())
                    .build();
            
            Order sellOrder2 = Order.builder()
                    .orderId("SELL002")
                    .userId("USER004")
                    .symbolId(1L)
                    .price(new BigDecimal("49900"))
                    .amount(new BigDecimal("1.2"))
                    .side(Order.SIDE_SELL)
                    .orderType(Order.ORDER_TYPE_LIMIT)
                    .status(Order.STATUS_PENDING)
                    .timestamp(System.currentTimeMillis())
                    .clientOrderId("CLIENT004")
                    .sequence(Order.generateSequence())
                    .build();
            
            // 提交订单
            log.info("Submitting orders...");
            matchEngine.submitOrder(buyOrder1);
            Thread.sleep(100);
            matchEngine.submitOrder(buyOrder2);
            Thread.sleep(100);
            matchEngine.submitOrder(sellOrder1);
            Thread.sleep(100);
            matchEngine.submitOrder(sellOrder2);
            
            log.info("All orders submitted");
            
            // 等待一段时间后撤销一个订单
            Thread.sleep(2000);
            log.info("Cancelling order: BUY001");
            matchEngine.cancelOrder("BUY001");
            
        } catch (Exception e) {
            log.error("Error creating test orders", e);
        }
    }
    
    /**
     * 性能测试
     */
    public static void performanceTest() {
        log.info("Starting performance test...");
        
        int shardCount = 8;
        String kafkaBootstrapServers = "localhost:9092";
        String consumerTopic = "order-ingress";
        String producerTopic = "match-events";
        
        MatchEngine matchEngine = new MatchEngine(shardCount, kafkaBootstrapServers, 
                                                consumerTopic, producerTopic);
        
        try {
            matchEngine.start();
            Thread.sleep(2000);
            
            // 创建大量订单进行性能测试
            int orderCount = 10000;
            long startTime = System.currentTimeMillis();
            
            for (int i = 0; i < orderCount; i++) {
                Order order = Order.builder()
                        .orderId("PERF_" + i)
                        .userId("USER_" + (i % 100))
                        .symbolId((long) (i % 10))
                        .price(new BigDecimal("50000").add(new BigDecimal(i % 100)))
                        .amount(new BigDecimal("1.0"))
                        .side(i % 2 == 0 ? Order.SIDE_BUY : Order.SIDE_SELL)
                        .orderType(Order.ORDER_TYPE_LIMIT)
                        .status(Order.STATUS_PENDING)
                        .timestamp(System.currentTimeMillis())
                        .clientOrderId("CLIENT_" + i)
                        .sequence(Order.generateSequence())
                        .build();
                
                matchEngine.submitOrder(order);
                
                if (i % 1000 == 0) {
                    log.info("Submitted {} orders", i);
                }
            }
            
            long endTime = System.currentTimeMillis();
            long duration = endTime - startTime;
            double tps = (double) orderCount / duration * 1000;
            
            log.info("Performance test completed:");
            log.info("Total orders: {}", orderCount);
            log.info("Duration: {} ms", duration);
            log.info("Throughput: {:.2f} orders/second", tps);
            
            // 获取统计信息
            MatchEngine.EngineStats stats = matchEngine.getStats();
            log.info("Final stats: {}", stats);
            
            Thread.sleep(5000);
            
        } catch (Exception e) {
            log.error("Error in performance test", e);
        } finally {
            matchEngine.stop();
        }
    }
}
