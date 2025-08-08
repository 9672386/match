package com.exchange.match.core;

import com.exchange.match.core.cache.Order;
import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 性能测试用例
 * 测试不同场景下的TPS和延迟性能
 */
@Slf4j
public class PerformanceTest {
    
    public static void main(String[] args) {
        // 运行不同场景的性能测试
        testLowLatencyScenario();    // 低延迟场景
        testHighThroughputScenario(); // 高吞吐场景
        testMixedWorkloadScenario();  // 混合负载场景
    }
    
    /**
     * 低延迟场景测试
     * 目标: < 1ms延迟，100,000 TPS
     */
    public static void testLowLatencyScenario() {
        log.info("=== 低延迟场景测试 ===");
        
        MatchEngine engine = new MatchEngine(
            4,                          // 4个分片
            "localhost:9092",
            "low-latency-orders",
            "low-latency-trades"
        );
        
        try {
            engine.start();
            Thread.sleep(2000); // 等待启动
            
            int orderCount = 100000;
            long startTime = System.currentTimeMillis();
            
            // 创建低延迟订单
            for (int i = 0; i < orderCount; i++) {
                Order order = createLowLatencyOrder(i);
                engine.submitOrder(order);
                
                if (i % 10000 == 0) {
                    log.info("Submitted {} orders", i);
                }
            }
            
            long endTime = System.currentTimeMillis();
            long duration = endTime - startTime;
            double tps = (double) orderCount / duration * 1000;
            
            log.info("低延迟测试结果:");
            log.info("总订单数: {}", orderCount);
            log.info("总耗时: {} ms", duration);
            log.info("TPS: {:.2f}", tps);
            log.info("平均延迟: {:.2f} ms", (double) duration / orderCount);
            
            // 获取统计信息
            MatchEngine.EngineStats stats = engine.getStats();
            log.info("引擎统计: {}", stats);
            
        } catch (Exception e) {
            log.error("低延迟测试失败", e);
        } finally {
            engine.stop();
        }
    }
    
    /**
     * 高吞吐场景测试
     * 目标: 1,000,000 TPS，< 10ms延迟
     */
    public static void testHighThroughputScenario() {
        log.info("=== 高吞吐场景测试 ===");
        
        MatchEngine engine = new MatchEngine(
            8,                          // 8个分片
            "localhost:9092",
            "high-throughput-orders",
            "high-throughput-trades"
        );
        
        try {
            engine.start();
            Thread.sleep(2000);
            
            int orderCount = 1000000;
            int threadCount = 10;
            
            ExecutorService executor = Executors.newFixedThreadPool(threadCount);
            CountDownLatch latch = new CountDownLatch(threadCount);
            AtomicLong totalOrders = new AtomicLong(0);
            
            long startTime = System.currentTimeMillis();
            
            // 多线程提交订单
            for (int t = 0; t < threadCount; t++) {
                final int threadId = t;
                executor.submit(() -> {
                    try {
                        int ordersPerThread = orderCount / threadCount;
                        for (int i = 0; i < ordersPerThread; i++) {
                            Order order = createHighThroughputOrder(threadId, i);
                            engine.submitOrder(order);
                            totalOrders.incrementAndGet();
                        }
                    } finally {
                        latch.countDown();
                    }
                });
            }
            
            latch.await();
            long endTime = System.currentTimeMillis();
            
            long duration = endTime - startTime;
            double tps = (double) totalOrders.get() / duration * 1000;
            
            log.info("高吞吐测试结果:");
            log.info("总订单数: {}", totalOrders.get());
            log.info("线程数: {}", threadCount);
            log.info("总耗时: {} ms", duration);
            log.info("TPS: {:.2f}", tps);
            log.info("平均延迟: {:.2f} ms", (double) duration / totalOrders.get());
            
        } catch (Exception e) {
            log.error("高吞吐测试失败", e);
        } finally {
            engine.stop();
        }
    }
    
    /**
     * 混合负载场景测试
     * 目标: 模拟真实交易环境
     */
    public static void testMixedWorkloadScenario() {
        log.info("=== 混合负载场景测试 ===");
        
        MatchEngine engine = new MatchEngine(
            6,                          // 6个分片
            "localhost:9092",
            "mixed-workload-orders",
            "mixed-workload-trades"
        );
        
        try {
            engine.start();
            Thread.sleep(2000);
            
            int orderCount = 500000;
            int threadCount = 8;
            
            ExecutorService executor = Executors.newFixedThreadPool(threadCount);
            CountDownLatch latch = new CountDownLatch(threadCount);
            AtomicLong totalOrders = new AtomicLong(0);
            AtomicLong totalCancels = new AtomicLong(0);
            
            long startTime = System.currentTimeMillis();
            
            // 混合负载：订单 + 撤单
            for (int t = 0; t < threadCount; t++) {
                final int threadId = t;
                executor.submit(() -> {
                    try {
                        int ordersPerThread = orderCount / threadCount;
                        for (int i = 0; i < ordersPerThread; i++) {
                            // 70% 买单，30% 卖单
                            Order order = createMixedOrder(threadId, i, i % 10 < 7);
                            engine.submitOrder(order);
                            totalOrders.incrementAndGet();
                            
                            // 10% 概率撤单
                            if (i % 10 == 0) {
                                engine.cancelOrder(order.getOrderId());
                                totalCancels.incrementAndGet();
                            }
                        }
                    } finally {
                        latch.countDown();
                    }
                });
            }
            
            latch.await();
            long endTime = System.currentTimeMillis();
            
            long duration = endTime - startTime;
            double tps = (double) totalOrders.get() / duration * 1000;
            
            log.info("混合负载测试结果:");
            log.info("总订单数: {}", totalOrders.get());
            log.info("总撤单数: {}", totalCancels.get());
            log.info("线程数: {}", threadCount);
            log.info("总耗时: {} ms", duration);
            log.info("TPS: {:.2f}", tps);
            log.info("撤单率: {:.2f}%", (double) totalCancels.get() / totalOrders.get() * 100);
            
        } catch (Exception e) {
            log.error("混合负载测试失败", e);
        } finally {
            engine.stop();
        }
    }
    
    /**
     * 创建低延迟订单
     */
    private static Order createLowLatencyOrder(int index) {
        return Order.builder()
                .orderId("LOW_LAT_" + index)
                .userId("USER_" + (index % 100))
                .symbolId((long) (index % 10))
                .price(new BigDecimal("50000").add(new BigDecimal(index % 100)))
                .amount(new BigDecimal("1.0"))
                .side(index % 2 == 0 ? Order.SIDE_BUY : Order.SIDE_SELL)
                .orderType(Order.ORDER_TYPE_LIMIT)
                .status(Order.STATUS_PENDING)
                .timestamp(System.currentTimeMillis())
                .clientOrderId("CLIENT_LOW_" + index)
                .sequence(Order.generateSequence())
                .build();
    }
    
    /**
     * 创建高吞吐订单
     */
    private static Order createHighThroughputOrder(int threadId, int index) {
        return Order.builder()
                .orderId("HIGH_TP_" + threadId + "_" + index)
                .userId("USER_" + (threadId * 1000 + index) % 1000)
                .symbolId((long) ((threadId + index) % 20))
                .price(new BigDecimal("50000").add(new BigDecimal(index % 200)))
                .amount(new BigDecimal("0.1"))
                .side((threadId + index) % 2 == 0 ? Order.SIDE_BUY : Order.SIDE_SELL)
                .orderType(Order.ORDER_TYPE_LIMIT)
                .status(Order.STATUS_PENDING)
                .timestamp(System.currentTimeMillis())
                .clientOrderId("CLIENT_HIGH_" + threadId + "_" + index)
                .sequence(Order.generateSequence())
                .build();
    }
    
    /**
     * 创建混合负载订单
     */
    private static Order createMixedOrder(int threadId, int index, boolean isBuy) {
        return Order.builder()
                .orderId("MIXED_" + threadId + "_" + index)
                .userId("USER_" + (threadId * 500 + index) % 500)
                .symbolId((long) ((threadId + index) % 15))
                .price(new BigDecimal("50000").add(new BigDecimal(index % 150)))
                .amount(new BigDecimal("0.5"))
                .side(isBuy ? Order.SIDE_BUY : Order.SIDE_SELL)
                .orderType(Order.ORDER_TYPE_LIMIT)
                .status(Order.STATUS_PENDING)
                .timestamp(System.currentTimeMillis())
                .clientOrderId("CLIENT_MIXED_" + threadId + "_" + index)
                .sequence(Order.generateSequence())
                .build();
    }
    
    /**
     * 压力测试
     * 持续运行，监控系统稳定性
     */
    public static void stressTest() {
        log.info("=== 压力测试 ===");
        
        MatchEngine engine = new MatchEngine(
            8,
            "localhost:9092",
            "stress-test-orders",
            "stress-test-trades"
        );
        
        try {
            engine.start();
            Thread.sleep(2000);
            
            ExecutorService executor = Executors.newFixedThreadPool(16);
            AtomicLong totalOrders = new AtomicLong(0);
            
            // 持续运行30分钟
            long startTime = System.currentTimeMillis();
            long endTime = startTime + 30 * 60 * 1000; // 30分钟
            
            while (System.currentTimeMillis() < endTime) {
                executor.submit(() -> {
                    try {
                        Order order = createMixedOrder(
                            (int) (Math.random() * 100),
                            (int) (Math.random() * 1000),
                            Math.random() > 0.5
                        );
                        engine.submitOrder(order);
                        totalOrders.incrementAndGet();
                        
                        // 每10万订单打印一次统计
                        if (totalOrders.get() % 100000 == 0) {
                            MatchEngine.EngineStats stats = engine.getStats();
                            log.info("压力测试进度: {} 订单, 统计: {}", totalOrders.get(), stats);
                        }
                        
                    } catch (Exception e) {
                        log.error("压力测试错误", e);
                    }
                });
                
                Thread.sleep(1); // 控制提交速率
            }
            
            long duration = System.currentTimeMillis() - startTime;
            double tps = (double) totalOrders.get() / duration * 1000;
            
            log.info("压力测试结果:");
            log.info("总订单数: {}", totalOrders.get());
            log.info("总耗时: {} ms", duration);
            log.info("平均TPS: {:.2f}", tps);
            
        } catch (Exception e) {
            log.error("压力测试失败", e);
        } finally {
            engine.stop();
        }
    }
}
