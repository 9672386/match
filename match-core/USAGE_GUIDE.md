# 撮合引擎使用指南

## 性能指标

### 📊 **理论性能**

| 场景 | 分片数 | 预期TPS | 延迟要求 | 适用场景 |
|------|--------|---------|----------|----------|
| 低延迟 | 4 | 100,000 | < 1ms | 高频交易 |
| 高吞吐 | 8 | 1,000,000 | < 10ms | 大规模交易 |
| 混合负载 | 6 | 500,000 | < 5ms | 一般交易 |

### 🎯 **实际性能测试**

#### 1. 低延迟场景
```bash
# 运行低延迟测试
java -cp target/classes com.exchange.match.core.PerformanceTest
```

**预期结果:**
- TPS: 100,000 - 500,000
- 延迟: < 1ms
- 内存使用: 2-4GB

#### 2. 高吞吐场景
```bash
# 运行高吞吐测试
java -cp target/classes com.exchange.match.core.PerformanceTest
```

**预期结果:**
- TPS: 1,000,000 - 5,000,000
- 延迟: < 10ms
- 内存使用: 4-8GB

#### 3. 混合负载场景
```bash
# 运行混合负载测试
java -cp target/classes com.exchange.match.core.PerformanceTest
```

**预期结果:**
- TPS: 500,000 - 2,000,000
- 延迟: < 5ms
- 撤单率: 10%

## 实际应用场景

### 🏦 **加密货币交易所**

```java
// 配置高频率交易引擎
MatchEngine cryptoEngine = new MatchEngine(
    8,                          // 8个分片，支持高并发
    "kafka-cluster:9092",       // 高可用Kafka集群
    "crypto-orders",            // 加密货币订单主题
    "crypto-trades"             // 加密货币成交主题
);

// 启动引擎
cryptoEngine.start();

// 提交订单
Order order = Order.builder()
    .orderId("BTC_ORDER_001")
    .userId("TRADER_001")
    .symbolId(1L)               // BTC/USDT
    .price(new BigDecimal("50000"))
    .amount(new BigDecimal("1.0"))
    .side(Order.SIDE_BUY)
    .orderType(Order.ORDER_TYPE_LIMIT)
    .build();

cryptoEngine.submitOrder(order);

// 撤销订单
cryptoEngine.cancelOrder("BTC_ORDER_001");
```

**性能要求:**
- TPS: 1,000,000+
- 延迟: < 1ms
- 可用性: 99.99%

### 📈 **股票交易所**

```java
// 配置股票交易引擎
MatchEngine stockEngine = new MatchEngine(
    4,                          // 4个分片，平衡性能和资源
    "kafka-cluster:9092",
    "stock-orders",
    "stock-trades"
);

stockEngine.start();

// 提交股票订单
Order stockOrder = Order.builder()
    .orderId("AAPL_ORDER_001")
    .userId("INVESTOR_001")
    .symbolId(2L)               // AAPL
    .price(new BigDecimal("150.50"))
    .amount(new BigDecimal("100"))
    .side(Order.SIDE_BUY)
    .orderType(Order.ORDER_TYPE_LIMIT)
    .build();

stockEngine.submitOrder(stockOrder);
```

**性能要求:**
- TPS: 100,000 - 500,000
- 延迟: < 10ms
- 可用性: 99.9%

### 🔄 **期货交易所**

```java
// 配置期货交易引擎
MatchEngine futuresEngine = new MatchEngine(
    6,                          // 6个分片
    "kafka-cluster:9092",
    "futures-orders",
    "futures-trades"
);

futuresEngine.start();

// 提交期货订单
Order futuresOrder = Order.builder()
    .orderId("ES_ORDER_001")
    .userId("TRADER_002")
    .symbolId(3L)               // E-mini S&P 500
    .price(new BigDecimal("4500.00"))
    .amount(new BigDecimal("10"))
    .side(Order.SIDE_SELL)
    .orderType(Order.ORDER_TYPE_LIMIT)
    .build();

futuresEngine.submitOrder(futuresOrder);
```

**性能要求:**
- TPS: 500,000 - 1,000,000
- 延迟: < 5ms
- 可用性: 99.95%

## 配置优化

### 🚀 **性能优化配置**

#### 1. JVM配置
```bash
# 高性能JVM配置
java -Xms4g -Xmx8g \
     -XX:+UseG1GC \
     -XX:MaxGCPauseMillis=10 \
     -XX:+UseStringDeduplication \
     -XX:+UseCompressedOops \
     -XX:+UseCompressedClassPointers \
     -XX:+UnlockExperimentalVMOptions \
     -XX:+UseZGC \
     -cp target/classes com.exchange.match.core.MatchEngine
```

#### 2. 系统配置
```bash
# 网络优化
echo 'net.core.rmem_max = 134217728' >> /etc/sysctl.conf
echo 'net.core.wmem_max = 134217728' >> /etc/sysctl.conf
echo 'net.ipv4.tcp_rmem = 4096 87380 134217728' >> /etc/sysctl.conf
echo 'net.ipv4.tcp_wmem = 4096 65536 134217728' >> /etc/sysctl.conf

# CPU优化
echo 'performance' > /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor
```

#### 3. Kafka配置
```properties
# 生产者配置
acks=all
retries=3
batch.size=16384
linger.ms=1
buffer.memory=33554432
compression.type=lz4

# 消费者配置
fetch.min.bytes=1
fetch.max.wait.ms=500
max.partition.fetch.bytes=1048576
```

### 📊 **监控指标**

#### 1. 关键指标
- **TPS**: 每秒处理订单数
- **延迟**: 订单处理延迟
- **错误率**: 处理错误比例
- **内存使用**: JVM堆内存使用情况
- **CPU使用**: CPU使用率

#### 2. 监控代码
```java
// 获取引擎统计信息
MatchEngine.EngineStats stats = engine.getStats();
log.info("引擎统计: {}", stats);

// 获取分片统计信息
for (int i = 0; i < engine.getShardCount(); i++) {
    ShardDisruptor.ShardStats shardStats = 
        engine.getDisruptorManager().getShardDisruptor(i).getStats();
    log.info("分片 {} 统计: {}", i, shardStats);
}
```

## 故障处理

### 🔧 **常见问题**

#### 1. 内存不足
```java
// 增加JVM堆内存
-Xmx16g -Xms8g

// 优化GC
-XX:+UseG1GC -XX:MaxGCPauseMillis=10
```

#### 2. 网络延迟高
```java
// 优化Kafka配置
batch.size=32768
linger.ms=0
compression.type=lz4
```

#### 3. CPU使用率高
```java
// 减少分片数量
MatchEngine engine = new MatchEngine(4, ...);

// 优化线程池
ExecutorService executor = Executors.newWorkStealingPool();
```

### 🚨 **故障恢复**

#### 1. 快照恢复
```java
// 创建快照
CompletableFuture<SnapshotCoordinator.SnapshotResult> future = 
    engine.createSnapshot();

// 从快照恢复
CompletableFuture<SnapshotCoordinator.RestoreResult> restoreFuture = 
    engine.restoreFromSnapshot(snapshotSequence);
```

#### 2. 优雅关闭
```java
// 优雅关闭引擎
engine.stop();

// 等待所有事件处理完成
Thread.sleep(5000);
```

## 扩展部署

### 🔄 **水平扩展**

#### 1. 多实例部署
```bash
# 实例1
java -Dinstance.id=1 -cp target/classes com.exchange.match.core.MatchEngine

# 实例2
java -Dinstance.id=2 -cp target/classes com.exchange.match.core.MatchEngine
```

#### 2. 负载均衡
```nginx
# Nginx配置
upstream match_engines {
    server 192.168.1.10:8080;
    server 192.168.1.11:8080;
    server 192.168.1.12:8080;
}
```

### 📈 **垂直扩展**

#### 1. 增加分片数
```java
// 从4分片增加到8分片
MatchEngine engine = new MatchEngine(8, ...);
```

#### 2. 增加内存
```bash
# 增加JVM堆内存
-Xmx32g -Xms16g
```

## 最佳实践

### ✅ **推荐配置**

1. **生产环境**
   - 分片数: CPU核心数的1-2倍
   - 内存: 8-16GB
   - 网络: 10Gbps
   - 存储: SSD

2. **测试环境**
   - 分片数: 2-4
   - 内存: 4-8GB
   - 网络: 1Gbps
   - 存储: HDD

3. **开发环境**
   - 分片数: 1-2
   - 内存: 2-4GB
   - 网络: 100Mbps
   - 存储: HDD

### ⚠️ **注意事项**

1. **分片策略**: 确保同一交易对的订单路由到同一分片
2. **内存管理**: 监控GC情况，避免内存泄漏
3. **网络优化**: 使用高性能网络设备
4. **监控告警**: 设置关键指标告警
5. **备份恢复**: 定期创建快照备份

### 🎯 **性能调优**

1. **JVM调优**: 使用G1GC或ZGC
2. **网络调优**: 优化TCP参数
3. **Kafka调优**: 优化批处理大小
4. **系统调优**: 使用性能模式
5. **应用调优**: 优化序列化方式
