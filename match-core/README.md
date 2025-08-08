# 高性能撮合引擎架构

## 概述

本项目实现了一个高性能的撮合引擎架构，采用分片Disruptor模式，支持高并发、低延迟的订单处理。该架构设计用于处理大规模交易订单，目标达到100万TPS的处理能力。

## 架构设计

### 核心组件

1. **事件分发线程（EventDispatcher）**
   - 从Kafka ingress消费消息
   - 解析不同类型的消息（订单、撤单、改单等）
   - 根据业务规则路由到相应分片
   - 采用单生产者模式

2. **分片Disruptor**
   - 每个分片一个Disruptor
   - RingBuffer size为2的幂
   - 采用BusySpin/Yield等低延迟WaitStrategy
   - 单消费者为撮合线程

3. **MatchEngineShard（撮合线程）**
   - 从Disruptor消费事件
   - 执行撮合逻辑
   - 更新内存状态
   - 将需对外广播的事件写入OutboundBuffer

4. **OutboundBuffer与ProducerWorker**
   - ProducerWorker从OutboundBuffer拉取批处理
   - 向Kafka发送消息
   - 控制batch window与batch size
   - 收到ACK后通知MatchEngineShard推进committedOffset

5. **Snapshot协调**
   - 生成快照前触发ProducerWorker强制flush
   - 等待ACK确认pending outbound全部持久化
   - 读取committedOffset并写入snapshot
   - 恢复时从committedOffset+1 replay

### 架构优势

1. **高并发处理**
   - 通过分片Disruptor实现并行处理
   - 每个分片独立处理，避免锁竞争

2. **低延迟**
   - 使用BusySpin/Yield等低延迟等待策略
   - 内存中的订单簿，避免磁盘IO

3. **高吞吐量**
   - 批处理机制减少网络开销
   - 环形缓冲区提高内存利用率

4. **数据一致性**
   - 通过Snapshot协调机制保证数据一致性
   - 支持故障恢复和状态重建

## 核心类说明

### 事件相关
- `EventType`: 事件类型枚举
- `MatchEvent`: 撮合引擎事件，用于在Disruptor中传递数据
- `OutboundEvent`: 出站事件，用于向外部系统发送

### 分片处理
- `ShardDisruptor`: 分片Disruptor，每个分片一个实例
- `DisruptorManager`: Disruptor管理器，负责管理所有分片
- `EventDispatcher`: 事件分发线程，从Kafka消费并路由到分片
- `EventRouter`: 原始事件路由器（已升级为EventDispatcher）

### 撮合引擎
- `MatchEngineShard`: 撮合线程，执行具体的撮合逻辑
- `OrderBook`: 订单簿，管理买卖订单和撮合逻辑
- `PriceLevel`: 价格档位，管理同一价格下的订单队列

### 输出处理
- `OutboundBuffer`: 出站缓冲区，存储需要发送的事件
- `ProducerWorker`: 生产者工作线程，批量发送到Kafka

### 快照管理
- `SnapshotCoordinator`: 快照协调器，负责快照的生成和恢复

### 主引擎
- `MatchEngine`: 主撮合引擎，整合所有组件

## 使用示例

### 基本使用

```java
// 创建撮合引擎
MatchEngine matchEngine = new MatchEngine(
    4,                          // 4个分片
    "localhost:9092",           // Kafka服务器
    "order-ingress",            // 消费主题
    "match-events"              // 生产主题
);

// 启动引擎
matchEngine.start();

// 提交订单
Order order = Order.builder()
    .orderId("ORDER001")
    .userId("USER001")
    .symbolId(1L)
    .price(new BigDecimal("50000"))
    .amount(new BigDecimal("1.0"))
    .side(Order.SIDE_BUY)
    .orderType(Order.ORDER_TYPE_LIMIT)
    .build();

matchEngine.submitOrder(order);

// 撤销订单
matchEngine.cancelOrder("ORDER001");

// 创建快照
CompletableFuture<SnapshotCoordinator.SnapshotResult> future = 
    matchEngine.createSnapshot();

// 停止引擎
matchEngine.stop();
```

### 性能测试

```java
// 运行性能测试
MatchEngineExample.performanceTest();
```

## 配置参数

### 分片配置
- `shardCount`: 分片数量，建议为CPU核心数的1-2倍
- `bufferSize`: RingBuffer大小，必须为2的幂，建议1024-8192

### Kafka配置
- `bootstrap.servers`: Kafka服务器地址
- `consumer.topic`: 消费主题
- `producer.topic`: 生产主题

### 批处理配置
- `batchSize`: 批处理大小，建议100-1000
- `batchWindowMs`: 批处理窗口时间，建议10-100ms

## 性能优化建议

1. **分片策略**
   - 根据symbolId进行分片，确保同一交易对的订单在同一分片
   - 避免热点分片，合理分配负载

2. **内存配置**
   - 增加JVM堆内存，建议4-8GB
   - 使用G1GC垃圾收集器
   - 配置合适的年轻代和老年代比例

3. **网络优化**
   - 使用高性能网络设备
   - 配置合适的Kafka分区数
   - 优化网络缓冲区大小

4. **监控指标**
   - 监控各分片的处理延迟
   - 监控OutboundBuffer的使用情况
   - 监控Kafka的发送延迟

## 故障恢复

### 快照恢复
```java
// 从快照恢复
CompletableFuture<SnapshotCoordinator.RestoreResult> future = 
    matchEngine.restoreFromSnapshot(snapshotSequence);
```

### 状态重建
- 从最新的快照开始恢复
- 从committedOffset+1开始replay消息
- 重建订单簿状态

## 扩展性

1. **水平扩展**
   - 增加分片数量
   - 部署多个撮合引擎实例
   - 使用负载均衡器分发订单

2. **垂直扩展**
   - 增加单机内存和CPU
   - 使用更快的存储设备
   - 优化网络配置

## 注意事项

1. **数据一致性**
   - 确保快照的原子性
   - 正确处理ACK机制
   - 避免重复处理消息

2. **资源管理**
   - 及时释放不需要的资源
   - 监控内存使用情况
   - 避免内存泄漏

3. **错误处理**
   - 实现完善的错误处理机制
   - 记录详细的错误日志
   - 提供故障恢复方案

## 依赖

- Java 8+
- Disruptor 3.4.4
- Kafka Clients 3.6.1
- Lombok
- Spring Boot Test (测试依赖)

## 构建和运行

```bash
# 编译项目
mvn clean compile

# 运行测试
mvn test

# 运行示例
java -cp target/classes com.exchange.match.core.MatchEngineExample
```

## 监控和运维

### 关键指标
- 订单处理延迟
- 撮合成功率
- 系统吞吐量
- 内存使用情况
- 网络延迟

### 日志配置
- 配置适当的日志级别
- 使用结构化日志
- 实现日志轮转

### 告警机制
- 设置延迟告警阈值
- 监控错误率
- 配置资源使用告警
