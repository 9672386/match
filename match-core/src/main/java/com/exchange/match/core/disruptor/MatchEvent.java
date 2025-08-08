package com.exchange.match.core.disruptor;

import com.exchange.match.core.cache.Order;
import lombok.Data;
import lombok.Builder;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.Map;

/**
 * 撮合引擎事件
 * 用于在Disruptor RingBuffer中传递事件数据
 */
@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class MatchEvent {
    // 事件类型
    private EventType eventType;
    
    // 事件序列号
    private long sequence;
    
    // 时间戳
    private long timestamp;
    
    // 分片ID
    private int shardId;
    
    // 订单数据
    private Order order;
    
    // 成交数据
    private BigDecimal tradePrice;
    private BigDecimal tradeAmount;
    private String makerOrderId;
    private String takerOrderId;
    
    // 拒绝原因
    private String rejectReason;
    
    // 快照相关
    private long snapshotSequence;
    private Map<String, Object> snapshotData;
    
    // Kafka消息相关
    private String kafkaTopic;
    private String kafkaKey;
    private byte[] kafkaValue;
    
    // 元数据
    private Map<String, Object> metadata;
    
    /**
     * 重置事件，用于对象复用
     */
    public void reset() {
        this.eventType = null;
        this.sequence = 0;
        this.timestamp = 0;
        this.shardId = 0;
        this.order = null;
        this.tradePrice = null;
        this.tradeAmount = null;
        this.makerOrderId = null;
        this.takerOrderId = null;
        this.rejectReason = null;
        this.snapshotSequence = 0;
        this.snapshotData = null;
        this.kafkaTopic = null;
        this.kafkaKey = null;
        this.kafkaValue = null;
        this.metadata = null;
    }
    
    /**
     * 创建下单事件
     */
    public static MatchEvent createOrderPlaceEvent(Order order, int shardId) {
        return MatchEvent.builder()
                .eventType(EventType.ORDER_PLACE)
                .sequence(Order.generateSequence())
                .timestamp(System.currentTimeMillis())
                .shardId(shardId)
                .order(order)
                .build();
    }
    
    /**
     * 创建撤单事件
     */
    public static MatchEvent createOrderCancelEvent(String orderId, int shardId) {
        return MatchEvent.builder()
                .eventType(EventType.ORDER_CANCEL)
                .sequence(Order.generateSequence())
                .timestamp(System.currentTimeMillis())
                .shardId(shardId)
                .order(Order.builder().orderId(orderId).build())
                .build();
    }
    
    /**
     * 创建成交事件
     */
    public static MatchEvent createTradeEvent(String makerOrderId, String takerOrderId, 
                                           BigDecimal price, BigDecimal amount, int shardId) {
        return MatchEvent.builder()
                .eventType(EventType.MATCH_TRADE)
                .sequence(Order.generateSequence())
                .timestamp(System.currentTimeMillis())
                .shardId(shardId)
                .tradePrice(price)
                .tradeAmount(amount)
                .makerOrderId(makerOrderId)
                .takerOrderId(takerOrderId)
                .build();
    }
    
    /**
     * 创建快照请求事件
     */
    public static MatchEvent createSnapshotRequestEvent(long snapshotSequence, int shardId) {
        return MatchEvent.builder()
                .eventType(EventType.SNAPSHOT_REQUEST)
                .sequence(Order.generateSequence())
                .timestamp(System.currentTimeMillis())
                .shardId(shardId)
                .snapshotSequence(snapshotSequence)
                .build();
    }
}
