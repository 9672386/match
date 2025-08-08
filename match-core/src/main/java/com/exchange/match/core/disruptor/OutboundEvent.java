package com.exchange.match.core.disruptor;

import lombok.Data;
import lombok.Builder;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.Map;

/**
 * 出站事件
 * 用于向外部系统（如Kafka）发送事件
 */
@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class OutboundEvent {
    // 事件类型
    private EventType eventType;
    
    // 事件序列号
    private long sequence;
    
    // 时间戳
    private long timestamp;
    
    // 分片ID
    private int shardId;
    
    // 订单ID
    private String orderId;
    
    // 用户ID
    private String userId;
    
    // 交易对ID
    private Long symbolId;
    
    // 价格
    private BigDecimal price;
    
    // 数量
    private BigDecimal amount;
    
    // 成交价格
    private BigDecimal tradePrice;
    
    // 成交数量
    private BigDecimal tradeAmount;
    
    // Maker订单ID
    private String makerOrderId;
    
    // Taker订单ID
    private String takerOrderId;
    
    // 订单状态
    private Integer orderStatus;
    
    // 拒绝原因
    private String rejectReason;
    
    // Kafka相关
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
        this.orderId = null;
        this.userId = null;
        this.symbolId = null;
        this.price = null;
        this.amount = null;
        this.tradePrice = null;
        this.tradeAmount = null;
        this.makerOrderId = null;
        this.takerOrderId = null;
        this.orderStatus = null;
        this.rejectReason = null;
        this.kafkaTopic = null;
        this.kafkaKey = null;
        this.kafkaValue = null;
        this.metadata = null;
    }
    
    /**
     * 创建订单确认事件
     */
    public static OutboundEvent createOrderAckEvent(String orderId, String userId, Long symbolId, 
                                                  BigDecimal price, BigDecimal amount, int shardId) {
        return OutboundEvent.builder()
                .eventType(EventType.ORDER_PLACE)
                .sequence(System.nanoTime())
                .timestamp(System.currentTimeMillis())
                .shardId(shardId)
                .orderId(orderId)
                .userId(userId)
                .symbolId(symbolId)
                .price(price)
                .amount(amount)
                .build();
    }
    
    /**
     * 创建成交事件
     */
    public static OutboundEvent createTradeEvent(String makerOrderId, String takerOrderId,
                                               BigDecimal tradePrice, BigDecimal tradeAmount,
                                               Long symbolId, int shardId) {
        return OutboundEvent.builder()
                .eventType(EventType.MATCH_TRADE)
                .sequence(System.nanoTime())
                .timestamp(System.currentTimeMillis())
                .shardId(shardId)
                .makerOrderId(makerOrderId)
                .takerOrderId(takerOrderId)
                .tradePrice(tradePrice)
                .tradeAmount(tradeAmount)
                .symbolId(symbolId)
                .build();
    }
    
    /**
     * 创建订单拒绝事件
     */
    public static OutboundEvent createOrderRejectEvent(String orderId, String rejectReason, int shardId) {
        return OutboundEvent.builder()
                .eventType(EventType.ORDER_REJECTED)
                .sequence(System.nanoTime())
                .timestamp(System.currentTimeMillis())
                .shardId(shardId)
                .orderId(orderId)
                .rejectReason(rejectReason)
                .build();
    }
}
