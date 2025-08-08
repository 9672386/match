package com.exchange.match.core.disruptor;

/**
 * 撮合引擎事件类型
 */
public enum EventType {
    // 订单相关事件
    ORDER_PLACE,           // 下单
    ORDER_CANCEL,          // 撤单
    ORDER_AMEND,           // 改单
    
    // 撮合相关事件
    MATCH_TRADE,           // 成交
    ORDER_FILLED,          // 订单完全成交
    ORDER_PARTIAL_FILLED,  // 订单部分成交
    ORDER_REJECTED,        // 订单拒绝
    
    // 系统事件
    SNAPSHOT_REQUEST,      // 快照请求
    SNAPSHOT_COMPLETE,     // 快照完成
    FLUSH_REQUEST,         // 强制刷新请求
    
    // 外部事件
    KAFKA_MESSAGE,         // Kafka消息
    HEARTBEAT             // 心跳
}
