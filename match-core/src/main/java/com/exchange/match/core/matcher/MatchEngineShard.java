package com.exchange.match.core.matcher;

import com.exchange.match.core.cache.Order;
import com.exchange.match.core.cache.OrderBook;
import com.exchange.match.core.cache.Symbol;
import com.exchange.match.core.cache.Trade;
import com.exchange.match.core.disruptor.EventType;
import com.exchange.match.core.disruptor.MatchEvent;
import com.exchange.match.core.disruptor.OutboundBuffer;
import com.exchange.match.core.disruptor.OutboundEvent;
import com.lmax.disruptor.EventHandler;
import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 撮合线程（MatchEngineShard）
 * 从Disruptor消费事件、执行撮合、更新内存state、将需对外广播的事件写入OutboundBuffer
 */
@Slf4j
public class MatchEngineShard implements EventHandler<MatchEvent> {
    
    private final int shardId;
    private final OrderBook orderBook;
    private final OutboundBuffer outboundBuffer;
    private final AtomicLong processedCount;
    private final AtomicLong tradeCount;
    private final AtomicLong rejectCount;
    
    // 撮合引擎状态
    private volatile boolean running = true;
    private long lastProcessedSequence = 0;
    
    public MatchEngineShard(int shardId, Symbol symbol) {
        this.shardId = shardId;
        this.orderBook = new OrderBook(symbol);
        this.outboundBuffer = new OutboundBuffer(shardId);
        this.processedCount = new AtomicLong(0);
        this.tradeCount = new AtomicLong(0);
        this.rejectCount = new AtomicLong(0);
        
        log.info("MatchEngineShard {} initialized for symbol: {}", shardId, symbol.getSymbolId());
    }
    
    @Override
    public void onEvent(MatchEvent event, long sequence, boolean endOfBatch) throws Exception {
        if (!running) {
            return;
        }
        
        try {
            processEvent(event);
            lastProcessedSequence = sequence;
            processedCount.incrementAndGet();
            
        } catch (Exception e) {
            log.error("Error processing event in shard {}: {}", shardId, event, e);
            rejectCount.incrementAndGet();
        }
    }
    
    /**
     * 处理事件
     */
    private void processEvent(MatchEvent event) {
        switch (event.getEventType()) {
            case ORDER_PLACE:
                processOrderPlace(event);
                break;
            case ORDER_CANCEL:
                processOrderCancel(event);
                break;
            case ORDER_AMEND:
                processOrderAmend(event);
                break;
            case SNAPSHOT_REQUEST:
                processSnapshotRequest(event);
                break;
            case FLUSH_REQUEST:
                processFlushRequest(event);
                break;
            case KAFKA_MESSAGE:
                processKafkaMessage(event);
                break;
            default:
                log.warn("Unknown event type: {}", event.getEventType());
        }
    }
    
    /**
     * 处理下单事件
     */
    private void processOrderPlace(MatchEvent event) {
        Order order = event.getOrder();
        if (order == null) {
            log.error("Order is null in ORDER_PLACE event");
            return;
        }
        
        try {
            // 验证订单
            if (!validateOrder(order)) {
                rejectOrder(order, "Invalid order");
                return;
            }
            
            // 尝试撮合
            MatchResult matchResult = orderBook.matchOrder(order);
            
            // 处理撮合结果
            processMatchResult(matchResult, order);
            
        } catch (Exception e) {
            log.error("Error processing order place: {}", order, e);
            rejectOrder(order, "Internal error");
        }
    }
    
    /**
     * 处理撤单事件
     */
    private void processOrderCancel(MatchEvent event) {
        String orderId = event.getOrder().getOrderId();
        
        try {
            Order cancelledOrder = orderBook.cancelOrder(orderId);
            if (cancelledOrder != null) {
                // 发送撤单确认
                OutboundEvent cancelAck = OutboundEvent.createOrderAckEvent(
                        orderId, cancelledOrder.getUserId(), cancelledOrder.getSymbolId(),
                        cancelledOrder.getPrice(), cancelledOrder.getAmount(), shardId);
                outboundBuffer.addEvent(cancelAck);
                
                log.debug("Order cancelled: {}", orderId);
            } else {
                log.warn("Order not found for cancellation: {}", orderId);
            }
            
        } catch (Exception e) {
            log.error("Error processing order cancel: {}", orderId, e);
        }
    }
    
    /**
     * 处理改单事件
     */
    private void processOrderAmend(MatchEvent event) {
        Order order = event.getOrder();
        
        try {
            Order amendedOrder = orderBook.amendOrder(order);
            if (amendedOrder != null) {
                // 发送改单确认
                OutboundEvent amendAck = OutboundEvent.createOrderAckEvent(
                        order.getOrderId(), order.getUserId(), order.getSymbolId(),
                        order.getPrice(), order.getAmount(), shardId);
                outboundBuffer.addEvent(amendAck);
                
                log.debug("Order amended: {}", order.getOrderId());
            } else {
                log.warn("Order not found for amendment: {}", order.getOrderId());
            }
            
        } catch (Exception e) {
            log.error("Error processing order amend: {}", order.getOrderId(), e);
        }
    }
    
    /**
     * 处理快照请求
     */
    private void processSnapshotRequest(MatchEvent event) {
        try {
            // 强制刷新OutboundBuffer
            outboundBuffer.flush();
            
            // 创建快照
            createSnapshot(event.getSnapshotSequence());
            
            log.info("Snapshot created for shard {} with sequence: {}", 
                    shardId, event.getSnapshotSequence());
            
        } catch (Exception e) {
            log.error("Error processing snapshot request", e);
        }
    }
    
    /**
     * 处理强制刷新请求
     */
    private void processFlushRequest(MatchEvent event) {
        try {
            outboundBuffer.flush();
            log.debug("Flush completed for shard {}", shardId);
            
        } catch (Exception e) {
            log.error("Error processing flush request", e);
        }
    }
    
    /**
     * 处理Kafka消息
     */
    private void processKafkaMessage(MatchEvent event) {
        // 这里应该根据实际的消息格式解析并转换为相应的订单事件
        // 示例实现
        log.debug("Processing Kafka message in shard {}", shardId);
    }
    
    /**
     * 验证订单
     */
    private boolean validateOrder(Order order) {
        if (order == null || order.getOrderId() == null || order.getUserId() == null) {
            return false;
        }
        
        if (order.getAmount() == null || order.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
            return false;
        }
        
        if (order.isLimit() && (order.getPrice() == null || order.getPrice().compareTo(BigDecimal.ZERO) <= 0)) {
            return false;
        }
        
        return true;
    }
    
    /**
     * 处理撮合结果
     */
    private void processMatchResult(MatchResult matchResult, Order order) {
        if (matchResult.isRejected()) {
            rejectOrder(order, matchResult.getRejectReason());
            return;
        }
        
        // 处理成交
        if (matchResult.hasTrades()) {
            for (Trade trade : matchResult.getTrades()) {
                // 创建成交事件
                OutboundEvent tradeEvent = OutboundEvent.createTradeEvent(
                        trade.getMakerOrderId(), trade.getTakerOrderId(),
                        trade.getPrice(), trade.getAmount(), order.getSymbolId(), shardId);
                outboundBuffer.addEvent(tradeEvent);
                
                tradeCount.incrementAndGet();
            }
        }
        
        // 处理订单状态
        if (order.isFilled()) {
            // 订单完全成交
            OutboundEvent filledEvent = OutboundEvent.createOrderAckEvent(
                    order.getOrderId(), order.getUserId(), order.getSymbolId(),
                    order.getPrice(), order.getAmount(), shardId);
            outboundBuffer.addEvent(filledEvent);
            
        } else if (order.isPartiallyFilled()) {
            // 订单部分成交
            OutboundEvent partialEvent = OutboundEvent.createOrderAckEvent(
                    order.getOrderId(), order.getUserId(), order.getSymbolId(),
                    order.getPrice(), order.getAmount(), shardId);
            outboundBuffer.addEvent(partialEvent);
            
        } else {
            // 订单未成交，加入订单簿
            orderBook.addOrder(order);
            
            // 发送订单确认
            OutboundEvent ackEvent = OutboundEvent.createOrderAckEvent(
                    order.getOrderId(), order.getUserId(), order.getSymbolId(),
                    order.getPrice(), order.getAmount(), shardId);
            outboundBuffer.addEvent(ackEvent);
        }
    }
    
    /**
     * 拒绝订单
     */
    private void rejectOrder(Order order, String reason) {
        OutboundEvent rejectEvent = OutboundEvent.createOrderRejectEvent(
                order.getOrderId(), reason, shardId);
        outboundBuffer.addEvent(rejectEvent);
        
        rejectCount.incrementAndGet();
        log.warn("Order rejected: {} - {}", order.getOrderId(), reason);
    }
    
    /**
     * 创建快照
     */
    private void createSnapshot(long snapshotSequence) {
        // 这里应该实现快照创建逻辑
        // 包括订单簿状态、已处理序列号等
        log.info("Creating snapshot for shard {} with sequence: {}", shardId, snapshotSequence);
    }
    
    /**
     * 停止撮合引擎
     */
    public void stop() {
        running = false;
        log.info("MatchEngineShard {} stopped", shardId);
    }
    
    /**
     * 获取统计信息
     */
    public ShardStats getStats() {
        return ShardStats.builder()
                .shardId(shardId)
                .processedCount(processedCount.get())
                .tradeCount(tradeCount.get())
                .rejectCount(rejectCount.get())
                .lastProcessedSequence(lastProcessedSequence)
                .build();
    }
    
    /**
     * 撮合引擎统计信息
     */
    @lombok.Data
    @lombok.Builder
    public static class ShardStats {
        private int shardId;
        private long processedCount;
        private long tradeCount;
        private long rejectCount;
        private long lastProcessedSequence;
    }
}
