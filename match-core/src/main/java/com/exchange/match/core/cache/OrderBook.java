package com.exchange.match.core.cache;

import com.exchange.match.core.matcher.MatchResult;
import lombok.Builder;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 订单簿
 * 管理特定交易对的买卖订单，支持高性能撮合
 */
@Data
@Slf4j
public class OrderBook {
    
    private final Symbol symbol;
    private final ConcurrentMap<String, Order> orders;
    private final ConcurrentMap<Long, PriceLevel> buyLevels;
    private final ConcurrentMap<Long, PriceLevel> sellLevels;
    
    public OrderBook(Symbol symbol) {
        this.symbol = symbol;
        this.orders = new ConcurrentHashMap<>();
        this.buyLevels = new ConcurrentHashMap<>();
        this.sellLevels = new ConcurrentHashMap<>();
    }
    
    /**
     * 撮合订单
     */
    public MatchResult matchOrder(Order order) {
        try {
            if (order == null) {
                return MatchResult.createRejectedResult("Order is null");
            }
            
            // 验证订单
            if (!validateOrder(order)) {
                return MatchResult.createRejectedResult("Invalid order");
            }
            
            List<Trade> trades = new ArrayList<>();
            
            // 根据订单方向进行撮合
            if (order.getSide() == Order.SIDE_BUY) {
                // 买单撮合卖单
                trades = matchBuyOrder(order);
            } else if (order.getSide() == Order.SIDE_SELL) {
                // 卖单撮合买单
                trades = matchSellOrder(order);
            }
            
            return MatchResult.createTradeResult(trades);
            
        } catch (Exception e) {
            log.error("Error matching order: {}", order.getOrderId(), e);
            return MatchResult.createRejectedResult("Internal error");
        }
    }
    
    /**
     * 添加订单到订单簿
     */
    public void addOrder(Order order) {
        orders.put(order.getOrderId(), order);
        
        // 添加到价格档位
        if (order.getSide() == Order.SIDE_BUY) {
            addToPriceLevel(buyLevels, order);
        } else {
            addToPriceLevel(sellLevels, order);
        }
        
        log.debug("Order added to book: {}", order.getOrderId());
    }
    
    /**
     * 撤销订单
     */
    public Order cancelOrder(String orderId) {
        Order order = orders.remove(orderId);
        if (order != null) {
            // 从价格档位移除
            if (order.getSide() == Order.SIDE_BUY) {
                removeFromPriceLevel(buyLevels, order);
            } else {
                removeFromPriceLevel(sellLevels, order);
            }
            
            order.cancel();
            log.debug("Order cancelled: {}", orderId);
        }
        
        return order;
    }
    
    /**
     * 修改订单
     */
    public Order amendOrder(Order newOrder) {
        Order oldOrder = orders.get(newOrder.getOrderId());
        if (oldOrder != null) {
            // 先撤销旧订单
            cancelOrder(newOrder.getOrderId());
            // 添加新订单
            addOrder(newOrder);
            log.debug("Order amended: {}", newOrder.getOrderId());
            return newOrder;
        }
        
        return null;
    }
    
    /**
     * 撮合买单
     */
    private List<Trade> matchBuyOrder(Order buyOrder) {
        List<Trade> trades = new ArrayList<>();
        
        // 按价格优先、时间优先的顺序撮合
        // 这里简化实现，实际应该使用更高效的数据结构
        for (PriceLevel sellLevel : sellLevels.values()) {
            if (buyOrder.getRemainingAmount().compareTo(BigDecimal.ZERO) <= 0) {
                break;
            }
            
            if (buyOrder.getPrice().compareTo(sellLevel.getPrice()) >= 0) {
                // 可以撮合
                for (Order sellOrder : sellLevel.getOrders()) {
                    if (buyOrder.getRemainingAmount().compareTo(BigDecimal.ZERO) <= 0) {
                        break;
                    }
                    
                    Trade trade = createTrade(buyOrder, sellOrder);
                    if (trade != null) {
                        trades.add(trade);
                        updateOrderAfterTrade(buyOrder, sellOrder, trade);
                    }
                }
            }
        }
        
        return trades;
    }
    
    /**
     * 撮合卖单
     */
    private List<Trade> matchSellOrder(Order sellOrder) {
        List<Trade> trades = new ArrayList<>();
        
        // 按价格优先、时间优先的顺序撮合
        for (PriceLevel buyLevel : buyLevels.values()) {
            if (sellOrder.getRemainingAmount().compareTo(BigDecimal.ZERO) <= 0) {
                break;
            }
            
            if (sellOrder.getPrice().compareTo(buyLevel.getPrice()) <= 0) {
                // 可以撮合
                for (Order buyOrder : buyLevel.getOrders()) {
                    if (sellOrder.getRemainingAmount().compareTo(BigDecimal.ZERO) <= 0) {
                        break;
                    }
                    
                    Trade trade = createTrade(buyOrder, sellOrder);
                    if (trade != null) {
                        trades.add(trade);
                        updateOrderAfterTrade(buyOrder, sellOrder, trade);
                    }
                }
            }
        }
        
        return trades;
    }
    
    /**
     * 创建成交记录
     */
    private Trade createTrade(Order buyOrder, Order sellOrder) {
        BigDecimal tradePrice = sellOrder.getPrice(); // 卖单价格
        BigDecimal tradeAmount = buyOrder.getRemainingAmount().min(sellOrder.getRemainingAmount());
        
        if (tradeAmount.compareTo(BigDecimal.ZERO) <= 0) {
            return null;
        }
        
        return Trade.builder()
                .tradeId(generateTradeId())
                .symbolId(symbol.getSymbolId())
                .price(tradePrice)
                .amount(tradeAmount)
                .buyOrderId(buyOrder.getOrderId())
                .sellOrderId(sellOrder.getOrderId())
                .makerOrderId(sellOrder.getOrderId()) // 卖单为Maker
                .takerOrderId(buyOrder.getOrderId())  // 买单为Taker
                .timestamp(System.currentTimeMillis())
                .build();
    }
    
    /**
     * 更新订单成交后的状态
     */
    private void updateOrderAfterTrade(Order buyOrder, Order sellOrder, Trade trade) {
        buyOrder.updateFilledAmount(trade.getAmount());
        sellOrder.updateFilledAmount(trade.getAmount());
        
        // 如果订单完全成交，从订单簿移除
        if (buyOrder.isFilled()) {
            orders.remove(buyOrder.getOrderId());
            removeFromPriceLevel(buyLevels, buyOrder);
        }
        
        if (sellOrder.isFilled()) {
            orders.remove(sellOrder.getOrderId());
            removeFromPriceLevel(sellLevels, sellOrder);
        }
    }
    
    /**
     * 添加订单到价格档位
     */
    private void addToPriceLevel(ConcurrentMap<Long, PriceLevel> levels, Order order) {
        long priceKey = order.getPrice().longValue();
        levels.computeIfAbsent(priceKey, k -> new PriceLevel(order.getPrice())).addOrder(order);
    }
    
    /**
     * 从价格档位移除订单
     */
    private void removeFromPriceLevel(ConcurrentMap<Long, PriceLevel> levels, Order order) {
        long priceKey = order.getPrice().longValue();
        PriceLevel level = levels.get(priceKey);
        if (level != null) {
            level.removeOrder(order);
            if (level.isEmpty()) {
                levels.remove(priceKey);
            }
        }
    }
    
    /**
     * 验证订单
     */
    private boolean validateOrder(Order order) {
        return order != null && order.getOrderId() != null && 
               order.getAmount() != null && order.getAmount().compareTo(BigDecimal.ZERO) > 0;
    }
    
    /**
     * 生成成交ID
     */
    private String generateTradeId() {
        return "T" + System.currentTimeMillis() + "_" + System.nanoTime();
    }
    
    // 订单方向常量
    public static final int SIDE_BUY = 1;
    public static final int SIDE_SELL = 2;
}
