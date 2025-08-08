package com.exchange.match.core.cache;

import lombok.Data;
import lombok.Builder;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

/**
 * 成交记录
 */
@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class Trade {
    // 成交ID
    private String tradeId;
    
    // 交易对ID
    private Long symbolId;
    
    // 成交价格
    private BigDecimal price;
    
    // 成交数量
    private BigDecimal amount;
    
    // 买单订单ID
    private String buyOrderId;
    
    // 卖单订单ID
    private String sellOrderId;
    
    // 成交时间戳
    private long timestamp;
    
    // Maker订单ID
    private String makerOrderId;
    
    // Taker订单ID
    private String takerOrderId;
    
    /**
     * 检查是否完全成交
     */
    public boolean isFullyFilled() {
        // 这里需要根据具体业务逻辑判断
        return true; // 简化实现
    }
    
    /**
     * 检查是否部分成交
     */
    public boolean isPartiallyFilled() {
        // 这里需要根据具体业务逻辑判断
        return false; // 简化实现
    }
    
    /**
     * 获取Maker订单ID
     */
    public String getMakerOrderId() {
        return makerOrderId != null ? makerOrderId : buyOrderId;
    }
    
    /**
     * 获取Taker订单ID
     */
    public String getTakerOrderId() {
        return takerOrderId != null ? takerOrderId : sellOrderId;
    }
}
