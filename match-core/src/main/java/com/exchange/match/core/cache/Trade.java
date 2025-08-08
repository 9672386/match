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
}
