package com.exchange.match.core.cache;

import lombok.Data;
import lombok.Builder;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class Symbol {
    private Long symbolId;
    private String symbolName;
    private String baseCurrency;
    private String quoteCurrency;
    private Integer status;
    
    /**
     * 获取交易对ID
     */
    public Long getSymbolId() {
        return symbolId;
    }
}
