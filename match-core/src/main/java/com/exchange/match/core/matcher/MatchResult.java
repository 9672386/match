package com.exchange.match.core.matcher;

import com.exchange.match.core.cache.Trade;
import lombok.Data;
import lombok.Builder;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 撮合结果
 * 表示订单撮合的结果，包括成交记录和拒绝原因
 */
@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class MatchResult {
    
    // 是否被拒绝
    private boolean rejected;
    
    // 拒绝原因
    private String rejectReason;
    
    // 成交记录列表
    private List<Trade> trades;
    
    // 是否完全成交
    private boolean fullyFilled;
    
    // 是否部分成交
    private boolean partiallyFilled;
    
    /**
     * 检查是否有成交
     */
    public boolean hasTrades() {
        return trades != null && !trades.isEmpty();
    }
    
    /**
     * 获取成交数量
     */
    public int getTradeCount() {
        return trades != null ? trades.size() : 0;
    }
    
    /**
     * 创建拒绝结果
     */
    public static MatchResult createRejectedResult(String reason) {
        return MatchResult.builder()
                .rejected(true)
                .rejectReason(reason)
                .build();
    }
    
    /**
     * 创建成交结果
     */
    public static MatchResult createTradeResult(List<Trade> trades) {
        return MatchResult.builder()
                .rejected(false)
                .trades(trades)
                .fullyFilled(trades != null && trades.stream().allMatch(Trade::isFullyFilled))
                .partiallyFilled(trades != null && trades.stream().anyMatch(Trade::isPartiallyFilled))
                .build();
    }
    
    /**
     * 创建空结果（无成交）
     */
    public static MatchResult createEmptyResult() {
        return MatchResult.builder()
                .rejected(false)
                .fullyFilled(false)
                .partiallyFilled(false)
                .build();
    }
}
