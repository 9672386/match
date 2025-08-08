package com.exchange.match.core.cache;

import lombok.Data;
import lombok.Builder;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.concurrent.atomic.AtomicLong;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class Order {
    // 订单号
    private String orderId;
    // 用户ID
    private String userId;
    // 交易对ID
    private Long symbolId;
    // 价格
    private BigDecimal price;
    // 数量
    private BigDecimal amount;
    // 已成交数量
    private BigDecimal filledAmount;
    // 订单方向 (1: 买入, 2: 卖出)
    private Integer side;
    // 订单类型 (1: 市价单, 2: 限价单, 3: IOC, 4: FOK, 5: GTC)
    private Integer orderType;
    // 订单状态 (1: 待处理, 2: 部分成交, 3: 完全成交, 4: 已取消, 5: 已拒绝, 6: 已过期)
    private Integer status;
    // 时间戳
    private long timestamp;
    // 客户端订单ID
    private String clientOrderId;
    // 序列号，用于时间优先排序
    private long sequence;
    // 过期时间（毫秒）
    private long expireTime;
    // 最小成交数量（FOK订单使用）
    private BigDecimal minFillAmount;
    // 是否允许部分成交
    private Boolean allowPartialFill;
    // maker 手续费费率
    private BigDecimal makerRate;
    // taker 手续费费率
    private BigDecimal takerRate;

    // 原子操作计数器
    private static final AtomicLong SEQUENCE_GENERATOR = new AtomicLong(0);
    
    // 订单类型常量
    public static final int ORDER_TYPE_MARKET = 1;    // 市价单
    public static final int ORDER_TYPE_LIMIT = 2;     // 限价单
    public static final int ORDER_TYPE_IOC = 3;       // Immediate or Cancel
    public static final int ORDER_TYPE_FOK = 4;       // Fill or Kill
    public static final int ORDER_TYPE_GTC = 5;       // Good Till Cancel
    
    // 订单方向常量
    public static final int SIDE_BUY = 1;            // 买入
    public static final int SIDE_SELL = 2;           // 卖出
    
    // 订单状态常量
    public static final int STATUS_PENDING = 1;       // 待处理
    public static final int STATUS_PARTIAL = 2;       // 部分成交
    public static final int STATUS_FILLED = 3;        // 完全成交
    public static final int STATUS_CANCELLED = 4;     // 已取消
    public static final int STATUS_REJECTED = 5;      // 已拒绝
    public static final int STATUS_EXPIRED = 6;       // 已过期
    
    /**
     * 生成全局唯一的序列号
     */
    public static long generateSequence() {
        return SEQUENCE_GENERATOR.incrementAndGet();
    }
    
    /**
     * 检查订单是否完全成交
     */
    public boolean isFilled() {
        if (filledAmount == null || amount == null) {
            return false;
        }
        return filledAmount.compareTo(amount) >= 0;
    }
    
    /**
     * 检查订单是否部分成交
     */
    public boolean isPartiallyFilled() {
        if (filledAmount == null) {
            return false;
        }
        return filledAmount.compareTo(BigDecimal.ZERO) > 0 && !isFilled();
    }
    
    /**
     * 获取剩余未成交数量
     */
    public BigDecimal getRemainingAmount() {
        if (amount == null) {
            return BigDecimal.ZERO;
        }
        if (filledAmount == null) {
            return amount;
        }
        return amount.subtract(filledAmount);
    }
    
    /**
     * 更新已成交数量
     */
    public void updateFilledAmount(BigDecimal tradeAmount) {
        if (this.filledAmount == null) {
            this.filledAmount = BigDecimal.ZERO;
        }
        this.filledAmount = this.filledAmount.add(tradeAmount);
        if (isFilled()) {
            this.status = STATUS_FILLED; // 完全成交
        } else if (isPartiallyFilled()) {
            this.status = STATUS_PARTIAL; // 部分成交
        }
    }
    
    /**
     * 检查是否为IOC订单
     */
    public boolean isIOC() {
        return orderType != null && orderType == ORDER_TYPE_IOC;
    }
    
    /**
     * 检查是否为FOK订单
     */
    public boolean isFOK() {
        return orderType != null && orderType == ORDER_TYPE_FOK;
    }
    
    /**
     * 检查是否为市价单
     */
    public boolean isMarket() {
        return orderType != null && orderType == ORDER_TYPE_MARKET;
    }
    
    /**
     * 检查是否为限价单
     */
    public boolean isLimit() {
        return orderType != null && orderType == ORDER_TYPE_LIMIT;
    }
    
    /**
     * 检查订单是否已过期
     */
    public boolean isExpired() {
        if (expireTime <= 0) {
            return false;
        }
        return System.currentTimeMillis() > expireTime;
    }
    
    /**
     * 检查是否允许部分成交
     */
    public boolean allowsPartialFill() {
        if (allowPartialFill != null) {
            return allowPartialFill;
        }
        // 默认规则：IOC和FOK不允许部分成交
        return !isIOC() && !isFOK();
    }
    
    /**
     * 检查FOK订单是否满足最小成交数量要求
     */
    public boolean satisfiesMinFillAmount(BigDecimal fillAmount) {
        if (!isFOK() || minFillAmount == null) {
            return true;
        }
        return fillAmount.compareTo(minFillAmount) >= 0;
    }
    
    /**
     * 设置订单为已取消状态
     */
    public void cancel() {
        this.status = STATUS_CANCELLED;
    }
    
    /**
     * 设置订单为已拒绝状态
     */
    public void reject() {
        this.status = STATUS_REJECTED;
    }
    
    /**
     * 设置订单为已过期状态
     */
    public void expire() {
        this.status = STATUS_EXPIRED;
    }
    
    /**
     * 获取订单类型描述
     */
    public String getOrderTypeDescription() {
        if (orderType == null) {
            return "UNKNOWN";
        }
        switch (orderType) {
            case ORDER_TYPE_MARKET: return "MARKET";
            case ORDER_TYPE_LIMIT: return "LIMIT";
            case ORDER_TYPE_IOC: return "IOC";
            case ORDER_TYPE_FOK: return "FOK";
            case ORDER_TYPE_GTC: return "GTC";
            default: return "UNKNOWN";
        }
    }
    
    /**
     * 获取订单状态描述
     */
    public String getStatusDescription() {
        if (status == null) {
            return "UNKNOWN";
        }
        switch (status) {
            case STATUS_PENDING: return "PENDING";
            case STATUS_PARTIAL: return "PARTIAL";
            case STATUS_FILLED: return "FILLED";
            case STATUS_CANCELLED: return "CANCELLED";
            case STATUS_REJECTED: return "REJECTED";
            case STATUS_EXPIRED: return "EXPIRED";
            default: return "UNKNOWN";
        }
    }
}
