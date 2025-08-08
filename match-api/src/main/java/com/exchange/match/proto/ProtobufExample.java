package com.exchange.match.proto;

import com.exchange.match.proto.Order;
import com.exchange.match.proto.OrderSide;
import com.exchange.match.proto.OrderType;
import com.exchange.match.proto.OrderStatus;
import com.exchange.match.proto.Trade;
import com.exchange.match.proto.MarketDepth;
import com.exchange.match.proto.PriceLevel;

import java.util.Arrays;

/**
 * Protobuf 使用示例
 * 演示如何创建、序列化和反序列化 Protobuf 消息
 */
public class ProtobufExample {

    public static void main(String[] args) {
        // 示例1：创建订单
        createOrderExample();
        
        // 示例2：创建成交记录
        createTradeExample();
        
        // 示例3：创建市场深度
        createMarketDepthExample();
        
        // 示例4：序列化和反序列化
        serializationExample();
    }

    /**
     * 创建订单示例
     */
    public static void createOrderExample() {
        System.out.println("=== 创建订单示例 ===");
        
        Order order = Order.newBuilder()
                .setOrderId("order_123456")
                .setUserId("user_789")
                .setSymbol("BTC/USDT")
                .setOrderType(OrderType.LIMIT)
                .setSide(OrderSide.BUY)
                .setQuantity(1.5)
                .setPrice(50000.0)
                .setStatus(OrderStatus.PENDING)
                .setFilledQuantity(0.0)
                .setAveragePrice(0.0)
                .setTimestamp(System.currentTimeMillis())
                .setClientOrderId("client_123")
                .build();

        System.out.println("订单ID: " + order.getOrderId());
        System.out.println("用户ID: " + order.getUserId());
        System.out.println("交易对: " + order.getSymbol());
        System.out.println("订单类型: " + order.getOrderType());
        System.out.println("订单方向: " + order.getSide());
        System.out.println("数量: " + order.getQuantity());
        System.out.println("价格: " + order.getPrice());
        System.out.println("状态: " + order.getStatus());
        System.out.println();
    }

    /**
     * 创建成交记录示例
     */
    public static void createTradeExample() {
        System.out.println("=== 创建成交记录示例 ===");
        
        Trade trade = Trade.newBuilder()
                .setTradeId("trade_123456")
                .setOrderId("order_123456")
                .setSymbol("BTC/USDT")
                .setSide(OrderSide.BUY)
                .setQuantity(0.5)
                .setPrice(50000.0)
                .setTimestamp(System.currentTimeMillis())
                .setMakerOrderId("maker_order_123")
                .setTakerOrderId("taker_order_456")
                .build();

        System.out.println("成交ID: " + trade.getTradeId());
        System.out.println("订单ID: " + trade.getOrderId());
        System.out.println("交易对: " + trade.getSymbol());
        System.out.println("成交方向: " + trade.getSide());
        System.out.println("成交数量: " + trade.getQuantity());
        System.out.println("成交价格: " + trade.getPrice());
        System.out.println("挂单订单ID: " + trade.getMakerOrderId());
        System.out.println("吃单订单ID: " + trade.getTakerOrderId());
        System.out.println();
    }

    /**
     * 创建市场深度示例
     */
    public static void createMarketDepthExample() {
        System.out.println("=== 创建市场深度示例 ===");
        
        // 创建买单深度
        PriceLevel bid1 = PriceLevel.newBuilder()
                .setPrice(49999.0)
                .setQuantity(1.2)
                .build();
        
        PriceLevel bid2 = PriceLevel.newBuilder()
                .setPrice(49998.0)
                .setQuantity(2.5)
                .build();

        // 创建卖单深度
        PriceLevel ask1 = PriceLevel.newBuilder()
                .setPrice(50001.0)
                .setQuantity(0.8)
                .build();
        
        PriceLevel ask2 = PriceLevel.newBuilder()
                .setPrice(50002.0)
                .setQuantity(1.5)
                .build();

        MarketDepth marketDepth = MarketDepth.newBuilder()
                .setSymbol("BTC/USDT")
                .addAllBids(Arrays.asList(bid1, bid2))
                .addAllAsks(Arrays.asList(ask1, ask2))
                .setTimestamp(System.currentTimeMillis())
                .build();

        System.out.println("交易对: " + marketDepth.getSymbol());
        System.out.println("买单深度数量: " + marketDepth.getBidsCount());
        System.out.println("卖单深度数量: " + marketDepth.getAsksCount());
        
        System.out.println("买单深度:");
        for (PriceLevel bid : marketDepth.getBidsList()) {
            System.out.println("  价格: " + bid.getPrice() + ", 数量: " + bid.getQuantity());
        }
        
        System.out.println("卖单深度:");
        for (PriceLevel ask : marketDepth.getAsksList()) {
            System.out.println("  价格: " + ask.getPrice() + ", 数量: " + ask.getQuantity());
        }
        System.out.println();
    }

    /**
     * 序列化和反序列化示例
     */
    public static void serializationExample() {
        System.out.println("=== 序列化和反序列化示例 ===");
        
        // 创建原始订单
        Order originalOrder = Order.newBuilder()
                .setOrderId("order_serialization_test")
                .setUserId("user_test")
                .setSymbol("ETH/USDT")
                .setOrderType(OrderType.MARKET)
                .setSide(OrderSide.SELL)
                .setQuantity(10.0)
                .setPrice(0.0) // 市价单价格为0
                .setStatus(OrderStatus.PENDING)
                .setTimestamp(System.currentTimeMillis())
                .build();

        System.out.println("原始订单: " + originalOrder.getOrderId());

        try {
            // 序列化为字节数组
            byte[] orderBytes = originalOrder.toByteArray();
            System.out.println("序列化后的字节数组长度: " + orderBytes.length + " bytes");

            // 从字节数组反序列化
            Order deserializedOrder = Order.parseFrom(orderBytes);
            System.out.println("反序列化后的订单ID: " + deserializedOrder.getOrderId());
            System.out.println("订单信息是否一致: " + originalOrder.equals(deserializedOrder));

            // 序列化为 JSON 格式（需要 protobuf-java-util 依赖）
            String jsonString = com.google.protobuf.util.JsonFormat.printer().print(originalOrder);
            System.out.println("JSON 格式:");
            System.out.println(jsonString);

        } catch (Exception e) {
            System.err.println("序列化/反序列化过程中发生错误: " + e.getMessage());
            e.printStackTrace();
        }
    }
}
