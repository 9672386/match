package com.exchange.match.core.cache;

import lombok.Data;
import lombok.Builder;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * 价格档位，管理同一价格下的订单队列
 * 使用时间优先的队列结构
 */
@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class PriceLevel {
    // 价格
    private BigDecimal price;
    
    // 该价格档位的总数量
    private AtomicReference<BigDecimal> totalAmount;
    
    // 订单队列（时间优先）
    private ConcurrentLinkedQueue<Order> orders;
    
    // 读写锁，保护价格档位的修改
    private ReadWriteLock lock;
    
    // 初始化
    public PriceLevel(BigDecimal price) {
        this.price = price;
        this.totalAmount = new AtomicReference<>(BigDecimal.ZERO);
        this.orders = new ConcurrentLinkedQueue<>();
        this.lock = new ReentrantReadWriteLock();
    }
    
    /**
     * 添加订单到价格档位
     */
    public void addOrder(Order order) {
        lock.writeLock().lock();
        try {
            orders.offer(order);
            updateTotalAmount();
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * 移除订单
     */
    public boolean removeOrder(Order order) {
        lock.writeLock().lock();
        try {
            boolean removed = orders.remove(order);
            if (removed) {
                updateTotalAmount();
            }
            return removed;
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * 获取第一个订单（时间最早的）
     */
    public Order peekFirstOrder() {
        lock.readLock().lock();
        try {
            return orders.peek();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * 获取并移除第一个订单
     */
    public Order pollFirstOrder() {
        lock.writeLock().lock();
        try {
            Order order = orders.poll();
            if (order != null) {
                updateTotalAmount();
            }
            return order;
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * 更新总数量
     */
    private void updateTotalAmount() {
        BigDecimal total = BigDecimal.ZERO;
        for (Order order : orders) {
            if (order.getStatus() != 4) { // 非已取消状态
                total = total.add(order.getRemainingAmount());
            }
        }
        totalAmount.set(total);
    }
    
    /**
     * 获取总数量
     */
    public BigDecimal getTotalAmount() {
        return totalAmount.get();
    }
    
    /**
     * 检查价格档位是否为空
     */
    public boolean isEmpty() {
        lock.readLock().lock();
        try {
            return orders.isEmpty();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * 获取订单数量
     */
    public int getOrderCount() {
        lock.readLock().lock();
        try {
            return orders.size();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * 获取所有订单
     */
    public ConcurrentLinkedQueue<Order> getOrders() {
        lock.readLock().lock();
        try {
            return new ConcurrentLinkedQueue<>(orders);
        } finally {
            lock.readLock().unlock();
        }
    }
}
