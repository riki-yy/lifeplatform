package com.hmdp.config;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * RabbitMQ配置类
 * 定义交换机、队列、绑定关系
 */
@Configuration
public class RabbitMQConfig {

    /**
     * 秒杀订单交换机名称 一般在MQ中可以定义多个交换机
     */
    public static final String SECKILL_EXCHANGE = "seckill.exchange";
    
    /**
     * 秒杀订单队列名称
     */
    public static final String SECKILL_QUEUE = "seckill.queue";
    
    /**
     * 秒杀订单路由键
     */
    public static final String SECKILL_ROUTING_KEY = "seckill.order";

    /**
     * 声明交换机（持久化）
     * 使用Direct类型交换机，精确匹配路由键
     * 第一个参数是持久化，是针对交换机
     */
    @Bean
    public DirectExchange seckillExchange() {
        return new DirectExchange(SECKILL_EXCHANGE, true, false);
    }

    /**
     * 声明队列（持久化）
     * durable: true 表示队列持久化，重启后队列不丢失
     */
    @Bean
    public Queue seckillQueue() {
        return QueueBuilder.durable(SECKILL_QUEUE)
                // 设置死信交换机（处理失败消息）
                .withArgument("x-dead-letter-exchange", "seckill.dlx.exchange")
                .withArgument("x-dead-letter-routing-key", "seckill.dlx.key")
                // 设置消息TTL（10分钟未消费进入死信队列）
                .withArgument("x-message-ttl", 600000)
                .build();
    }

    /**
     * 绑定队列到交换机
     */
    @Bean
    public Binding seckillBinding() {
        return BindingBuilder.bind(seckillQueue())
                .to(seckillExchange())
                .with(SECKILL_ROUTING_KEY);
    }

    // ==================== 死信队列配置 ====================
    
    /**
     * 死信交换机
     */
    @Bean
    public DirectExchange seckillDlxExchange() {
        return new DirectExchange("seckill.dlx.exchange", true, false);
    }

    /**
     * 死信队列
     */
    @Bean
    public Queue seckillDlxQueue() {
        return QueueBuilder.durable("seckill.dlx.queue").build();
    }

    /**
     * 死信绑定
     */
    @Bean
    public Binding seckillDlxBinding() {
        return BindingBuilder.bind(seckillDlxQueue())
                .to(seckillDlxExchange())
                .with("seckill.dlx.key");
    }
}
