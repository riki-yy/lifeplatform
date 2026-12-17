package com.hmdp.config;

import com.hmdp.dto.SeckillOrderMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * RabbitMQ连接预热组件
 * 在应用启动时发送一条特殊的"预热消息"来建立连接
 * 该消息不会被正常消费，仅用于触发连接初始化
 * 
 * 原理：
 * Spring AMQP默认采用懒加载模式，第一次发送消息时才建立连接
 * 通过在启动时发送一条特殊消息，提前建立连接，避免第一次压测慢
 */
@Slf4j
@Component
public class RabbitMQWarmUpRunner implements CommandLineRunner {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Override
    public void run(String... args) {
        try {
            log.info("【RabbitMQ预热】开始发送预热消息，建立RabbitMQ连接...");
            
            // 创建一条特殊的预热消息
            SeckillOrderMessage warmUpMessage = new SeckillOrderMessage();
            warmUpMessage.setOrderId(0L);  // 使用0表示这是预热消息
            warmUpMessage.setUserId(0L);
            warmUpMessage.setVoucherId(0L);
            String messageId = "WARM_UP_MESSAGE_" + System.currentTimeMillis();
            warmUpMessage.setMessageId(messageId);
            
            // 创建CorrelationData，使Confirm回调能正常工作
            CorrelationData correlationData = new CorrelationData(messageId);
            
            // 发送预热消息到队列
            rabbitTemplate.convertAndSend(
                    RabbitMQConfig.SECKILL_EXCHANGE,
                    RabbitMQConfig.SECKILL_ROUTING_KEY,
                    warmUpMessage,
                    correlationData
            );
            
            log.info("【RabbitMQ预热】预热消息发送成功，RabbitMQ连接已建立！");
            
        } catch (Exception e) {
            log.error("【RabbitMQ预热】预热消息发送失败，请检查RabbitMQ服务是否启动", e);
        }
    }
}
