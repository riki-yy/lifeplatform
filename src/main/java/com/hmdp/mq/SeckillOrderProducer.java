package com.hmdp.mq;

import com.hmdp.config.RabbitMQConfig;
import com.hmdp.dto.SeckillOrderMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.util.UUID;

/**
 * 秒杀订单MQ生产者
 * 负责发送秒杀订单消息到RabbitMQ
 * 
 * 可靠性保障：
 * 1. Confirm机制：确保消息到达交换机
 * 2. Return机制：确保消息到达队列
 * 3. 消息持久化：确保消息不丢失
 */
@Slf4j
@Component
//实现了两个回调接口
public class SeckillOrderProducer implements RabbitTemplate.ConfirmCallback, RabbitTemplate.ReturnCallback {

    @Autowired
    //生产者发送消息到 RabbitMQ 的核心工具类
    private RabbitTemplate rabbitTemplate;

    /**
     * 初始化回调函数
     * ConfirmCallback 和 ReturnCallback就是为了监听「消息是否到达交换机」「消息是否到达队列」，
     * 且这两个回调是MQ 自动触发
     */
    @PostConstruct
    public void init() {
        //ConfirmCallback（确认回调）：MQ 服务器收到消息并成功路由到交换机后，自动调用这个回调
        //就是传入实例this，本质是函数式接口
        rabbitTemplate.setConfirmCallback(this);
        //ReturnCallback（返回回调）：消息到达交换机，但路由不到队列时（比如队列不存在、路由键错误）
        rabbitTemplate.setReturnCallback(this);

    }







    /**
     * 发送秒杀订单消息
     * 
     * @param message 订单消息
     * @return 是否发送成功
     */
    public boolean sendSeckillOrderMessage(SeckillOrderMessage message) {
        try {
            // 生成消息唯一ID（用于Confirm确认和幂等性）
            String messageId = UUID.randomUUID().toString();
            message.setMessageId(messageId);
            //给每条秒杀订单消息绑定唯一标识，实现「发送的消息」和「MQ 回调通知」的精准关联
            //你给 CorrelationData 传入 messageId（UUID），这个 ID 会和消息绑定；
            //当 MQ 触发 ConfirmCallback（确认消息是否到达交换机）时，会把这个 CorrelationData 回传
            //无论消息发送成功还是失败，MQ 都会触发ConfirmCallback回调并返回CorrelationData
            // —— 核心区别只在回调参数里的ack值（成功 = true，失败 = false）
            CorrelationData correlationData = new CorrelationData(messageId);
            
            // 发送消息（持久化模式）
            //通信异步，不是线程异步
            // 主线程把消息通过 TCP 发送给 MQ 服务器后，无需等待 MQ 返回 “消息入队成功”，直接返回继续执行
            //他就是发消息过去给mq，发完就滚了，继续执行下面代码，然后返回订单号给前端
            rabbitTemplate.convertAndSend(
                    RabbitMQConfig.SECKILL_EXCHANGE, //指定发送到哪个交换机
                    RabbitMQConfig.SECKILL_ROUTING_KEY,//路由键
                    message,

                    //本质是Spring 提供的 MessagePostProcessor 函数式接口的匿名实现，
                    // 核心作用是「发送消息前，对消息进行自定义加工」
                    //
                    msg -> {
                        // 设置消息持久化
                        msg.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                        // 设置消息ID
                        msg.getMessageProperties().setMessageId(messageId);
                        return msg;
                    },

                    correlationData
            );
            
            log.info("【MQ发送】秒杀订单消息已发送，订单ID: {}，消息ID: {}", message.getOrderId(), messageId);
            return true;
        } catch (Exception e) {
            log.error("【MQ发送】秒杀订单消息发送失败，订单ID: {}", message.getOrderId(), e);
            return false;
        }
    }

    /**
     * Confirm回调：消息到达交换机时触发，确认消息是否成功到达交换机
     * 
     * @param correlationData 关联数据
     * @param ack 是否确认
     * @param cause 失败原因
     */

    //这个confirm本来就是ConfirmCallback里的方法吧，只是在这里实现
    @Override
    public void confirm(CorrelationData correlationData, boolean ack, String cause) {
        // 预热消息等特殊情况可能没有correlationData，需要判空
        if (correlationData == null) {
            log.debug("【MQ确认】correlationData为null，可能是预热消息等特殊消息");
            return;
        }
        
        if (ack) {
            log.info("【MQ确认】消息成功到达交换机，消息ID: {}", correlationData.getId());
        } else {
            log.error("【MQ确认】消息到达交换机失败，消息ID: {}，原因: {}", correlationData.getId(), cause);
            // TODO: 消息到达交换机失败，需要记录到数据库人工处理或重试
        }
    }

    /**
     * Return回调：消息到达交换机但未到达队列时触发，（路由失败时触发）
     * 
     * @param message 消息
     * @param replyCode 回复码
     * @param replyText 回复文本
     * @param exchange 交换机
     * @param routingKey 路由键
     */
    @Override
    public void returnedMessage(org.springframework.amqp.core.Message message, 
                                 int replyCode, 
                                 String replyText, 
                                 String exchange, 
                                 String routingKey) {
        log.error("【MQ退回】消息路由失败，消息ID: {}，交换机: {}，路由键: {}，原因: {}",
                message.getMessageProperties().getMessageId(),
                exchange, 
                routingKey, 
                replyText);
        // TODO: 消息路由失败，需要记录到数据库人工处理
    }
}
