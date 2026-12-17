package com.hmdp.mq;

import com.hmdp.dto.SeckillOrderMessage;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.rabbitmq.client.Channel;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * 秒杀订单MQ消费者
 * 采用"一判二锁三更新"设计实现接口幂等
 * 
 * 一判：判断消息是否已处理（Redis幂等性校验）
 * 二锁：获取Redisson分布式锁（防止并发冲突）
 * 三更新：扣减库存 + 创建订单（数据库操作）
 */
@Slf4j
@Component
public class SeckillOrderConsumer {

    @Autowired
    private IVoucherOrderService voucherOrderService;
    
    @Autowired
    private ISeckillVoucherService seckillVoucherService;
    
    @Autowired
    private RedissonClient redissonClient;
    
    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    /**
     * 消息ID在Redis中的前缀（一判：幂等性判断）
     */
    private static final String MESSAGE_ID_PREFIX = "mq:message:id:";
    
    /**
     * 订单处理状态前缀
     */
    private static final String ORDER_STATUS_PREFIX = "seckill:order:info:";
    
    /**
     * 分布式锁前缀（二锁：并发控制）
     */
    private static final String LOCK_PREFIX = "lock:order:create:";

    /**
     * 消费秒杀订单消息
     * 一判二锁三更新流程：
     * 1. 判：Redis判断消息是否已处理（幂等性）
     * 2. 锁：获取Redisson分布式锁（防并发）
     * 3. 更新：扣库存 + 创建订单（原子操作）
     * 
     * @param message 订单消息
     * @param channel 通道
     * @param mqMessage MQ消息
     */
    //MQ 不会 “自动消费” 消息，而是「消费者主动监听队列」， MQ 本身只是消息中间件，负责存储、转发消息，不负责业务并发逻辑
    // 当队列有新消息时，MQ 会把消息推送给消费者，触发消费者的处理方法
    //让这个方法自动监听指定的 RabbitMQ 队列，一有消息就自动执行。
    //// 核心注解：注册监听 seckill.order.queue 队列
    //MQ 一旦有消息，推 / 投递给消费者。
    //消息到达你的 JVM 后，
    //Spring 底层的线程池（由 @RabbitListener 创建）
    //调用你的消费方法。

    @RabbitListener(queues = "seckill.queue")
    //SeckillOrderMessage message（业务消息体）
    //参数 2：Channel channel（MQ 通信通道）
    //这是 RabbitMQ 的 Channel（信道）对象，
    // 是消费者和 MQ 服务器通信的 “专用通道”，核心作用是手动确认消息、拒绝消息、重回队列等。
    //参数 3：Message mqMessage（MQ 原始消息对象），MQ 框架的原始消息属性（框架定义的）



    public void handleSeckillOrder(SeckillOrderMessage message, 
                                    Channel channel, 
                                    Message mqMessage) throws IOException {
        //mqMessage相当于消息头，拿到deliveryTag，用于表示当前消息是哪条消息 以及确认
        //message相当于消息体，里面是业务数据
        // RabbitMQ 给每条投递到消费者的消息分配的唯一标识，
        // 核心作用是「让消费者精准告诉 MQ：我确认 / 拒绝的是哪一条消息」
        long deliveryTag = mqMessage.getMessageProperties().getDeliveryTag();
        // 是生产者发送消息时生成的业务唯一ID（UUID）
        String messageId = message.getMessageId();
        Long orderId = message.getOrderId();
        Long userId = message.getUserId();
        Long voucherId = message.getVoucherId();
        
        // ==================== 特殊处理：跳过预热消息 ====================
        // 预热消息的orderId为0，用于在应用启动时建立RabbitMQ连接
        // 这类消息不需要被正常消费，直接ACK确认即可
        if (orderId != null && orderId == 0L) {
            log.info("【预热消息】检测到预热消息，跳过处理，messageId={}", messageId);
            channel.basicAck(deliveryTag, false);
            return;
        }
        
        log.info("【MQ消费】开始处理订单，orderId={}，userId={}，voucherId={}", orderId, userId, voucherId);
        
        try {
            // ==================== 一判：幂等性判断 ====================
            //起到
            //快速过滤
            //“一判”的核心价值是前置过滤已处理消息，避免无意义的锁竞争和MQ投递。
            // 而“锁失败时检查”只能处理“消息已处理但锁已释放”的场景，
            // 无法覆盖“消息已处理但其他消费者仍尝试竞争锁”的情况
            if (isMessageProcessed(messageId)) {
                log.warn("【一判】消息已处理过，跳过处理，messageId={}", messageId);
                //basicAck(deliveryTag, false) 里的 false 是「单条确认」的标识（只确认当前 deliveryTag 的消息），
                //调用这个方法的瞬间，确认指令就会通过 Channel 发送给 MQ，
                // MQ 收到后立刻标记这条消息为 “已处理” 并删除。
                //“标记消息已处理” 的核心是 basicAck 这个指令本身
                channel.basicAck(deliveryTag, false);
                return;
            }
            
            // ==================== 二锁：获取分布式锁 ====================
            //同一条消息会被 MQ 多次投递，或多个消费者先后拿到同一条消息，所以就会抢锁
            //当前消费者拿到了订单消息，但没拿到该订单的分布式锁，无权处理，就放回消息队列，会再次被投递给消费者
            //直到有一个线程处理完了这个订单，然后basicAck，然后消息队列把这个消息从队列中删了才算是真处理完了

            String lockKey = LOCK_PREFIX + orderId;
            //每个订单对应一个分布式锁，用于防止多个消费者同时处理同一个订单的请求
            RLock lock = redissonClient.getLock(lockKey);

            //尝试获取锁：最多等3秒，拿到锁后持有10秒
            boolean isLock = lock.tryLock(3, 10, TimeUnit.SECONDS);
            if (!isLock) {
                log.error("【二锁】获取锁失败，orderId={}", orderId);

                // 获取锁失败，拒绝消息并将本条消息重新入队
                channel.basicNack(deliveryTag, false, true);
                return;
            }
            
            try {
                // 再次检查幂等性（防止获取锁期间被其他线程处理）
                //读和写都在锁内，保证原子操作
                if (isMessageProcessed(messageId)) {
                    log.warn("【一判-二次检查】消息已处理过，跳过处理，messageId={}", messageId);
                    channel.basicAck(deliveryTag, false);
                    return;
                }
                
                // ==================== 三更新：业务处理 ====================
                boolean success = processOrder(message);



                if (success) { //扣减库存和创建订单成功
                    // 标记消息已处理
                    markMessageProcessed(messageId, orderId);
                    // 确认消息
                    channel.basicAck(deliveryTag, false);
                    log.info("【三更新】订单处理成功，orderId={}", orderId);
                } else {
                    // 业务处理失败，进入死信队列人工处理
                    //这是processOrder正常执行完毕了，有返回值，只是业务上的失败
                    channel.basicNack(deliveryTag, false, false);



                    log.error("【三更新】订单处理失败，进入死信队列，orderId={}", orderId);
                }
                
            } finally {
                // 释放锁
                if (lock.isHeldByCurrentThread()) {
                    lock.unlock();
                }
            }
        //运行时的异常
        } catch (Exception e) {
            log.error("【MQ消费】处理订单异常，orderId={}，messageId={}", orderId, messageId, e);
            
            // 判断是否是重复消费异常（数据库唯一索引冲突）
            if (e.getMessage() != null && e.getMessage().contains("Duplicate entry")) {
                log.warn("【异常处理】订单已存在，标记为已处理，orderId={}", orderId);
                markMessageProcessed(messageId, orderId);
                channel.basicAck(deliveryTag, false);
                return;
            }
            
            // 其他异常，比如数据库异常、网络异常等，拒绝消息并进入死信队列
            //第三个参数是 是否放回原队列，这里是不放回了。
            channel.basicNack(deliveryTag, false, false);
        }
    }

    /**
     * 一判：判断消息是否已处理（幂等性校验）
     * 使用Redis Setnx实现分布式幂等
     * 
     * @param messageId 消息ID
     * @return true-已处理，false-未处理
     */
    private boolean isMessageProcessed(String messageId) {
        // 检查 Redis 中是否存在 mq:message:id:{messageId} 这个 key
        //如果存在 → 说明之前已经处理过这条消息 → 直接 ACK 确认，不再处理
        String key = MESSAGE_ID_PREFIX + messageId;
        return Boolean.TRUE.equals(stringRedisTemplate.hasKey(key));

    }



    /**
     * 标记消息已处理
     * 
     * @param messageId 消息ID
     * @param orderId 订单ID
     */

    //标记消息已处理，在订单成功处理后调用。
    private void markMessageProcessed(String messageId, Long orderId) {
        String key = MESSAGE_ID_PREFIX + messageId;
        stringRedisTemplate.opsForValue().set(key, orderId.toString(), 1, TimeUnit.DAYS);
    }

    /**
     * 三更新：处理订单（扣减库存 + 创建订单）
     * 在事务中执行，保证原子性
     * 
     * @param message 订单消息
     * @return true-成功，false-失败
     */
    @Transactional(rollbackFor = Exception.class)
    public boolean processOrder(SeckillOrderMessage message) {
        Long userId = message.getUserId();
        Long voucherId = message.getVoucherId();
        Long orderId = message.getOrderId();
        
        try {
            // 1. 再次检查是否已购买（数据库层面防重）唯一索引
            int count = voucherOrderService.query()
                    .eq("user_id", userId)
                    .eq("voucher_id", voucherId)
                    .count();
            
            if (count > 0) {
                log.warn("【三更新】用户已购买过，跳过处理，userId={}，voucherId={}", userId, voucherId);
                //解决了数据库操作和唯一消息之间出现了中断的问题 因为已经插入过了所以之间返回真
                return true; // 已购买视为成功（幂等）
            }
            
            // 2. 扣减库存（乐观锁）
            boolean success = seckillVoucherService.update()
                    .setSql("stock = stock - 1")
                    .eq("voucher_id", voucherId)
                    .gt("stock", 0) // 乐观锁：库存大于0才能扣减
                    .update();
            
            if (!success) {
                log.error("【三更新】扣减库存失败，库存不足，voucherId={}", voucherId);
                return false;
            }
            
            // 3. 创建订单
            VoucherOrder voucherOrder = new VoucherOrder();
            voucherOrder.setId(orderId);
            voucherOrder.setUserId(userId);
            voucherOrder.setVoucherId(voucherId);
            // 联合唯一索引：用户+优惠券id
            voucherOrderService.save(voucherOrder);
            
            log.info("【三更新】订单创建成功，orderId={}，userId={}，voucherId={}", 
                    orderId, userId, voucherId);
            return true;
            
        } catch (Exception e) {
            log.error("【三更新】处理订单异常，orderId={}", orderId, e);
            throw e; // 抛出异常，触发事务回滚
        }


    }
}
