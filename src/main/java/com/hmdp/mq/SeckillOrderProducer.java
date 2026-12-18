package com.hmdp.mq;

import com.hmdp.benchmark.RootCauseProbe;
import com.hmdp.config.RabbitMQConfig;
import com.hmdp.dto.SeckillOrderMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.util.UUID;

@Slf4j
@Component
public class SeckillOrderProducer {
    private final RabbitTemplate rabbitTemplate;
    private final RootCauseProbe rootCauseProbe;

    public SeckillOrderProducer(RabbitTemplate rabbitTemplate, ObjectProvider<RootCauseProbe> probe) {
        this.rabbitTemplate = rabbitTemplate;
        this.rootCauseProbe = probe.getIfAvailable();
    }

    @PostConstruct
    public void init() {
        rabbitTemplate.setMandatory(true);
        rabbitTemplate.setReturnCallback((message, code, reason, exchange, route) ->
                log.debug("秒杀消息退回 messageId={} exchange={} routingKey={} reason={}",
                        message.getMessageProperties().getMessageId(), exchange, route, reason));
        rabbitTemplate.setConfirmCallback((data, ack, cause) -> {
            if (data instanceof Attempt) {
                Attempt attempt = (Attempt) data;
                // Spring Rabbit 2.2 sets the correlated returned message before delivering the confirm.
                attempt.confirmed.accept(attempt, ack, cause);
            }
        });
    }

    Attempt newAttempt(SeckillOrderMessage message, String originalJson, Confirmation confirmed) {
        return new Attempt(UUID.randomUUID().toString(), message.getMessageId(), originalJson, confirmed);
    }

    void sendSeckillOrderMessage(SeckillOrderMessage message, Attempt attempt) {
        try {
            if (rootCauseProbe != null) {
                rootCauseProbe.begin(attempt);
            }
            rabbitTemplate.convertAndSend(RabbitMQConfig.SECKILL_EXCHANGE, RabbitMQConfig.SECKILL_ROUTING_KEY,
                    message, outbound -> {
                        outbound.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                        outbound.getMessageProperties().setMessageId(attempt.messageId);
                        return outbound;
                    }, attempt);
        } catch (RuntimeException e) {
            if (rootCauseProbe != null) {
                rootCauseProbe.failed(attempt, e);
            }
            throw e;
        }
    }

    @FunctionalInterface
    interface Confirmation {
        void accept(Attempt attempt, boolean ack, String cause);
    }

    static final class Attempt extends CorrelationData {
        final String messageId;
        final String originalJson;
        final long startedAt = System.nanoTime();
        private final Confirmation confirmed;

        Attempt(String id, String messageId, String originalJson, Confirmation confirmed) {
            super(id);
            this.messageId = messageId;
            this.originalJson = originalJson;
            this.confirmed = confirmed;
        }
    }
}
