package com.hmdp.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.dto.SeckillOrderMessage;
import com.hmdp.mq.SeckillOrderProducer.Attempt;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.Collections;

import static com.hmdp.mq.SeckillOutboxSettings.PENDING_KEY;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SeckillOutboxDispatcherTest {
    private static final String JSON = "{ \"messageId\": \"fixed\", \"voucherId\": 45, \"orderId\": 42, \"userId\": 43 }";
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final RabbitTemplate template = mock(RabbitTemplate.class);
    private final ZSetOperations<String, String> zset = mock(ZSetOperations.class);
    private RabbitTemplate.ConfirmCallback confirm;
    private SeckillOutboxDispatcher task;

    @BeforeEach
    void setUp() {
        SeckillOrderProducer producer = new SeckillOrderProducer(template, mock(ObjectProvider.class));
        producer.init();
        ArgumentCaptor<RabbitTemplate.ConfirmCallback> callback =
                ArgumentCaptor.forClass(RabbitTemplate.ConfirmCallback.class);
        verify(template).setConfirmCallback(callback.capture());
        verify(template).setMandatory(true);
        confirm = callback.getValue();
        when(redis.opsForZSet()).thenReturn(zset);
        when(redis.execute(any(RedisCallback.class))).thenReturn(1000L);
        when(redis.execute(any(DefaultRedisScript.class), eq(Collections.singletonList(PENDING_KEY)),
                eq("5000"), eq("1"))).thenReturn(Collections.singletonList(JSON));
        task = new SeckillOutboxDispatcher(redis, new ObjectMapper(), producer,
                new SeckillOutboxSettings(100, 10, 1, 5000, 25, 10));
    }

    @Test
    void nackAndReturnedAckRetainOriginalUntilRoutedAck() {
        task.dispatch();
        Attempt first = sent(1);
        confirm.confirm(first, false, "injected nack");
        verify(zset, never()).remove(anyString(), anyString());

        task.dispatch();
        Attempt returned = sent(2);
        returned.setReturnedMessage(new Message(new byte[0]));
        confirm.confirm(returned, true, null);
        verify(zset, never()).remove(anyString(), anyString());

        task.dispatch();
        Attempt routed = sent(3);
        confirm.confirm(routed, true, null);
        verify(zset).remove(PENDING_KEY, JSON);
        assertEquals(1L, task.snapshot().get("ack"));
        assertEquals(1L, task.snapshot().get("nack"));
        assertEquals(1L, task.snapshot().get("returned"));
    }

    @Test
    void timeoutAndLateConfirmDoNotReleaseAnotherAttemptsCapacity() throws Exception {
        task.dispatch();
        Attempt first = sent(1);
        Thread.sleep(60);
        task.dispatch();
        Attempt second = sent(2);

        assertEquals(first.messageId, second.messageId);
        assertNotEquals(first.getId(), second.getId());
        assertEquals(1L, task.snapshot().get("timeouts"));
        verify(zset, never()).remove(anyString(), anyString());
        confirm.confirm(first, true, null);
        assertEquals(1L, task.snapshot().get("inFlight"));

        confirm.confirm(second, false, "late failure");
        verify(zset).remove(PENDING_KEY, JSON);
        verify(zset, never()).add(anyString(), anyString(), anyDouble());
        assertEquals(0L, task.snapshot().get("inFlight"));
    }

    @Test
    void synchronousFailureAndCleanupFailureBothReleaseCapacity() {
        doThrow(new IllegalStateException("publish failed"))
                .doNothing().when(template)
                .convertAndSend(anyString(), anyString(), any(SeckillOrderMessage.class),
                        any(MessagePostProcessor.class), any(Attempt.class));
        task.dispatch();
        assertEquals(0L, task.snapshot().get("inFlight"));
        verify(zset, never()).remove(anyString(), anyString());

        when(zset.remove(PENDING_KEY, JSON)).thenThrow(new IllegalStateException("redis unavailable"));
        task.dispatch();
        confirm.confirm(sent(2), true, null);
        assertEquals(0L, task.snapshot().get("inFlight"));
        assertEquals(1L, task.snapshot().get("sendErrors"));
        assertEquals(1L, task.snapshot().get("cleanupErrors"));
    }

    private Attempt sent(int count) {
        ArgumentCaptor<Attempt> correlations = ArgumentCaptor.forClass(Attempt.class);
        ArgumentCaptor<SeckillOrderMessage> bodies = ArgumentCaptor.forClass(SeckillOrderMessage.class);
        ArgumentCaptor<MessagePostProcessor> processor = ArgumentCaptor.forClass(MessagePostProcessor.class);
        verify(template, times(count)).convertAndSend(anyString(), anyString(), bodies.capture(),
                processor.capture(), correlations.capture());
        assertEquals(42L, bodies.getValue().getOrderId());
        assertEquals("fixed", bodies.getValue().getMessageId());
        Message message = processor.getValue().postProcessMessage(new Message(new byte[0]));
        assertEquals("fixed", message.getMessageProperties().getMessageId());
        assertEquals(MessageDeliveryMode.PERSISTENT, message.getMessageProperties().getDeliveryMode());
        return correlations.getValue();
    }
}
