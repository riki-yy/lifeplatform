package com.hmdp.benchmark;

import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

@Configuration
@Profile("seckill-bench")
@ConditionalOnProperty(name = "benchmark.force-channel-exhaustion", havingValue = "true")
public class ChannelBudgetFixture {
    @Bean
    static BeanPostProcessor diagnosticChannelBudget() {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessBeforeInitialization(Object bean, String name) {
                if (bean instanceof CachingConnectionFactory) {
                    ((CachingConnectionFactory) bean).getRabbitConnectionFactory().setRequestedChannelMax(1);
                }
                return bean;
            }
        };
    }
}
