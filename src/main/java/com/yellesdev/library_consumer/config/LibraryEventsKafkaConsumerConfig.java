package com.yellesdev.library_consumer.config;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

import java.util.stream.Stream;


@Slf4j
@Configuration
@EnableKafka
@RequiredArgsConstructor
public class LibraryEventsKafkaConsumerConfig {

    @Value("${library-events.kafka.producer.topic.retry}")
    private String retryTopicName;

    @Value("${library-events.kafka.producer.topic.dead-letter}")
    private String deadLetterTopicName;

    @Lazy
    private final KafkaTemplate<Integer, String> kafkaTemplate;

    @Bean
    ConcurrentKafkaListenerContainerFactory<?, ?> kafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ObjectProvider<ConsumerFactory<Object, Object>> kafkaConsumerFactory,
            KafkaProperties properties
    ) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(
                factory,
                kafkaConsumerFactory.getIfAvailable(() -> new DefaultKafkaConsumerFactory<>(
                        properties.buildConsumerProperties()
                ))
        );
        factory.setConcurrency(3);
        factory.setCommonErrorHandler(commonErrorHandler());
        return factory;
    }

    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer() {
        var recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate, (rc, ex) -> {
            if (ex instanceof RecoverableDataAccessException) {
                return new TopicPartition(retryTopicName, rc.partition());
            }
            else {
                return new TopicPartition(deadLetterTopicName, rc.partition());
            }
        });

        return recoverer;
    }


    private CommonErrorHandler commonErrorHandler() {
        BackOff backOff = new FixedBackOff(1_000L, 3);

        ExponentialBackOff expBackOff = new ExponentialBackOffWithMaxRetries(3);
        expBackOff.setInitialInterval(1_000L);
        expBackOff.setMultiplier(2.0);
        expBackOff.setMaxInterval(2_000L);

        var errorHandler = new DefaultErrorHandler(
                deadLetterPublishingRecoverer(),
                expBackOff
        );

        errorHandler.setRetryListeners((rec, ex, att) -> {
            log.warn("Error: {} occurred during retry listener on Attempt: {}", ex.getMessage(), att);
        });

        Stream.of(
                IllegalArgumentException.class
        ).forEach(errorHandler::addNotRetryableExceptions);

        return errorHandler;
    }

}
