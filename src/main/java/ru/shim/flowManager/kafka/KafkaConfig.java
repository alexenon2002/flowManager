package ru.shim.flowManager.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;
import ru.shim.flowManager.exception.MalformedEventException;

@Configuration
public class KafkaConfig {

    @Bean
    public NewTopic toConvertTopic(KafkaTopicsProperties topicsProperties) {
        return TopicBuilder.name(topicsProperties.toConvert()).partitions(2).replicas(1).build();
    }

    @Bean
    public NewTopic convertedTopic(KafkaTopicsProperties topicsProperties) {
        return TopicBuilder.name(topicsProperties.converted()).partitions(2).replicas(1).build();
    }

    @Bean
    public NewTopic convertedDlqTopic(KafkaTopicsProperties topicsProperties) {
        return TopicBuilder.name(topicsProperties.convertedDlq()).partitions(2).replicas(1).build();
    }

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate,
                                                 KafkaTopicsProperties topicsProperties) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> new TopicPartition(topicsProperties.convertedDlq(), record.partition()));

        ExponentialBackOff backOff = new ExponentialBackOff();
        backOff.setInitialInterval(1000L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(10_000L);
        backOff.setMaxElapsedTime(30_000L);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(MalformedEventException.class);
        return handler;
    }

    @Bean
    public ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>
    containerCustomizer(DefaultErrorHandler kafkaErrorHandler) {
        return container -> container.setCommonErrorHandler(kafkaErrorHandler);
    }
}
