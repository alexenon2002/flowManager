package ru.shim.flowManager.kafka;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.kafka.topics")
public record KafkaTopicsProperties(
        String toConvert,
        String converted,
        String convertedDlq) {
}
