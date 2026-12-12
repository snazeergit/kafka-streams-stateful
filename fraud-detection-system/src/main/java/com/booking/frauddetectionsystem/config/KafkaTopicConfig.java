package com.booking.frauddetectionsystem.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic transactionTopic(
            @Value("${spring.kafka.source.topic.name}") String sourceTopic) {
        return new NewTopic(sourceTopic, 3, (short) 1);
    }

    @Bean
    public NewTopic fraudulentTopic(
            @Value("${spring.kafka.destination.topic.name}") String destinationTopic) {
        return new NewTopic(destinationTopic, 3, (short) 1);
    }

}
