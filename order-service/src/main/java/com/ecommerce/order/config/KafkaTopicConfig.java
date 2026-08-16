package com.ecommerce.order.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares every topic this service produces to. auto-create is on in
 * docker-compose for local dev, but declaring topics explicitly means
 * we control partitions/replication once this points at real Kafka/MSK.
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic orderCreatedTopic() {
        return TopicBuilder.name("order.created").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic orderConfirmedTopic() {
        return TopicBuilder.name("order.confirmed").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic orderCancelledTopic() {
        return TopicBuilder.name("order.cancelled").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic inventoryReleaseTopic() {
        return TopicBuilder.name("inventory.release").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentRefundTopic() {
        return TopicBuilder.name("payment.refund").partitions(3).replicas(1).build();
    }

    /** Dead-letter topic for events this service's listeners can't process after retries. */
    @Bean
    public NewTopic orderServiceDlqTopic() {
        return TopicBuilder.name("order-service.DLQ").partitions(1).replicas(1).build();
    }
}
