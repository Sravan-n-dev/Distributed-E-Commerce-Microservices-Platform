package com.ecommerce.inventory.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

import java.util.HashMap;
import java.util.Map;

/**
 * Poison-pill handling: if a listener throws repeatedly for the same
 * record (bad payload, downstream bug, whatever), DefaultErrorHandler
 * retries with exponential backoff, then DeadLetterPublishingRecoverer
 * republishes the record to "<original-topic>.DLT" instead of retrying
 * forever and blocking every message behind it on that partition.
 */
@Configuration
@EnableKafka
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        // Idempotent producer: exactly-once delivery per partition even on retry.
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(JsonSerializer.TYPE_MAPPINGS,
                "inventoryReserved:com.ecommerce.inventory.event.InventoryReservedEvent,"
                + "inventoryReservationFailed:com.ecommerce.inventory.event.InventoryReservationFailedEvent,"
                + "inventoryReleased:com.ecommerce.inventory.event.InventoryReleasedEvent");
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.ecommerce.inventory.event");
        // IMPORTANT: order-service's event classes live in a different package
        // (com.ecommerce.order.event.*) than ours. JsonSerializer stamps the
        // producer's FQCN in a header by default, which the consumer can't
        // resolve locally. These aliases are the contract both sides agree on
        // instead — every service that touches a given topic must use the
        // same alias string here.
        config.put(JsonDeserializer.TYPE_MAPPINGS,
                "orderCreated:com.ecommerce.inventory.event.OrderCreatedEvent,"
                + "inventoryReleaseCmd:com.ecommerce.inventory.event.ReleaseInventoryCommand");
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            KafkaTemplate<String, Object> kafkaTemplate) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        // MANUAL, not RECORD: listeners here take an Acknowledgment param and
        // ack only after the reservation/release is actually persisted, so a
        // crash mid-processing replays the event instead of silently dropping it.
        factory.getContainerProperties().setAckMode(
                org.springframework.kafka.listener.ContainerProperties.AckMode.MANUAL);

        // Retry the listener 3 times with exponential backoff (500ms -> 1s -> 2s),
        // then hand off to the DLQ recoverer instead of retrying forever.
        var backOff = new ExponentialBackOff(500L, 2.0);
        backOff.setMaxElapsedTime(4000L);
        var recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> new org.apache.kafka.common.TopicPartition(
                        record.topic() + ".DLT", record.partition()));
        factory.setCommonErrorHandler(new DefaultErrorHandler(recoverer, backOff));

        return factory;
    }
}
