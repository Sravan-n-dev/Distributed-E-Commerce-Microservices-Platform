package com.ecommerce.order.config;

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
        // Alias-based type headers, not FQCN: every service's event classes
        // live in their own package (com.ecommerce.<service>.event.*), so
        // consumers can't resolve a producer's class name directly. Every
        // service that touches a given topic must agree on the same alias
        // string here — see inventory-service.KafkaConfig for the other side.
        config.put(JsonSerializer.TYPE_MAPPINGS,
                "orderCreated:com.ecommerce.order.event.OrderCreatedEvent,"
                + "inventoryReleaseCmd:com.ecommerce.order.event.ReleaseInventoryCommand,"
                + "paymentRefundCmd:com.ecommerce.order.event.RefundPaymentCommand");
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
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.ecommerce.order.event");
        config.put(JsonDeserializer.TYPE_MAPPINGS,
                "inventoryReserved:com.ecommerce.order.event.InventoryReservedEvent,"
                + "inventoryReservationFailed:com.ecommerce.order.event.InventoryReservationFailedEvent,"
                + "inventoryReleased:com.ecommerce.order.event.InventoryReservedEvent,"
                + "paymentCompleted:com.ecommerce.order.event.PaymentCompletedEvent,"
                + "paymentFailed:com.ecommerce.order.event.PaymentFailedEvent,"
                + "paymentRefunded:com.ecommerce.order.event.PaymentCompletedEvent");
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
        factory.getContainerProperties().setAckMode(
                org.springframework.kafka.listener.ContainerProperties.AckMode.RECORD);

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
