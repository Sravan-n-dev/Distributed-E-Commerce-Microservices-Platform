package com.ecommerce.inventory.service;

import com.ecommerce.inventory.event.OrderCreatedEvent;
import com.ecommerce.inventory.event.ReleaseInventoryCommand;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class InventoryEventListener {

    private final InventoryService inventoryService;

    @KafkaListener(topics = "order.created", groupId = "inventory-service")
    public void onOrderCreated(ConsumerRecord<String, OrderCreatedEvent> record, Acknowledgment ack) {
        inventoryService.reserve(record.value());
        ack.acknowledge(); // commit offset only after the reservation is persisted
    }

    @KafkaListener(topics = "inventory.release", groupId = "inventory-service")
    public void onReleaseRequested(ConsumerRecord<String, ReleaseInventoryCommand> record, Acknowledgment ack) {
        inventoryService.release(record.value());
        ack.acknowledge();
    }
}
