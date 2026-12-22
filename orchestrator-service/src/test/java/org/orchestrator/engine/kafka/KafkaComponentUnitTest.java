package org.orchestrator.engine.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.engine.router.InMemoryEventRouter;
import org.orchestrator.schema.avro.OrderPlaced;
import org.orchestrator.schema.mapper.EventMapper;
import org.orchestrator.schema.partition.PartitionKeyHelper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

public class KafkaComponentUnitTest {

    @Test
    @DisplayName("KafkaEventPublisher configuration enforces idempotence and acks=all")
    void testPublisherConfigInvariants() {
        Properties props = KafkaEventPublisher.createIdempotentProducerConfig("localhost:9092");
        assertEquals("true", props.getProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
        assertEquals("all", props.getProperty(ProducerConfig.ACKS_CONFIG));
        assertEquals(String.valueOf(Integer.MAX_VALUE), props.getProperty(ProducerConfig.RETRIES_CONFIG));
        assertEquals("5", props.getProperty(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION));
    }

    @Test
    @DisplayName("Topic and partition key resolution across all DomainEvent variants")
    void testTopicAndKeyResolution() {
        Instant now = Instant.now();

        DomainEvent demand = new DomainEvent.DemandObserved("e-1", "agent-1", "SKU-1", "US-EAST", 10.0, 1L, now);
        assertEquals(KafkaEventPublisher.TOPIC_DEMAND, KafkaEventPublisher.resolveTopic(demand));

        DomainEvent order = new DomainEvent.OrderPlaced("e-2", "agent-2", "SKU-2", "EU-WEST", 20.0, 2L, now);
        assertEquals(KafkaEventPublisher.TOPIC_ORDERS, KafkaEventPublisher.resolveTopic(order));

        DomainEvent shipment = new DomainEvent.ShipmentDispatched("e-3", "agent-1", "agent-2", "SKU-3", "AP-SOUTH", 30.0, 3L, now);
        assertEquals(KafkaEventPublisher.TOPIC_SHIPMENTS, KafkaEventPublisher.resolveTopic(shipment));

        DomainEvent stockout = new DomainEvent.StockoutOccurred("e-4", "agent-1", "SKU-4", "US-WEST", 5.0, 4L, now);
        assertEquals(KafkaEventPublisher.TOPIC_ADJUSTMENTS, KafkaEventPublisher.resolveTopic(stockout));

        assertEquals("demand.events.dlq", KafkaEventPublisher.resolveDlqTopic("demand.events"));
        assertEquals("orders.placed.dlq", KafkaEventPublisher.resolveDlqTopic("orders.placed"));
    }

    @Test
    @DisplayName("KafkaPartitionRouter deserializes wire records into canonical DomainEvents")
    void testRouterDeserialization() {
        String eventId = UUID.randomUUID().toString();
        Instant now = Instant.now();
        OrderPlaced wire = OrderPlaced.newBuilder()
            .setEventId(eventId)
            .setAgentId("wholesaler-1")
            .setSkuId("SKU-99")
            .setRegion("EU-CENTRAL")
            .setQuantity(250.0)
            .setTick(15L)
            .setTimestamp(now.toEpochMilli())
            .build();

        byte[] payload = EventMapper.toBinary(wire);
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
            KafkaEventPublisher.TOPIC_ORDERS,
            0,
            100L,
            PartitionKeyHelper.generateKey("EU-CENTRAL", "SKU-99"),
            payload
        );

        DomainEvent domainEvent = KafkaPartitionRouter.deserializeRecord(record);
        assertNotNull(domainEvent);
        assertInstanceOf(DomainEvent.OrderPlaced.class, domainEvent);

        DomainEvent.OrderPlaced order = (DomainEvent.OrderPlaced) domainEvent;
        assertEquals(eventId, order.eventId());
        assertEquals("wholesaler-1", order.agentId());
        assertEquals("SKU-99", order.skuId());
        assertEquals(250.0, order.quantity());
        assertEquals(15L, order.tick());
    }

    @Test
    @DisplayName("KafkaPartitionRouter routes poisoned or unroutable records to DLQ without crashing")
    void testDeadLetterRouting() {
        InMemoryEventRouter router = new InMemoryEventRouter();
        List<ConsumerRecord<String, byte[]>> dlqRecords = new ArrayList<>();

        KafkaPartitionRouter partitionRouter = new KafkaPartitionRouter(
            () -> null,
            List.of("demand.events"),
            router,
            0,
            null,
            dlqRecords::add
        );

        // 1. Poisoned record with invalid byte payload
        ConsumerRecord<String, byte[]> poisonedRecord = new ConsumerRecord<>(
            "demand.events",
            0,
            1L,
            "US:SKU-1",
            new byte[] { 0x01, 0x02, 0x7F, (byte) 0xFF } // Invalid Avro payload
        );
        partitionRouter.processRecord(poisonedRecord);

        // 2. Unroutable record (agent not registered in router)
        String eventId = UUID.randomUUID().toString();
        OrderPlaced wire = OrderPlaced.newBuilder()
            .setEventId(eventId)
            .setAgentId("non-existent-agent")
            .setSkuId("SKU-1")
            .setRegion("US")
            .setQuantity(100.0)
            .setTick(1L)
            .setTimestamp(System.currentTimeMillis())
            .build();
        ConsumerRecord<String, byte[]> unroutableRecord = new ConsumerRecord<>(
            KafkaEventPublisher.TOPIC_ORDERS,
            0,
            2L,
            "US:SKU-1",
            EventMapper.toBinary(wire)
        );
        partitionRouter.processRecord(unroutableRecord);

        assertEquals(2, partitionRouter.getDlqCount());
        assertEquals(2, partitionRouter.getDroppedCount());
        assertEquals(0, partitionRouter.getRoutedCount());
        assertEquals(2, dlqRecords.size());
    }
}
