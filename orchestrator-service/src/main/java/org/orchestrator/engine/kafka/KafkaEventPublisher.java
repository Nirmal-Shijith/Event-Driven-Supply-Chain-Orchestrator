package org.orchestrator.engine.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.schema.mapper.EventMapper;
import org.orchestrator.schema.partition.PartitionKeyHelper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;

/**
 * Idempotent Kafka event publisher configured with enable.idempotence=true and acks=all, keyed by region:skuId,
 * with dead-letter queue (.dlq) routing support.
 */
public class KafkaEventPublisher implements AutoCloseable {

    public static final String TOPIC_DEMAND = "demand.events";
    public static final String TOPIC_ORDERS = "orders.placed";
    public static final String TOPIC_SHIPMENTS = "shipments.dispatched";
    public static final String TOPIC_ADJUSTMENTS = "inventory.adjustments";
    public static final String DLQ_SUFFIX = ".dlq";

    private final Producer<String, byte[]> producer;
    private final boolean ownsProducer;

    public KafkaEventPublisher(String bootstrapServers) {
        this(new KafkaProducer<>(createIdempotentProducerConfig(bootstrapServers)), true);
    }

    public KafkaEventPublisher(Producer<String, byte[]> producer) {
        this(producer, false);
    }

    private KafkaEventPublisher(Producer<String, byte[]> producer, boolean ownsProducer) {
        this.producer = producer;
        this.ownsProducer = ownsProducer;
    }

    public static Properties createIdempotentProducerConfig(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, String.valueOf(Integer.MAX_VALUE));
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return props;
    }

    public CompletableFuture<RecordMetadata> publish(DomainEvent event) {
        String topic = resolveTopic(event);
        String key = PartitionKeyHelper.generateKey(event.region(), event.skuId());
        byte[] payload = EventMapper.toBinary(EventMapper.toWireRecord(event));
        return publish(topic, key, payload);
    }

    public CompletableFuture<RecordMetadata> publish(String topic, String key, byte[] payload) {
        return sendAsync(new ProducerRecord<>(topic, key, payload));
    }

    public static String resolveDlqTopic(String topic) {
        if (topic == null) return "poisoned.events" + DLQ_SUFFIX;
        return topic.endsWith(DLQ_SUFFIX) ? topic : topic + DLQ_SUFFIX;
    }

    public CompletableFuture<RecordMetadata> publishDlq(
        String originalTopic,
        String key,
        byte[] payload,
        String errorMessage,
        Throwable cause
    ) {
        String dlqTopic = resolveDlqTopic(originalTopic);
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(dlqTopic, key, payload);
        if (originalTopic != null) {
            record.headers().add("x-dlq-original-topic", originalTopic.getBytes(StandardCharsets.UTF_8));
        }
        if (errorMessage != null) {
            record.headers().add("x-dlq-error-message", errorMessage.getBytes(StandardCharsets.UTF_8));
        }
        record.headers().add("x-dlq-failed-timestamp", Instant.now().toString().getBytes(StandardCharsets.UTF_8));
        if (cause != null) {
            record.headers().add("x-dlq-exception-class", cause.getClass().getName().getBytes(StandardCharsets.UTF_8));
        }
        return sendAsync(record);
    }

    private CompletableFuture<RecordMetadata> sendAsync(ProducerRecord<String, byte[]> record) {
        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                future.completeExceptionally(exception);
            } else {
                future.complete(metadata);
            }
        });
        return future;
    }

    public void flush() {
        producer.flush();
    }

    public static String resolveTopic(DomainEvent event) {
        return switch (event) {
            case DomainEvent.DemandObserved ignored -> TOPIC_DEMAND;
            case DomainEvent.OrderPlaced ignored -> TOPIC_ORDERS;
            case DomainEvent.ShipmentDispatched ignored -> TOPIC_SHIPMENTS;
            case DomainEvent.StockoutOccurred ignored -> TOPIC_ADJUSTMENTS;
        };
    }

    @Override
    public void close() {
        if (ownsProducer) {
            producer.close();
        }
    }
}
