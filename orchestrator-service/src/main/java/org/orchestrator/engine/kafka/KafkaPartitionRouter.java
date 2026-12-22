package org.orchestrator.engine.kafka;

import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.engine.router.InMemoryEventRouter;
import org.orchestrator.schema.avro.DemandObserved;
import org.orchestrator.schema.avro.OrderPlaced;
import org.orchestrator.schema.avro.ShipmentDispatched;
import org.orchestrator.schema.avro.StockoutOccurred;
import org.orchestrator.schema.mapper.EventMapper;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Platform-thread backed Kafka partition router consuming from topics and routing records
 * directly into target SupplyChainAgent mailboxes processed by virtual threads.
 * Unprocessable/poisoned records are dispatched to .dlq topics without stalling agent loops.
 */
public class KafkaPartitionRouter implements AutoCloseable {

    @FunctionalInterface
    public interface DlqRecordListener {
        void onDlqRecord(ConsumerRecord<String, byte[]> record);
    }

    private final InMemoryEventRouter eventRouter;
    private final KafkaEventPublisher dlqPublisher;
    private final DlqRecordListener dlqListener;
    private final List<Consumer<String, byte[]>> consumers = new CopyOnWriteArrayList<>();
    private final List<Thread> platformThreads = new CopyOnWriteArrayList<>();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong routedCount = new AtomicLong(0);
    private final AtomicLong droppedCount = new AtomicLong(0);
    private final AtomicLong dlqCount = new AtomicLong(0);

    public KafkaPartitionRouter(
        String bootstrapServers,
        String groupId,
        List<String> topics,
        InMemoryEventRouter eventRouter,
        int consumerThreads
    ) {
        this(bootstrapServers, groupId, topics, eventRouter, consumerThreads, null, null);
    }

    public KafkaPartitionRouter(
        String bootstrapServers,
        String groupId,
        List<String> topics,
        InMemoryEventRouter eventRouter,
        int consumerThreads,
        KafkaEventPublisher dlqPublisher,
        DlqRecordListener dlqListener
    ) {
        this.eventRouter = eventRouter;
        this.dlqPublisher = dlqPublisher;
        this.dlqListener = dlqListener;
        for (int i = 0; i < consumerThreads; i++) {
            Properties props = createConsumerConfig(bootstrapServers, groupId);
            KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props);
            consumer.subscribe(topics);
            consumers.add(consumer);
        }
    }

    public KafkaPartitionRouter(
        Supplier<Consumer<String, byte[]>> consumerSupplier,
        List<String> topics,
        InMemoryEventRouter eventRouter,
        int consumerThreads
    ) {
        this(consumerSupplier, topics, eventRouter, consumerThreads, null, null);
    }

    public KafkaPartitionRouter(
        Supplier<Consumer<String, byte[]>> consumerSupplier,
        List<String> topics,
        InMemoryEventRouter eventRouter,
        int consumerThreads,
        KafkaEventPublisher dlqPublisher,
        DlqRecordListener dlqListener
    ) {
        this.eventRouter = eventRouter;
        this.dlqPublisher = dlqPublisher;
        this.dlqListener = dlqListener;
        for (int i = 0; i < consumerThreads; i++) {
            Consumer<String, byte[]> consumer = consumerSupplier.get();
            consumer.subscribe(topics);
            consumers.add(consumer);
        }
    }

    public static Properties createConsumerConfig(String bootstrapServers, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return props;
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }

        int index = 0;
        for (Consumer<String, byte[]> consumer : consumers) {
            final int workerId = index++;
            Thread thread = Thread.ofPlatform()
                .daemon()
                .name("kafka-platform-router-" + workerId)
                .start(() -> pollLoop(consumer));
            platformThreads.add(thread);
        }
    }

    private void pollLoop(Consumer<String, byte[]> consumer) {
        try {
            while (running.get() && !Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, byte[]> record : records) {
                    processRecord(record);
                }
            }
        } catch (WakeupException ignored) {
        } finally {
            try {
                consumer.close();
            } catch (Exception ignored) {}
        }
    }

    public void processRecord(ConsumerRecord<String, byte[]> record) {
        try {
            DomainEvent event = deserializeRecord(record);
            if (event == null) {
                routeToDlq(record, "Failed to deserialize wire record to DomainEvent", null);
                droppedCount.incrementAndGet();
                return;
            }

            boolean routed = eventRouter.route(event);
            if (routed) {
                routedCount.incrementAndGet();
            } else {
                routeToDlq(record, "Target agent mailbox full or agent not registered for event", null);
                droppedCount.incrementAndGet();
            }
        } catch (Exception e) {
            routeToDlq(record, "Record processing exception: " + e.getMessage(), e);
            droppedCount.incrementAndGet();
        }
    }

    private void routeToDlq(ConsumerRecord<String, byte[]> record, String reason, Throwable cause) {
        dlqCount.incrementAndGet();
        if (dlqPublisher != null) {
            dlqPublisher.publishDlq(record.topic(), record.key(), record.value(), reason, cause);
        }
        if (dlqListener != null) {
            try {
                dlqListener.onDlqRecord(record);
            } catch (Exception ignored) {}
        }
    }

    public static DomainEvent deserializeRecord(ConsumerRecord<String, byte[]> record) {
        String topic = record.topic();
        byte[] payload = record.value();
        if (payload == null || payload.length == 0) return null;

        SpecificRecordBase wire = switch (topic) {
            case KafkaEventPublisher.TOPIC_DEMAND ->
                EventMapper.fromBinary(payload, DemandObserved.getClassSchema());
            case KafkaEventPublisher.TOPIC_ORDERS ->
                EventMapper.fromBinary(payload, OrderPlaced.getClassSchema());
            case KafkaEventPublisher.TOPIC_SHIPMENTS ->
                EventMapper.fromBinary(payload, ShipmentDispatched.getClassSchema());
            case KafkaEventPublisher.TOPIC_ADJUSTMENTS ->
                EventMapper.fromBinary(payload, StockoutOccurred.getClassSchema());
            default -> null;
        };

        return (wire != null) ? EventMapper.toDomainEvent(wire) : null;
    }

    public long getRoutedCount() { return routedCount.get(); }
    public long getDroppedCount() { return droppedCount.get(); }
    public long getDlqCount() { return dlqCount.get(); }
    public boolean isRunning() { return running.get(); }

    public void stop() {
        if (running.compareAndSet(true, false)) {
            for (Consumer<String, byte[]> consumer : consumers) {
                consumer.wakeup();
            }
            for (Thread thread : platformThreads) {
                try {
                    thread.join(2000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            platformThreads.clear();
        }
    }

    @Override
    public void close() {
        stop();
    }
}
