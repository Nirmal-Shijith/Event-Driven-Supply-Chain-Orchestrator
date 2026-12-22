package org.orchestrator.schema.mapper;

import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecordBase;
import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.schema.avro.DemandObserved;
import org.orchestrator.schema.avro.OrderPlaced;
import org.orchestrator.schema.avro.ShipmentDispatched;
import org.orchestrator.schema.avro.StockoutOccurred;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;

public final class EventMapper {

    private EventMapper() {}

    public static SpecificRecordBase toWireRecord(DomainEvent domainEvent) {
        return switch (domainEvent) {
            case DomainEvent.DemandObserved d -> DemandObserved.newBuilder()
                .setEventId(d.eventId())
                .setAgentId(d.agentId())
                .setSkuId(d.skuId())
                .setRegion(d.region())
                .setQuantity(d.quantity())
                .setTick(d.tick())
                .setTimestamp(d.timestamp().toEpochMilli())
                .build();

            case DomainEvent.OrderPlaced o -> OrderPlaced.newBuilder()
                .setEventId(o.eventId())
                .setAgentId(o.agentId())
                .setSkuId(o.skuId())
                .setRegion(o.region())
                .setQuantity(o.quantity())
                .setTick(o.tick())
                .setTimestamp(o.timestamp().toEpochMilli())
                .build();

            case DomainEvent.ShipmentDispatched s -> ShipmentDispatched.newBuilder()
                .setEventId(s.eventId())
                .setSenderId(s.senderId())
                .setReceiverId(s.receiverId())
                .setSkuId(s.skuId())
                .setRegion(s.region())
                .setQuantity(s.quantity())
                .setTick(s.tick())
                .setTimestamp(s.timestamp().toEpochMilli())
                .build();

            case DomainEvent.StockoutOccurred st -> StockoutOccurred.newBuilder()
                .setEventId(st.eventId())
                .setAgentId(st.agentId())
                .setSkuId(st.skuId())
                .setRegion(st.region())
                .setUnfilledQuantity(st.unfilledQuantity())
                .setTick(st.tick())
                .setTimestamp(st.timestamp().toEpochMilli())
                .build();
        };
    }

    public static DomainEvent toDomainEvent(SpecificRecordBase wireRecord) {
        return switch (wireRecord) {
            case DemandObserved d -> new DomainEvent.DemandObserved(
                d.getEventId().toString(),
                d.getAgentId().toString(),
                d.getSkuId().toString(),
                d.getRegion().toString(),
                d.getQuantity(),
                d.getTick(),
                Instant.ofEpochMilli(d.getTimestamp())
            );

            case OrderPlaced o -> new DomainEvent.OrderPlaced(
                o.getEventId().toString(),
                o.getAgentId().toString(),
                o.getSkuId().toString(),
                o.getRegion().toString(),
                o.getQuantity(),
                o.getTick(),
                Instant.ofEpochMilli(o.getTimestamp())
            );

            case ShipmentDispatched s -> new DomainEvent.ShipmentDispatched(
                s.getEventId().toString(),
                s.getSenderId().toString(),
                s.getReceiverId().toString(),
                s.getSkuId().toString(),
                s.getRegion().toString(),
                s.getQuantity(),
                s.getTick(),
                Instant.ofEpochMilli(s.getTimestamp())
            );

            case StockoutOccurred st -> new DomainEvent.StockoutOccurred(
                st.getEventId().toString(),
                st.getAgentId().toString(),
                st.getSkuId().toString(),
                st.getRegion().toString(),
                st.getUnfilledQuantity(),
                st.getTick(),
                Instant.ofEpochMilli(st.getTimestamp())
            );

            default -> throw new IllegalArgumentException("Unsupported wire record type: " + wireRecord.getClass());
        };
    }

    public static <T extends SpecificRecordBase> byte[] toBinary(T record) {
        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
            SpecificDatumWriter<T> writer = new SpecificDatumWriter<>(record.getSchema());
            writer.write(record, encoder);
            encoder.flush();
            return out.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to serialize Avro record to binary", e);
        }
    }

    public static <T extends SpecificRecordBase> T fromBinary(byte[] bytes, org.apache.avro.Schema schema) {
        try {
            BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bytes, null);
            SpecificDatumReader<T> reader = new SpecificDatumReader<>(schema);
            return reader.read(null, decoder);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to deserialize Avro record from binary", e);
        }
    }
}
