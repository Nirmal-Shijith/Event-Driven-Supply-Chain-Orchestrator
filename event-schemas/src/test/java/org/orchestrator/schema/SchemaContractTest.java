package org.orchestrator.schema;

import org.apache.avro.specific.SpecificRecordBase;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.schema.avro.DemandObserved;
import org.orchestrator.schema.avro.OrderPlaced;
import org.orchestrator.schema.avro.ShipmentDispatched;
import org.orchestrator.schema.avro.StockoutOccurred;
import org.orchestrator.schema.mapper.EventMapper;
import org.orchestrator.schema.partition.PartitionKeyHelper;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.*;

public class SchemaContractTest {

    @Test
    @DisplayName("PartitionKeyHelper produces and parses canonical region:skuId format")
    void testPartitionKeyHelper() {
        String key = PartitionKeyHelper.generateKey("US-EAST", "SKU-4001");
        assertEquals("US-EAST:SKU-4001", key);
        assertEquals("US-EAST", PartitionKeyHelper.parseRegion(key));
        assertEquals("SKU-4001", PartitionKeyHelper.parseSkuId(key));

        assertThrows(IllegalArgumentException.class, () -> PartitionKeyHelper.generateKey(null, "SKU-1"));
        assertThrows(IllegalArgumentException.class, () -> PartitionKeyHelper.generateKey("US", " "));
        assertThrows(IllegalArgumentException.class, () -> PartitionKeyHelper.parseRegion("INVALID_KEY_NO_COLON"));
    }

    @Test
    @DisplayName("EventMapper bidirectional round-trip for DemandObserved")
    void testDemandObservedRoundTrip() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        DomainEvent.DemandObserved domain = new DomainEvent.DemandObserved(
            "evt-101", "retailer-1", "SKU-100", "EU-WEST", 150.0, 5L, now
        );

        SpecificRecordBase wire = EventMapper.toWireRecord(domain);
        assertInstanceOf(DemandObserved.class, wire);

        byte[] bytes = EventMapper.toBinary(wire);
        DemandObserved deserialized = EventMapper.fromBinary(bytes, DemandObserved.getClassSchema());
        DomainEvent mappedBack = EventMapper.toDomainEvent(deserialized);

        assertEquals(domain, mappedBack);
    }

    @Test
    @DisplayName("EventMapper bidirectional round-trip for OrderPlaced")
    void testOrderPlacedRoundTrip() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        DomainEvent.OrderPlaced domain = new DomainEvent.OrderPlaced(
            "evt-102", "wholesaler-1", "SKU-100", "EU-WEST", 200.0, 6L, now
        );

        SpecificRecordBase wire = EventMapper.toWireRecord(domain);
        assertInstanceOf(OrderPlaced.class, wire);

        byte[] bytes = EventMapper.toBinary(wire);
        OrderPlaced deserialized = EventMapper.fromBinary(bytes, OrderPlaced.getClassSchema());
        DomainEvent mappedBack = EventMapper.toDomainEvent(deserialized);

        assertEquals(domain, mappedBack);
    }

    @Test
    @DisplayName("EventMapper bidirectional round-trip for ShipmentDispatched")
    void testShipmentDispatchedRoundTrip() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        DomainEvent.ShipmentDispatched domain = new DomainEvent.ShipmentDispatched(
            "evt-103", "distributor-1", "wholesaler-1", "SKU-100", "EU-WEST", 180.0, 7L, now
        );

        SpecificRecordBase wire = EventMapper.toWireRecord(domain);
        assertInstanceOf(ShipmentDispatched.class, wire);

        byte[] bytes = EventMapper.toBinary(wire);
        ShipmentDispatched deserialized = EventMapper.fromBinary(bytes, ShipmentDispatched.getClassSchema());
        DomainEvent mappedBack = EventMapper.toDomainEvent(deserialized);

        assertEquals(domain, mappedBack);
    }

    @Test
    @DisplayName("EventMapper bidirectional round-trip for StockoutOccurred")
    void testStockoutOccurredRoundTrip() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        DomainEvent.StockoutOccurred domain = new DomainEvent.StockoutOccurred(
            "evt-104", "retailer-1", "SKU-100", "EU-WEST", 25.0, 8L, now
        );

        SpecificRecordBase wire = EventMapper.toWireRecord(domain);
        assertInstanceOf(StockoutOccurred.class, wire);

        byte[] bytes = EventMapper.toBinary(wire);
        StockoutOccurred deserialized = EventMapper.fromBinary(bytes, StockoutOccurred.getClassSchema());
        DomainEvent mappedBack = EventMapper.toDomainEvent(deserialized);

        assertEquals(domain, mappedBack);
    }
}
