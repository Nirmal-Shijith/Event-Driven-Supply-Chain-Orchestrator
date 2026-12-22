package org.orchestrator.controller.model;

import java.time.Instant;

public sealed interface DomainEvent permits
    DomainEvent.DemandObserved,
    DomainEvent.OrderPlaced,
    DomainEvent.ShipmentDispatched,
    DomainEvent.StockoutOccurred {

    String eventId();
    String skuId();
    String region();
    long tick();
    Instant timestamp();

    default String partitionKey() {
        return region() + ":" + skuId();
    }

    record DemandObserved(
        String eventId,
        String agentId,
        String skuId,
        String region,
        double quantity,
        long tick,
        Instant timestamp
    ) implements DomainEvent {}

    record OrderPlaced(
        String eventId,
        String agentId,
        String skuId,
        String region,
        double quantity,
        long tick,
        Instant timestamp
    ) implements DomainEvent {}

    record ShipmentDispatched(
        String eventId,
        String senderId,
        String receiverId,
        String skuId,
        String region,
        double quantity,
        long tick,
        Instant timestamp
    ) implements DomainEvent {}

    record StockoutOccurred(
        String eventId,
        String agentId,
        String skuId,
        String region,
        double unfilledQuantity,
        long tick,
        Instant timestamp
    ) implements DomainEvent {}
}
