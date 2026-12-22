package org.orchestrator.engine.scheduler;

import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.engine.router.InMemoryEventRouter;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Non-blocking transit delay scheduler coordinating shipment arrivals via ScheduledExecutorService.
 */
public class TransitDelayScheduler implements AutoCloseable {
    private final ScheduledExecutorService scheduler;
    private final InMemoryEventRouter router;
    private final long tickDurationMs;
    private final AtomicLong scheduledShipments = new AtomicLong(0);

    public TransitDelayScheduler(InMemoryEventRouter router, long tickDurationMs) {
        this(
            Executors.newScheduledThreadPool(Math.max(4, Runtime.getRuntime().availableProcessors())),
            router,
            tickDurationMs
        );
    }

    public TransitDelayScheduler(ScheduledExecutorService scheduler, InMemoryEventRouter router, long tickDurationMs) {
        this.scheduler = scheduler;
        this.router = router;
        this.tickDurationMs = tickDurationMs;
    }

    public void scheduleArrival(DomainEvent.ShipmentDispatched event, long leadTimeTicks) {
        scheduleArrival(event.receiverId(), event, leadTimeTicks);
    }

    public void scheduleArrival(String receiverId, DomainEvent.ShipmentDispatched event, long leadTimeTicks) {
        scheduledShipments.incrementAndGet();
        long delayMs = Math.max(1, leadTimeTicks * tickDurationMs);
        scheduler.schedule(() -> router.route(receiverId, event), delayMs, TimeUnit.MILLISECONDS);
    }

    public long getScheduledShipmentCount() {
        return scheduledShipments.get();
    }

    public long getTickDurationMs() {
        return tickDurationMs;
    }

    @Override
    public void close() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(3, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
