package org.orchestrator.engine.chaos;

import org.orchestrator.controller.model.DomainEvent;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Configurable chaos fault engine injecting transit delays, duplicate shipments, and demand pulses.
 */
public class ChaosFaultEngine {

    private final AtomicBoolean leadTimeMultiplierEnabled;
    private final double leadTimeMultiplier;
    private final AtomicBoolean duplicateShipmentEnabled;
    private final double duplicateProbability;
    private final boolean demandPulseEnabled;
    private final long pulseTick;
    private final double pulseMagnitude;

    private final AtomicLong duplicateInjectedCount = new AtomicLong(0);
    private final AtomicLong leadTimeMultipliedCount = new AtomicLong(0);
    private final AtomicLong demandPulseInjectedCount = new AtomicLong(0);

    private ChaosFaultEngine(Builder builder) {
        this.leadTimeMultiplierEnabled = new AtomicBoolean(builder.leadTimeMultiplierEnabled);
        this.leadTimeMultiplier = builder.leadTimeMultiplier;
        this.duplicateShipmentEnabled = new AtomicBoolean(builder.duplicateShipmentEnabled);
        this.duplicateProbability = builder.duplicateProbability;
        this.demandPulseEnabled = builder.demandPulseEnabled;
        this.pulseTick = builder.pulseTick;
        this.pulseMagnitude = builder.pulseMagnitude;
    }

    public static ChaosFaultEngine disabled() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public long calculateLeadTime(String agentId, long normalLeadTime) {
        if (!leadTimeMultiplierEnabled.get() || normalLeadTime <= 0) {
            return normalLeadTime;
        }
        leadTimeMultipliedCount.incrementAndGet();
        return Math.max(1, (long) Math.ceil(normalLeadTime * leadTimeMultiplier));
    }

    public boolean shouldDuplicateShipment(DomainEvent.ShipmentDispatched shipment) {
        if (!duplicateShipmentEnabled.get()) {
            return false;
        }
        if (duplicateProbability >= 1.0 || ThreadLocalRandom.current().nextDouble() < duplicateProbability) {
            duplicateInjectedCount.incrementAndGet();
            return true;
        }
        return false;
    }

    public double adjustDemand(String agentId, long tick, double baseDemand) {
        if (!demandPulseEnabled || tick != pulseTick) {
            return baseDemand;
        }
        demandPulseInjectedCount.incrementAndGet();
        return Math.max(0.0, baseDemand + pulseMagnitude);
    }

    public void setLeadTimeMultiplierEnabled(boolean enabled) {
        this.leadTimeMultiplierEnabled.set(enabled);
    }

    public void setDuplicateShipmentEnabled(boolean enabled) {
        this.duplicateShipmentEnabled.set(enabled);
    }

    public boolean isLeadTimeMultiplierEnabled() { return leadTimeMultiplierEnabled.get(); }
    public double getLeadTimeMultiplier() { return leadTimeMultiplier; }
    public boolean isDuplicateShipmentEnabled() { return duplicateShipmentEnabled.get(); }
    public double getDuplicateProbability() { return duplicateProbability; }
    public boolean isDemandPulseEnabled() { return demandPulseEnabled; }
    public long getPulseTick() { return pulseTick; }
    public double getPulseMagnitude() { return pulseMagnitude; }

    public long getDuplicateInjectedCount() { return duplicateInjectedCount.get(); }
    public long getLeadTimeMultipliedCount() { return leadTimeMultipliedCount.get(); }
    public long getDemandPulseInjectedCount() { return demandPulseInjectedCount.get(); }

    public static class Builder {
        private boolean leadTimeMultiplierEnabled = false;
        private double leadTimeMultiplier = 3.0;
        private boolean duplicateShipmentEnabled = false;
        private double duplicateProbability = 0.0;
        private boolean demandPulseEnabled = false;
        private long pulseTick = -1;
        private double pulseMagnitude = 0.0;

        public Builder withLeadTimeMultiplier(double multiplier) {
            this.leadTimeMultiplierEnabled = true;
            this.leadTimeMultiplier = multiplier;
            return this;
        }

        public Builder withDuplicateShipments(double probability) {
            this.duplicateShipmentEnabled = true;
            this.duplicateProbability = probability;
            return this;
        }

        public Builder withTransientDemandPulse(long tick, double magnitude) {
            this.demandPulseEnabled = true;
            this.pulseTick = tick;
            this.pulseMagnitude = magnitude;
            return this;
        }

        public ChaosFaultEngine build() {
            return new ChaosFaultEngine(this);
        }
    }
}
