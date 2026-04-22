package org.opendaylight.demo.sonic.telemetry;

import java.util.List;

/**
 * Immutable point-in-time snapshot of AI-fabric telemetry.
 *
 * <p>All fields map 1-to-1 to SONiC / OpenConfig YANG leaves collected
 * via gNMI Subscribe from the SONiC simulator.
 *
 * <p>YANG path origins:
 * <ul>
 *   <li>bufferWatermarkPct  → sonic-buffer:sonic-buffer/BUFFER_POOL_TABLE/…/watermark_percent</li>
 *   <li>pfcPauseRate        → oc-qos:qos/pfc-watchdog/state/counters/pause-frames-per-second</li>
 *   <li>ecnMarkRatePct      → oc-qos:qos/interfaces/…/wred/state/ecn-mark-rate-percent</li>
 *   <li>linkUtilPct         → oc-if:interfaces/interface/state/utilization-percent</li>
 *   <li>queueDepthsPct      → sonic-buffer:sonic-buffer/PERIODIC_WATERMARKS/…/watermark_percent</li>
 *   <li>arPhase             → sonic-fabric:fabric/allreduce/state/phase</li>
 * </ul>
 */
public final class FabricSnapshot {

    // ── Aggregate fabric metrics ──────────────────────────────────────────

    /** Shared ingress buffer pool watermark, percent of total pool (0-100). */
    public final double bufferWatermarkPct;

    /** PFC PAUSE frame rate, all queues combined, frames/second. */
    public final double pfcPauseRate;

    /** ECN CE-marking rate on RoCE queues, percent of packets (0-100). */
    public final double ecnMarkRatePct;

    /** Average inter-switch link utilisation, percent (0-100). */
    public final double linkUtilPct;

    /**
     * Per-queue buffer occupancy, percent, indexed CoS 0-7.
     * Q3 = RoCE control (CNP), Q4 = RoCE data (RDMA writes).
     */
    public final List<Double> queueDepthsPct;

    // ── Monotonic counters ────────────────────────────────────────────────

    public final long rxBytesTotal;
    public final long txBytesTotal;
    public final long pfcFramesTotal;
    public final long ecnMarkedPktsTotal;
    public final long dropsTotal;

    // ── AllReduce job state ───────────────────────────────────────────────

    /** Current ring-AllReduce phase: IDLE / SCATTER_REDUCE / ALLGATHER / DRAIN */
    public final String arPhase;
    public final int    arStep;
    public final int    arTotalSteps;

    // ── Source metadata ───────────────────────────────────────────────────

    /** nanosecond timestamp from the gNMI Notification. */
    public final long timestampNs;
    /** Wall-clock millis when this snapshot was processed by the collector. */
    public final long collectedAtMs;

    // ─────────────────────────────────────────────────────────────────────

    private FabricSnapshot(Builder b) {
        this.bufferWatermarkPct  = b.bufferWatermarkPct;
        this.pfcPauseRate        = b.pfcPauseRate;
        this.ecnMarkRatePct      = b.ecnMarkRatePct;
        this.linkUtilPct         = b.linkUtilPct;
        this.queueDepthsPct      = List.copyOf(b.queueDepthsPct);
        this.rxBytesTotal        = b.rxBytesTotal;
        this.txBytesTotal        = b.txBytesTotal;
        this.pfcFramesTotal      = b.pfcFramesTotal;
        this.ecnMarkedPktsTotal  = b.ecnMarkedPktsTotal;
        this.dropsTotal          = b.dropsTotal;
        this.arPhase             = b.arPhase;
        this.arStep              = b.arStep;
        this.arTotalSteps        = b.arTotalSteps;
        this.timestampNs         = b.timestampNs;
        this.collectedAtMs       = System.currentTimeMillis();
    }

    /** Return a builder pre-populated with safe defaults (all zeros / IDLE). */
    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private double       bufferWatermarkPct  = 0;
        private double       pfcPauseRate        = 0;
        private double       ecnMarkRatePct      = 0;
        private double       linkUtilPct         = 0;
        private List<Double> queueDepthsPct      = List.of(0d,0d,0d,0d,0d,0d,0d,0d);
        private long         rxBytesTotal        = 0;
        private long         txBytesTotal        = 0;
        private long         pfcFramesTotal      = 0;
        private long         ecnMarkedPktsTotal  = 0;
        private long         dropsTotal          = 0;
        private String       arPhase             = "IDLE";
        private int          arStep              = 0;
        private int          arTotalSteps        = 0;
        private long         timestampNs         = 0;

        private Builder() {}

        public Builder bufferWatermarkPct(double v)  { this.bufferWatermarkPct = v; return this; }
        public Builder pfcPauseRate(double v)         { this.pfcPauseRate = v;       return this; }
        public Builder ecnMarkRatePct(double v)       { this.ecnMarkRatePct = v;     return this; }
        public Builder linkUtilPct(double v)          { this.linkUtilPct = v;        return this; }
        public Builder queueDepthsPct(List<Double> v) { this.queueDepthsPct = v;     return this; }
        public Builder rxBytesTotal(long v)           { this.rxBytesTotal = v;       return this; }
        public Builder txBytesTotal(long v)           { this.txBytesTotal = v;       return this; }
        public Builder pfcFramesTotal(long v)         { this.pfcFramesTotal = v;     return this; }
        public Builder ecnMarkedPktsTotal(long v)     { this.ecnMarkedPktsTotal = v; return this; }
        public Builder dropsTotal(long v)             { this.dropsTotal = v;         return this; }
        public Builder arPhase(String v)              { this.arPhase = v;            return this; }
        public Builder arStep(int v)                  { this.arStep = v;             return this; }
        public Builder arTotalSteps(int v)            { this.arTotalSteps = v;       return this; }
        public Builder timestampNs(long v)            { this.timestampNs = v;        return this; }

        public FabricSnapshot build() { return new FabricSnapshot(this); }
    }

    /** Convenience factory: a safe "no data yet" sentinel. */
    public static FabricSnapshot empty() {
        return builder().build();
    }

    @Override
    public String toString() {
        return String.format(
            "FabricSnapshot{bwm=%.1f%% pfc=%.1f/s ecn=%.1f%% util=%.1f%% phase=%s step=%d/%d}",
            bufferWatermarkPct, pfcPauseRate, ecnMarkRatePct, linkUtilPct,
            arPhase, arStep, arTotalSteps);
    }
}
