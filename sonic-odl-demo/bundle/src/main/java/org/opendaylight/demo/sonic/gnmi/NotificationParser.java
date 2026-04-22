package org.opendaylight.demo.sonic.gnmi;

import gnmi.Gnmi.Notification;
import gnmi.Gnmi.TypedValue;
import gnmi.Gnmi.Update;
import org.opendaylight.demo.sonic.telemetry.FabricSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * Converts a stream of gNMI {@link Notification} messages into
 * {@link FabricSnapshot} objects by maintaining a running builder
 * that is updated with each arrived leaf value.
 *
 * <p>Because gNMI STREAM SAMPLE delivers each subscribed leaf on its own
 * sample interval, a single Notification may contain only a subset of
 * the watched paths.  This parser merges partial updates into a single
 * accumulated snapshot that is snapshotted on each Notification arrival.
 *
 * <p><strong>Thread safety:</strong> instances are NOT thread-safe.
 * Use from a single thread (the gNMI subscriber thread).
 */
public class NotificationParser {

    private static final Logger LOG = LoggerFactory.getLogger(NotificationParser.class);

    // Accumulate values between ticks — start from safe defaults
    private double       bwm          = 6.0;
    private double       pfcRate      = 1.5;
    private double       ecnRate      = 1.8;
    private double       linkUtil     = 12.0;
    private double[]     qDepths      = {2.0, 1.5, 3.0, 8.0, 12.0, 0.8, 0.4, 0.2};
    private long         rxBytes      = 0;
    private long         txBytes      = 0;
    private long         pfcTotal     = 0;
    private long         ecnTotal     = 0;
    private long         drops        = 0;
    private String       arPhase      = "IDLE";
    private int          arStep       = 0;
    private int          arTotalSteps = 0;

    /**
     * Process a gNMI Notification and return an updated FabricSnapshot.
     * Returns {@code null} if the notification carried no recognisable leaves.
     */
    public FabricSnapshot process(Notification notif) {
        boolean updated = false;

        for (Update upd : notif.getUpdateList()) {
            String pathStr = GnmiPathHelper.toString(upd.getPath());
            TypedValue val = upd.getVal();

            try {
                if (pathStr.endsWith("/watermark_percent") && pathStr.contains("BUFFER_POOL_TABLE")) {
                    bwm = doubleFrom(val);
                    updated = true;

                } else if (pathStr.endsWith("/pause-frames-per-second")) {
                    pfcRate = doubleFrom(val);
                    updated = true;

                } else if (pathStr.endsWith("/ecn-mark-rate-percent")) {
                    ecnRate = doubleFrom(val);
                    updated = true;

                } else if (pathStr.endsWith("/utilization-percent")) {
                    linkUtil = doubleFrom(val);
                    updated = true;

                } else if (pathStr.contains("PERIODIC_WATERMARKS") && pathStr.endsWith("/watermark_percent")) {
                    // path contains Q0..Q7 as a key predicate [name=Qn]
                    int idx = parseQueueIndex(pathStr);
                    if (idx >= 0 && idx < 8) {
                        qDepths[idx] = doubleFrom(val);
                        updated = true;
                    }

                } else if (pathStr.endsWith("/rx-pfc-pause-pkts")) {
                    pfcTotal = longFrom(val);
                    updated = true;

                } else if (pathStr.endsWith("/ecn-marked-pkts")) {
                    ecnTotal = longFrom(val);
                    updated = true;

                } else if (pathStr.endsWith("/in-octets")) {
                    rxBytes = longFrom(val);
                    updated = true;

                } else if (pathStr.endsWith("/out-octets")) {
                    txBytes = longFrom(val);
                    updated = true;

                } else if (pathStr.endsWith("/out-discards")) {
                    drops = longFrom(val);
                    updated = true;

                } else if (pathStr.endsWith("/allreduce/state/phase")) {
                    arPhase = stringFrom(val);
                    updated = true;

                } else if (pathStr.endsWith("/allreduce/state/step")) {
                    arStep = (int) longFrom(val);
                    updated = true;

                } else if (pathStr.endsWith("/allreduce/state/total-steps")) {
                    arTotalSteps = (int) longFrom(val);
                    updated = true;

                } else {
                    LOG.trace("Unrecognised path: {}", pathStr);
                }
            } catch (Exception e) {
                LOG.warn("Failed to parse update for path {}: {}", pathStr, e.getMessage());
            }
        }

        if (!updated) return null;

        List<Double> qList = new ArrayList<>(8);
        for (double d : qDepths) qList.add(d);

        return FabricSnapshot.builder()
            .timestampNs(notif.getTimestamp())
            .bufferWatermarkPct(round2(bwm))
            .pfcPauseRate(round2(pfcRate))
            .ecnMarkRatePct(round2(ecnRate))
            .linkUtilPct(round2(linkUtil))
            .queueDepthsPct(qList)
            .rxBytesTotal(rxBytes)
            .txBytesTotal(txBytes)
            .pfcFramesTotal(pfcTotal)
            .ecnMarkedPktsTotal(ecnTotal)
            .dropsTotal(drops)
            .arPhase(arPhase != null ? arPhase : "IDLE")
            .arStep(arStep)
            .arTotalSteps(arTotalSteps)
            .build();
    }

    // ─── TypedValue extractors ────────────────────────────────────────────────

    private static double doubleFrom(TypedValue v) {
        return switch (v.getValueCase()) {
            case FLOAT_VAL   -> v.getFloatVal();
            case UINT_VAL    -> (double) v.getUintVal();
            case INT_VAL     -> (double) v.getIntVal();
            case STRING_VAL  -> Double.parseDouble(v.getStringVal());
            default          -> 0.0;
        };
    }

    private static long longFrom(TypedValue v) {
        return switch (v.getValueCase()) {
            case UINT_VAL    -> v.getUintVal();
            case INT_VAL     -> v.getIntVal();
            case FLOAT_VAL   -> (long) v.getFloatVal();
            case STRING_VAL  -> Long.parseLong(v.getStringVal());
            default          -> 0L;
        };
    }

    private static String stringFrom(TypedValue v) {
        return switch (v.getValueCase()) {
            case STRING_VAL  -> v.getStringVal();
            case ASCII_VAL   -> v.getAsciiVal();
            case UINT_VAL    -> String.valueOf(v.getUintVal());
            case INT_VAL     -> String.valueOf(v.getIntVal());
            default          -> "";
        };
    }

    // ─── Path helpers ─────────────────────────────────────────────────────────

    /**
     * Extract queue index from a path segment like {@code [name=Q3]}.
     * Returns -1 if not parseable.
     */
    private static int parseQueueIndex(String path) {
        // Look for [name=Q<n>] pattern
        int start = path.indexOf("[name=Q");
        if (start < 0) return -1;
        start += 7; // skip "[name=Q"
        int end = path.indexOf(']', start);
        if (end < 0) return -1;
        try {
            return Integer.parseInt(path.substring(start, end));
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }
}
