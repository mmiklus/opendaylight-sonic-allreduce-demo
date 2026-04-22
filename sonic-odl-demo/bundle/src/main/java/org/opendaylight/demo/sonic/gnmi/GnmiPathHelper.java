package org.opendaylight.demo.sonic.gnmi;

import gnmi.Gnmi.Path;
import gnmi.Gnmi.PathElem;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Utilities for building and decoding gNMI {@link Path} objects.
 *
 * <p>Supports the standard YANG path notation used by SONiC:
 * <pre>
 *   /sonic-buffer:sonic-buffer/BUFFER_POOL_TABLE
 *     /BUFFER_POOL_TABLE_LIST[name=ingress_lossless_pool]/watermark_percent
 * </pre>
 */
public final class GnmiPathHelper {

    private GnmiPathHelper() {}

    /**
     * Parse a slash-delimited YANG path string into a gNMI {@link Path}.
     * Each segment may carry key predicates: {@code elem[key=val,k2=v2]}.
     */
    public static Path fromString(String pathStr) {
        Path.Builder pb = Path.newBuilder();
        String cleaned = pathStr.startsWith("/") ? pathStr.substring(1) : pathStr;
        if (cleaned.isEmpty()) {
            return pb.build();   // root path
        }
        for (String segment : cleaned.split("/")) {
            if (segment.isEmpty()) continue;
            pb.addElem(parseElem(segment));
        }
        return pb.build();
    }

    /**
     * Reconstruct a printable YANG path string from a gNMI {@link Path}.
     * Useful for logging and map lookups.
     */
    public static String toString(Path path) {
        if (path == null || path.getElemCount() == 0) return "/";
        StringBuilder sb = new StringBuilder();
        for (PathElem elem : path.getElemList()) {
            sb.append('/').append(elem.getName());
            if (!elem.getKeyMap().isEmpty()) {
                sb.append('[');
                boolean first = true;
                for (Map.Entry<String, String> kv : elem.getKeyMap().entrySet()) {
                    if (!first) sb.append(',');
                    sb.append(kv.getKey()).append('=').append(kv.getValue());
                    first = false;
                }
                sb.append(']');
            }
        }
        return sb.toString();
    }

    // ── Canonical paths for the SONiC simulator ──────────────────────────────

    /** Buffer pool watermark as a percentage of the shared pool. */
    public static final String BUFFER_WM_PCT =
        "/sonic-buffer:sonic-buffer/BUFFER_POOL_TABLE"
        + "/BUFFER_POOL_TABLE_LIST[name=ingress_lossless_pool]"
        + "/watermark_percent";

    /** PFC PAUSE frame rate (all queues, /s). */
    public static final String PFC_RATE =
        "/oc-qos:qos/pfc-watchdog/state/counters/pause-frames-per-second";

    /** ECN marking rate on Q4 (RoCE data), percent. */
    public static final String ECN_RATE_Q4 =
        "/oc-qos:qos/interfaces/interface[name=Ethernet0]"
        + "/output/queues/queue[name=Q4]/wred/state/ecn-mark-rate-percent";

    /** Average uplink utilisation on Ethernet0, percent. */
    public static final String LINK_UTIL =
        "/oc-if:interfaces/interface[name=Ethernet0]/state/utilization-percent";

    /** Q3 (RoCE ctrl) watermark percent. */
    public static final String Q3_WM =
        "/sonic-buffer:sonic-buffer/PERIODIC_WATERMARKS"
        + "/PERIODIC_WATERMARKS_LIST[name=Q3]/watermark_percent";

    /** Q4 (RoCE data) watermark percent. */
    public static final String Q4_WM =
        "/sonic-buffer:sonic-buffer/PERIODIC_WATERMARKS"
        + "/PERIODIC_WATERMARKS_LIST[name=Q4]/watermark_percent";

    /** Per-queue watermarks Q0–Q7 (indexed). */
    public static List<String> allQueueWatermarks() {
        List<String> paths = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            paths.add("/sonic-buffer:sonic-buffer/PERIODIC_WATERMARKS"
                + "/PERIODIC_WATERMARKS_LIST[name=Q" + i + "]/watermark_percent");
        }
        return paths;
    }

    /** Total received PFC PAUSE frames (counter). */
    public static final String PFC_FRAMES_TOTAL =
        "/oc-qos:qos/pfc-watchdog/state/counters/rx-pfc-pause-pkts";

    /** Total ECN-marked packets (aggregate). */
    public static final String ECN_TOTAL =
        "/oc-qos:qos/interfaces/interface[name=Ethernet0]"
        + "/output/queues/queue[name=Q4]/wred/state/ecn-marked-pkts";

    /** Ingress octets on uplink (for Rx byte counter). */
    public static final String RX_OCTETS =
        "/oc-if:interfaces/interface[name=Ethernet0]/state/counters/in-octets";

    /** Egress octets on uplink (for Tx byte counter). */
    public static final String TX_OCTETS =
        "/oc-if:interfaces/interface[name=Ethernet0]/state/counters/out-octets";

    /** Output discards on uplink (drop counter). */
    public static final String DROPS =
        "/oc-if:interfaces/interface[name=Ethernet0]/state/counters/out-discards";

    /** AllReduce phase (string: IDLE / SCATTER_REDUCE / ALLGATHER / DRAIN). */
    public static final String AR_PHASE =
        "/sonic-fabric:fabric/allreduce/state/phase";

    /** AllReduce current step index. */
    public static final String AR_STEP =
        "/sonic-fabric:fabric/allreduce/state/step";

    /** AllReduce total steps (2*(N-1)). */
    public static final String AR_TOTAL_STEPS =
        "/sonic-fabric:fabric/allreduce/state/total-steps";

    /**
     * The complete set of paths that the collector subscribes to.
     * Each will be requested in a single gNMI SubscriptionList.
     */
    public static List<String> subscriptionPaths() {
        List<String> paths = new ArrayList<>();
        paths.add(BUFFER_WM_PCT);
        paths.add(PFC_RATE);
        paths.add(ECN_RATE_Q4);
        paths.add(LINK_UTIL);
        paths.addAll(allQueueWatermarks());
        paths.add(PFC_FRAMES_TOTAL);
        paths.add(ECN_TOTAL);
        paths.add(RX_OCTETS);
        paths.add(TX_OCTETS);
        paths.add(DROPS);
        paths.add(AR_PHASE);
        paths.add(AR_STEP);
        paths.add(AR_TOTAL_STEPS);
        return paths;
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    private static PathElem parseElem(String segment) {
        PathElem.Builder eb = PathElem.newBuilder();
        int bracketStart = segment.indexOf('[');
        if (bracketStart < 0) {
            eb.setName(segment);
        } else {
            eb.setName(segment.substring(0, bracketStart));
            String keysPart = segment.substring(bracketStart + 1);
            if (keysPart.endsWith("]")) {
                keysPart = keysPart.substring(0, keysPart.length() - 1);
            }
            // Support comma-separated key=value pairs
            for (String kv : keysPart.split(",")) {
                int eq = kv.indexOf('=');
                if (eq > 0) {
                    eb.putKey(kv.substring(0, eq).trim(), kv.substring(eq + 1).trim());
                }
            }
        }
        return eb.build();
    }
}
