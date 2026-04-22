package org.opendaylight.demo.sonic.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.opendaylight.demo.sonic.gnmi.GnmiPathHelper;
import org.opendaylight.demo.sonic.gnmi.SonicGnmiClient;
import org.opendaylight.demo.sonic.telemetry.FabricSnapshot;
import org.opendaylight.demo.sonic.telemetry.TelemetryCache;
import org.opendaylight.demo.sonic.telemetry.TelemetryCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Single servlet registered at {@code /sonic-demo/*} that serves:
 *
 * <pre>
 *   GET  /sonic-demo/              → dashboard HTML (index.html from bundle resources)
 *   GET  /sonic-demo/index.html    → same HTML
 *   GET  /sonic-demo/api/snapshot  → latest FabricSnapshot as JSON
 *   GET  /sonic-demo/api/history   → rolling history array as JSON
 *   GET  /sonic-demo/api/status    → collector / gNMI connection status
 *   GET  /sonic-demo/api/paths     → list of subscribed YANG paths
 *   POST /sonic-demo/api/allreduce/trigger  → trigger AllReduce on SONiC sim via gNMI Set
 *   POST /sonic-demo/api/allreduce/stop     → reset/stop AllReduce
 * </pre>
 *
 * <p>The HTML page is bundled as {@code /web/index.html} inside the JAR and
 * streamed directly — no file system access needed.
 *
 * <p>Registered with the OSGi HttpService via Blueprint XML.
 */
public class DashboardServlet extends HttpServlet {

    private static final Logger LOG = LoggerFactory.getLogger(DashboardServlet.class);
    private static final long   serialVersionUID = 1L;

    private static final String HTML_RESOURCE = "/web/index.html";
    private static final String JSON_CT       = "application/json;charset=UTF-8";
    private static final String HTML_CT       = "text/html;charset=UTF-8";

    private final TelemetryCache     cache;
    private final TelemetryCollector collector;
    private final ObjectMapper       json = new ObjectMapper();

    // Cache the HTML bytes at first load to avoid repeated classloader lookups
    private volatile byte[] htmlCache;

    public DashboardServlet(TelemetryCache cache, TelemetryCollector collector) {
        this.cache     = cache;
        this.collector = collector;
    }

    // ── HTTP dispatch ─────────────────────────────────────────────────────────

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp)
            throws IOException {
        String path = req.getPathInfo();
        if (path == null) path = "/";

        // CORS — allow all for the demo dashboard
        setCorsHeaders(resp);

        switch (path) {
            case "/", "/index.html", "" -> serveHtml(resp);
            case "/api/snapshot"        -> serveSnapshot(resp);
            case "/api/history"         -> serveHistory(resp);
            case "/api/status"          -> serveStatus(resp);
            case "/api/paths"           -> servePaths(resp);
            default                     -> resp.sendError(404, "Not found: " + path);
        }
    }

    @Override
    protected void doPost(HttpServletRequest req, HttpServletResponse resp)
            throws IOException {
        String path = req.getPathInfo();
        if (path == null) path = "/";

        setCorsHeaders(resp);

        switch (path) {
            case "/api/allreduce/trigger" -> triggerAllReduce(req, resp);
            case "/api/allreduce/stop"    -> stopAllReduce(resp);
            default                       -> resp.sendError(404, "Not found: " + path);
        }
    }

    @Override
    protected void doOptions(HttpServletRequest req, HttpServletResponse resp) {
        // Pre-flight CORS
        setCorsHeaders(resp);
        resp.setStatus(204);
    }

    // ── Handlers ─────────────────────────────────────────────────────────────

    private void serveHtml(HttpServletResponse resp) throws IOException {
        if (htmlCache == null) {
            try (InputStream is = getClass().getResourceAsStream(HTML_RESOURCE)) {
                if (is == null) {
                    resp.sendError(500, "Dashboard HTML resource not found: " + HTML_RESOURCE);
                    return;
                }
                htmlCache = is.readAllBytes();
            }
        }
        resp.setContentType(HTML_CT);
        resp.setContentLength(htmlCache.length);
        resp.getOutputStream().write(htmlCache);
    }

    private void serveSnapshot(HttpServletResponse resp) throws IOException {
        resp.setContentType(JSON_CT);
        json.writeValue(resp.getWriter(), snapshotToJson(cache.getLatest()));
    }

    private void serveHistory(HttpServletResponse resp) throws IOException {
        List<FabricSnapshot> history = cache.getHistory();
        ArrayNode arr = json.createArrayNode();
        for (FabricSnapshot s : history) {
            arr.add(snapshotToJson(s));
        }
        resp.setContentType(JSON_CT);
        json.writeValue(resp.getWriter(), arr);
    }

    private void serveStatus(HttpServletResponse resp) throws IOException {
        ObjectNode node = json.createObjectNode();
        node.put("collectorRunning",    collector.isRunning());
        node.put("hasData",             cache.hasData());
        node.put("totalNotifications",  cache.getUpdateCount());
        node.put("gnmiHost",            collector.getGnmiHost());
        node.put("gnmiPort",            collector.getGnmiPort());
        node.put("historySize",         cache.getHistory().size());
        node.put("latestPhase",         cache.getLatest().arPhase);
        resp.setContentType(JSON_CT);
        json.writeValue(resp.getWriter(), node);
    }

    private void servePaths(HttpServletResponse resp) throws IOException {
        List<String> paths = GnmiPathHelper.subscriptionPaths();
        ObjectNode node = json.createObjectNode();
        node.put("count", paths.size());
        ArrayNode arr = json.createArrayNode();
        paths.forEach(arr::add);
        node.set("paths", arr);
        resp.setContentType(JSON_CT);
        json.writeValue(resp.getWriter(), node);
    }

    private void triggerAllReduce(HttpServletRequest req, HttpServletResponse resp)
            throws IOException {
        // Parse optional JSON body for num_gpus / data_size_gb
        int    numGpus   = 8;
        double dataSizeGb = 4.0;

        try {
            byte[] body = req.getInputStream().readAllBytes();
            if (body.length > 0) {
                ObjectNode params = (ObjectNode) json.readTree(body);
                if (params.has("num_gpus"))    numGpus    = params.get("num_gpus").asInt(8);
                if (params.has("data_size_gb")) dataSizeGb = params.get("data_size_gb").asDouble(4.0);
            }
        } catch (Exception e) {
            LOG.warn("Could not parse trigger request body: {}", e.getMessage());
        }

        // Forward to SONiC simulator via gNMI Set
        // The SONiC simulator treats these as config updates that set parameters
        // for the next AllReduce.  The actual trigger is a separate path.
        //
        // NOTE: The SONiC Python simulator also exposes a REST API trigger at
        // POST :8080/allreduce/trigger.  For the gNMI southbound demo we use
        // gNMI Set to the simulator's config paths, which the simulator wires
        // to its trigger logic.  See SonicGnmiClient.setConfig().
        //
        // We use a transient client here so the main subscription stream is unaffected.
        final int finalNumGpus    = numGpus;
        final double finalDataSizeGb = dataSizeGb;

        Thread.ofVirtual().start(() -> {
            try (SonicGnmiClient triggerClient = new SonicGnmiClient(
                    collector.getGnmiHost(), collector.getGnmiPort(), 500, 3000)) {
                triggerClient.setConfig(
                    "/sonic-fabric:fabric/config/num-gpus",    (long) finalNumGpus);
                triggerClient.setConfig(
                    "/sonic-fabric:fabric/config/data-size-gb", finalDataSizeGb);
                // The simulator's gNMI Set handler triggers allreduce when it
                // receives a data-size-gb update.  Alternatively the REST API
                // path is used if Set isn't triggering — see README.
                LOG.info("AllReduce triggered via gNMI Set: gpus={} data={}GiB",
                    finalNumGpus, finalDataSizeGb);
            } catch (Exception e) {
                LOG.warn("AllReduce gNMI Set failed: {}", e.getMessage());
            }
        });

        ObjectNode result = json.createObjectNode();
        result.put("triggered",       true);
        result.put("num_gpus",        numGpus);
        result.put("data_size_gb",    dataSizeGb);
        result.put("expected_steps",  2 * (numGpus - 1));
        resp.setContentType(JSON_CT);
        json.writeValue(resp.getWriter(), result);
    }

    private void stopAllReduce(HttpServletResponse resp) throws IOException {
        // No direct stop path in the simulator — it drains naturally.
        ObjectNode result = json.createObjectNode();
        result.put("message", "AllReduce drains naturally; no stop action available");
        resp.setContentType(JSON_CT);
        json.writeValue(resp.getWriter(), result);
    }

    // ── JSON serialisation ────────────────────────────────────────────────────

    private ObjectNode snapshotToJson(FabricSnapshot s) {
        ObjectNode n = json.createObjectNode();
        n.put("timestamp_ns",           s.timestampNs);
        n.put("collected_at_ms",        s.collectedAtMs);
        n.put("buffer_watermark_pct",   s.bufferWatermarkPct);
        n.put("pfc_pause_rate",         s.pfcPauseRate);
        n.put("ecn_mark_rate_pct",      s.ecnMarkRatePct);
        n.put("link_util_pct",          s.linkUtilPct);
        ArrayNode qArr = json.createArrayNode();
        s.queueDepthsPct.forEach(qArr::add);
        n.set("queue_depths_pct",       qArr);
        n.put("rx_bytes_total",         s.rxBytesTotal);
        n.put("tx_bytes_total",         s.txBytesTotal);
        n.put("pfc_frames_total",       s.pfcFramesTotal);
        n.put("ecn_marked_pkts_total",  s.ecnMarkedPktsTotal);
        n.put("drops_total",            s.dropsTotal);
        n.put("ar_phase",               s.arPhase);
        n.put("ar_step",                s.arStep);
        n.put("ar_total_steps",         s.arTotalSteps);
        return n;
    }

    // ── CORS helpers ──────────────────────────────────────────────────────────

    private static void setCorsHeaders(HttpServletResponse resp) {
        resp.setHeader("Access-Control-Allow-Origin",  "*");
        resp.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
        resp.setHeader("Access-Control-Allow-Headers", "Content-Type, Accept");
    }
}
