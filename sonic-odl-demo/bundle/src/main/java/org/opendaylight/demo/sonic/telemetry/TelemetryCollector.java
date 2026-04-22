package org.opendaylight.demo.sonic.telemetry;

import org.opendaylight.demo.sonic.gnmi.GnmiPathHelper;
import org.opendaylight.demo.sonic.gnmi.NotificationParser;
import org.opendaylight.demo.sonic.gnmi.SonicGnmiClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * OSGi service (managed by Blueprint) that:
 * <ol>
 *   <li>Creates and owns the {@link SonicGnmiClient}.</li>
 *   <li>Runs a dedicated thread that subscribes to the SONiC gNMI simulator.</li>
 *   <li>Parses incoming Notifications and stores them in {@link TelemetryCache}.</li>
 * </ol>
 *
 * <p>Blueprint XML wires this as a singleton bean with
 * {@code init-method="start"} and {@code destroy-method="stop"}.
 *
 * <h3>Configuration</h3>
 * <p>All fields have defaults suitable for the local demo but can be overridden
 * in the Blueprint XML or via Karaf Config Admin (see karaf/etc/sonic-demo.cfg).
 */
public class TelemetryCollector {

    private static final Logger LOG = LoggerFactory.getLogger(TelemetryCollector.class);

    // ── Configuration (injected by Blueprint) ────────────────────────────────

    private String gnmiHost            = "localhost";
    private int    gnmiPort            = 9339;
    private long   sampleIntervalMs    = 500;
    private long   reconnectDelayMs    = 3_000;

    // ── Runtime state ─────────────────────────────────────────────────────────

    private final TelemetryCache  cache;
    private SonicGnmiClient       client;
    private Thread                subscriberThread;
    private final AtomicBoolean   running = new AtomicBoolean(false);

    // Reconnect stats
    private volatile long  lastConnectAttemptMs = 0;
    private volatile long  totalNotifications   = 0;

    public TelemetryCollector(TelemetryCache cache) {
        this.cache = cache;
    }

    // ── Blueprint lifecycle ───────────────────────────────────────────────────

    /** Called by Blueprint after all dependencies are injected. */
    public void start() {
        LOG.info("TelemetryCollector starting → gNMI {}:{}", gnmiHost, gnmiPort);
        running.set(true);

        client = new SonicGnmiClient(gnmiHost, gnmiPort, sampleIntervalMs, reconnectDelayMs);

        subscriberThread = new Thread(this::subscriberLoop, "sonic-gnmi-subscriber");
        subscriberThread.setDaemon(true);
        subscriberThread.start();

        LOG.info("TelemetryCollector started (sampleInterval={}ms)", sampleIntervalMs);
    }

    /** Called by Blueprint on bundle stop / container shutdown. */
    public void stop() {
        LOG.info("TelemetryCollector stopping…");
        running.set(false);
        if (client != null) {
            client.close();
        }
        if (subscriberThread != null) {
            subscriberThread.interrupt();
            try {
                subscriberThread.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        LOG.info("TelemetryCollector stopped. Total notifications processed: {}",
            totalNotifications);
    }

    // ── Status / diagnostics ──────────────────────────────────────────────────

    public boolean isRunning()               { return running.get(); }
    public long    getTotalNotifications()   { return totalNotifications; }
    public long    getLastConnectAttemptMs() { return lastConnectAttemptMs; }
    public String  getGnmiHost()             { return gnmiHost; }
    public int     getGnmiPort()             { return gnmiPort; }

    // ── Configuration setters (called by Blueprint) ───────────────────────────

    public void setGnmiHost(String gnmiHost)               { this.gnmiHost = gnmiHost; }
    public void setGnmiPort(int gnmiPort)                  { this.gnmiPort = gnmiPort; }
    public void setSampleIntervalMs(long sampleIntervalMs) { this.sampleIntervalMs = sampleIntervalMs; }
    public void setReconnectDelayMs(long reconnectDelayMs) { this.reconnectDelayMs = reconnectDelayMs; }

    // ── Private subscriber loop ───────────────────────────────────────────────

    private void subscriberLoop() {
        // Set TCCL to bundle classloader so gRPC ServiceLoader finds
        // NameResolverProvider, LoadBalancerProvider, etc.
        Thread.currentThread().setContextClassLoader(this.getClass().getClassLoader());

        List<String> paths = GnmiPathHelper.subscriptionPaths();
        LOG.info("Subscribing to {} YANG paths on {}:{}", paths.size(), gnmiHost, gnmiPort);

        // Log available Capabilities first (also validates connectivity)
        try {
            lastConnectAttemptMs = System.currentTimeMillis();
            client.capabilities();
            LOG.info("gNMI Capabilities OK — simulator is reachable");
        } catch (Throwable t) {
            LOG.warn("Capabilities check failed (simulator may not be ready yet): {} — {}",
                t.getClass().getSimpleName(), t.getMessage(), t);
        }

        // Notification parser is stateful — stays on this thread
        NotificationParser parser = new NotificationParser();

        try {
            client.subscribeBlocking(paths, notification -> {
                totalNotifications++;
                FabricSnapshot snap = parser.process(notification);
                if (snap != null) {
                    cache.update(snap);
                    if (totalNotifications % 100 == 0) {
                        LOG.debug("gNMI snapshot #{}: {}", totalNotifications, snap);
                    }
                }
            });
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.info("Subscriber thread interrupted");
        } catch (Throwable t) {
            if (running.get()) {
                LOG.error("Subscriber loop exited unexpectedly: {} — {}",
                    t.getClass().getSimpleName(), t.getMessage(), t);
            }
        }
    }
}
