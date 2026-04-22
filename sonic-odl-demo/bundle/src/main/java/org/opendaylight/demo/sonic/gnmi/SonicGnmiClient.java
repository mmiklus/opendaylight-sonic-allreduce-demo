package org.opendaylight.demo.sonic.gnmi;

import gnmi.Gnmi.*;
import io.grpc.stub.StreamObserver;
import org.opendaylight.gnmi.connector.configuration.SecurityFactory;
import org.opendaylight.gnmi.connector.configuration.SessionConfiguration;
import org.opendaylight.gnmi.connector.gnmi.session.api.GnmiSession;
import org.opendaylight.gnmi.connector.gnmi.session.impl.GnmiSessionFactoryImpl;
import org.opendaylight.gnmi.connector.session.SessionManagerFactoryImpl;
import org.opendaylight.gnmi.connector.session.api.SessionManager;
import org.opendaylight.gnmi.connector.session.api.SessionProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Thin wrapper around the ODL gnmi-connector library that manages the
 * session lifecycle and the Subscribe stream to the SONiC gNMI simulator.
 *
 * <p>Delegates to {@link GnmiSession} from the OpenDaylight gNMI connector
 * for all gRPC operations (Capabilities, Get, Set, Subscribe).
 *
 * <h3>Subscribe strategy</h3>
 * <p>Uses a STREAM subscription with SAMPLE mode at a configurable interval
 * (default 500 ms) for all paths in {@link GnmiPathHelper#subscriptionPaths()}.
 *
 * <h3>Reconnection</h3>
 * <p>If the stream is broken (I/O error, server restart) the collector thread
 * detects the error and schedules a reconnect after {@code reconnectDelayMs}.
 */
public class SonicGnmiClient implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(SonicGnmiClient.class);

    private final String  host;
    private final int     port;
    private final long    sampleIntervalNs;   // nanoseconds for gNMI sample_interval
    private final long    reconnectDelayMs;

    private final SessionManager sessionManager;
    private volatile SessionProvider sessionProvider;
    private volatile boolean closed = false;

    /**
     * @param host             hostname of the SONiC gNMI simulator (default "localhost")
     * @param port             gNMI gRPC port (default 9339)
     * @param sampleIntervalMs gNMI SAMPLE interval in milliseconds (default 500)
     * @param reconnectDelayMs delay before reconnect attempt on error (default 3000)
     */
    public SonicGnmiClient(String host, int port,
                           long sampleIntervalMs, long reconnectDelayMs) {
        this.host             = host;
        this.port             = port;
        this.sampleIntervalNs = sampleIntervalMs * 1_000_000L;
        this.reconnectDelayMs = reconnectDelayMs;

        // Bootstrap the ODL gnmi-connector session manager (no TLS for demo)
        this.sessionManager = new SessionManagerFactoryImpl(new GnmiSessionFactoryImpl())
            .createSessionManager(SecurityFactory.createInsecureGnmiSecurity());
    }

    // ─── Capabilities ────────────────────────────────────────────────────────

    /**
     * Issue a Capabilities RPC and log the result.
     * Called once on startup to verify connectivity.
     */
    public CapabilityResponse capabilities() throws Exception {
        GnmiSession session = ensureSession();
        CapabilityResponse resp = session.capabilities(
            CapabilityRequest.newBuilder().build()).get(5, TimeUnit.SECONDS);
        LOG.info("gNMI Capabilities: version={} models={}",
            resp.getGNMIVersion(), resp.getSupportedModelsList().stream()
                .map(m -> m.getName() + "@" + m.getVersion())
                .toList());
        return resp;
    }

    // ─── Get (single fetch) ──────────────────────────────────────────────────

    /**
     * Perform a gNMI Get for the given list of path strings.
     * Returns the first Notification from the response.
     */
    public Notification get(List<String> pathStrings) throws Exception {
        GnmiSession session = ensureSession();
        GetRequest.Builder req = GetRequest.newBuilder();
        for (String p : pathStrings) {
            req.addPath(GnmiPathHelper.fromString(p));
        }
        GetResponse resp = session.get(req.build()).get(5, TimeUnit.SECONDS);
        if (resp.getNotificationCount() == 0) return Notification.getDefaultInstance();
        return resp.getNotification(0);
    }

    // ─── Subscribe (streaming) ───────────────────────────────────────────────

    /**
     * Start a blocking gNMI STREAM subscription.
     *
     * <p>This method blocks the calling thread until the stream ends or
     * {@link #close()} is called.  It should be run in a dedicated thread
     * (managed by {@link org.opendaylight.demo.sonic.telemetry.TelemetryCollector}).
     *
     * @param paths           YANG path strings to subscribe to
     * @param onNotification  callback invoked for each Notification received
     * @throws InterruptedException if the thread is interrupted during reconnect sleep
     */
    public void subscribeBlocking(List<String> paths,
                                  Consumer<Notification> onNotification)
            throws InterruptedException {

        while (!closed) {
            try {
                GnmiSession session = ensureSession();
                doSubscribe(session, paths, onNotification);
            } catch (Throwable t) {
                if (closed) break;
                LOG.warn("gNMI stream error ({}), reconnecting in {}ms: {} — {}",
                    host + ":" + port, reconnectDelayMs,
                    t.getClass().getSimpleName(), t.getMessage(), t);
                Thread.sleep(reconnectDelayMs);
                resetSession();
            }
        }
        LOG.info("gNMI subscription loop exited");
    }

    /**
     * Trigger an AllReduce via gNMI Set on the simulator's config path (float value).
     */
    public void setConfig(String path, double value) {
        try {
            GnmiSession session = ensureSession();
            Update upd = Update.newBuilder()
                .setPath(GnmiPathHelper.fromString(path))
                .setVal(TypedValue.newBuilder().setFloatVal((float) value).build())
                .build();
            session.set(SetRequest.newBuilder().addUpdate(upd).build())
                .get(3, TimeUnit.SECONDS);
            LOG.debug("gNMI Set {} = {}", path, value);
        } catch (Exception e) {
            LOG.warn("gNMI Set failed for {}: {}", path, e.getMessage());
        }
    }

    /**
     * gNMI Set for integer config fields — encodes as uint_val so the simulator
     * can parse the value correctly (float_val is silently ignored for int fields).
     */
    public void setConfig(String path, long value) {
        try {
            GnmiSession session = ensureSession();
            Update upd = Update.newBuilder()
                .setPath(GnmiPathHelper.fromString(path))
                .setVal(TypedValue.newBuilder().setUintVal(value).build())
                .build();
            session.set(SetRequest.newBuilder().addUpdate(upd).build())
                .get(3, TimeUnit.SECONDS);
            LOG.debug("gNMI Set {} = {}", path, value);
        } catch (Exception e) {
            LOG.warn("gNMI Set failed for {}: {}", path, e.getMessage());
        }
    }

    // ─── Lifecycle ────────────────────────────────────────────────────────────

    @Override
    public void close() {
        closed = true;
        resetSession();
        LOG.info("gNMI client to {}:{} closed", host, port);
    }

    // ─── Private helpers ──────────────────────────────────────────────────────

    private GnmiSession ensureSession() {
        if (sessionProvider == null) {
            LOG.info("Opening gNMI session → {}:{} (via ODL gnmi-connector)", host, port);
            SessionConfiguration config = new SessionConfiguration(
                new InetSocketAddress(host, port), true /* plaintext */);
            sessionProvider = sessionManager.createSession(config);
        }
        return sessionProvider.getGnmiSession();
    }

    private void resetSession() {
        if (sessionProvider != null) {
            try {
                sessionProvider.close();
            } catch (Exception e) {
                LOG.debug("Error closing session: {}", e.getMessage());
            }
            sessionProvider = null;
        }
    }

    /**
     * Build and execute one Subscribe STREAM session.  Blocks until the
     * server closes the stream or an error occurs.
     */
    private void doSubscribe(GnmiSession session,
                             List<String> paths,
                             Consumer<Notification> onNotification) {

        // Build SubscriptionList
        SubscriptionList.Builder subList = SubscriptionList.newBuilder()
            .setMode(SubscriptionList.Mode.STREAM)
            .setEncoding(Encoding.PROTO);

        for (String pathStr : paths) {
            subList.addSubscription(
                Subscription.newBuilder()
                    .setPath(GnmiPathHelper.fromString(pathStr))
                    .setMode(SubscriptionMode.SAMPLE)
                    .setSampleInterval(sampleIntervalNs)
                    .build()
            );
        }

        SubscribeRequest firstMsg = SubscribeRequest.newBuilder()
            .setSubscribe(subList.build())
            .build();

        // Latch released when stream completes or errors
        CountDownLatch latch = new CountDownLatch(1);
        final Throwable[] streamError = {null};

        // Use GnmiSession.subscribe() — returns the request observer
        StreamObserver<SubscribeRequest> requestObserver =
            session.subscribe(new StreamObserver<SubscribeResponse>() {

                @Override
                public void onNext(SubscribeResponse resp) {
                    if (resp.hasSyncResponse()) {
                        LOG.info("gNMI initial sync complete ({} paths)", paths.size());
                        return;
                    }
                    if (resp.hasUpdate()) {
                        try {
                            onNotification.accept(resp.getUpdate());
                        } catch (Exception e) {
                            LOG.warn("Notification handler error: {}", e.getMessage());
                        }
                    }
                }

                @Override
                public void onError(Throwable t) {
                    LOG.warn("gNMI Subscribe stream error: {} — {}",
                        t.getClass().getSimpleName(), t.getMessage(), t);
                    streamError[0] = t;
                    latch.countDown();
                }

                @Override
                public void onCompleted() {
                    latch.countDown();
                }
            });

        // Send the subscription request then half-close the sending side
        requestObserver.onNext(firstMsg);
        requestObserver.onCompleted();

        // Block here until the stream ends
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        if (streamError[0] != null && !closed) {
            throw new RuntimeException("gNMI stream error", streamError[0]);
        }
    }
}
