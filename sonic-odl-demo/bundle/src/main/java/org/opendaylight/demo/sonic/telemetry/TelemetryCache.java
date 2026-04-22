package org.opendaylight.demo.sonic.telemetry;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Thread-safe, lock-free store for the latest {@link FabricSnapshot}.
 *
 * <p>A rolling history window (default 120 snapshots ≈ 60 s at 500 ms sample
 * interval) is maintained under a separate lock for the time-series chart.
 */
public final class TelemetryCache {

    private static final int DEFAULT_HISTORY = 120;

    private final AtomicReference<FabricSnapshot> latest =
        new AtomicReference<>(FabricSnapshot.empty());

    private final AtomicLong updateCount = new AtomicLong(0);

    private final Deque<FabricSnapshot> history = new ArrayDeque<>();
    private final int maxHistory;

    public TelemetryCache() {
        this(DEFAULT_HISTORY);
    }

    public TelemetryCache(int maxHistory) {
        this.maxHistory = maxHistory;
    }

    /** Store a new snapshot. Called from the gNMI subscriber thread. */
    public void update(FabricSnapshot snap) {
        latest.set(snap);
        updateCount.incrementAndGet();
        synchronized (history) {
            history.addLast(snap);
            while (history.size() > maxHistory) {
                history.pollFirst();
            }
        }
    }

    /** Return the most recent snapshot (never null — returns empty() before first update). */
    public FabricSnapshot getLatest() {
        return latest.get();
    }

    /** Return a copy of the rolling history, oldest first. */
    public List<FabricSnapshot> getHistory() {
        synchronized (history) {
            return new ArrayList<>(history);
        }
    }

    /** Total number of snapshots received since startup. */
    public long getUpdateCount() {
        return updateCount.get();
    }

    /** True if at least one snapshot has been received from gNMI. */
    public boolean hasData() {
        return updateCount.get() > 0;
    }
}
