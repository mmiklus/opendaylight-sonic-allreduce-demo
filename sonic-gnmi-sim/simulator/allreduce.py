"""
allreduce.py – Ring-AllReduce traffic simulation engine
=======================================================
Models NCCL-style ring-AllReduce used in GPU training jobs.

Algorithm phases
----------------
  Phase 1: Scatter-Reduce  (N−1 steps, each GPU sends data_size/N bytes)
  Phase 2: AllGather       (N−1 steps, same volume)

Total traffic per link ≈  2 × data_size × (N−1)/N  bytes

During each phase the simulator ramps up fabric metrics:
  • buffer_watermark_pct  – shared buffer pool fill on ingress ports
  • pfc_pause_rate        – PFC PAUSE frames/sec (Q3 RoCE ctrl, Q4 RoCE data)
  • ecn_mark_rate_pct     – % of packets marked CE (DCQCN onset)
  • link_util_pct         – average inter-switch link utilisation
  • queue_depths_pct      – per-queue buffer occupancy (8 queues, CoS0-7)
"""

import math
import time
import random
import threading
import logging
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Dict, List, Optional, Callable

logger = logging.getLogger("allreduce")


class ARPhase(Enum):
    IDLE          = auto()
    SCATTER_REDUCE = auto()
    ALLGATHER     = auto()
    DRAIN         = auto()


@dataclass
class AllReduceConfig:
    # Topology
    num_gpus: int        = 8       # GPUs participating in collective
    num_rails: int       = 4       # RoCE rail count (links per GPU)
    spine_count: int     = 4       # spine switches
    leaf_count: int      = 4       # leaf / ToR switches

    # Workload
    data_size_gb: float  = 4.0     # gradient tensor size (GiB) per step
    iteration_interval_s: float = 8.0   # seconds between training iterations
    burst_factor: float  = 1.4     # traffic burstiness above average (BDP inflation)

    # Fabric parameters
    link_speed_gbps: float  = 400.0   # 400GbE spine-leaf links
    buffer_total_kb: float  = 48000.0 # shared buffer pool (48 MB SONiC default)
    ecn_kmin_pct: float     = 15.0    # ECN onset (% of shared buffer)
    ecn_kmax_pct: float     = 45.0    # ECN saturation
    pfc_xoff_pct: float     = 65.0    # PFC Xoff threshold
    dcqcn_ramp_factor: float = 0.7    # how quickly DCQCN suppresses traffic

    # Noise
    noise_sigma: float = 0.08     # fractional Gaussian noise on all metrics


@dataclass
class FabricSnapshot:
    """Point-in-time fabric telemetry — mirrors SONiC YANG leaves."""
    timestamp_ns: int = 0

    # /sonic-buffer:sonic-buffer/BUFFER_POOL_TABLE/ …/used_watermark_bytes
    buffer_watermark_pct: float = 0.0

    # /oc-qos:qos/pfc-watchdog/state/counters/…/pause_frames_per_second
    pfc_pause_rate: float = 0.0

    # /oc-qos:qos/interfaces/…/wred/state/ecn-marked-pkts  (delta/s)
    ecn_mark_rate_pct: float = 0.0

    # /oc-if:interfaces/interface/state/counters/{in,out}-octets → util%
    link_util_pct: float = 0.0

    # 8 queues: CoS 0-7  (% of per-queue guaranteed + shared)
    # Q3 = RoCE control (CNP), Q4 = RoCE data (RDMA writes)
    queue_depths_pct: List[float] = field(default_factory=lambda: [0.0]*8)

    # Counters (monotonic, per switch aggregate)
    rx_bytes_total: int = 0
    tx_bytes_total: int = 0
    pfc_frames_total: int = 0
    ecn_marked_pkts_total: int = 0
    drops_total: int = 0

    # AllReduce job metadata
    ar_phase: str = "IDLE"
    ar_step: int  = 0
    ar_total_steps: int = 0


class AllReduceSimulator:
    """
    Thread-safe simulator.  Call `start()` to launch the background tick thread.
    Attach listeners with `add_listener(fn)` – called on every tick with a
    FabricSnapshot.  Trigger a training step with `trigger_allreduce()`.
    """

    def __init__(self, cfg: Optional[AllReduceConfig] = None):
        self.cfg = cfg or AllReduceConfig()
        self._lock = threading.Lock()
        self._listeners: List[Callable[[FabricSnapshot], None]] = []
        self._running = False
        self._thread: Optional[threading.Thread] = None

        # Persistent counters
        self._rx_bytes  = 0
        self._tx_bytes  = 0
        self._pfc_total = 0
        self._ecn_total = 0
        self._drops     = 0

        # Baseline idle-traffic metrics
        self._baseline = {
            "buffer_wm":   6.0,
            "pfc_rate":    1.5,
            "ecn_rate":    1.8,
            "link_util":   12.0,
            "q_depths": [2.0, 1.5, 3.0, 8.0, 12.0, 0.8, 0.4, 0.2],
        }

        # Current metric state (interpolated each tick)
        self._cur = {k: (v[:] if isinstance(v, list) else v)
                     for k, v in self._baseline.items()}

        # AllReduce state machine
        self._phase      = ARPhase.IDLE
        self._step       = 0
        self._total_steps = 0
        self._phase_target: Dict[str, float] = {}   # metric targets for current phase

        # Tick cadence
        self.tick_interval_s: float = 0.5

    # ─── Public API ──────────────────────────────────────────────────────────

    def add_listener(self, fn: Callable[[FabricSnapshot], None]):
        with self._lock:
            self._listeners.append(fn)

    def remove_listener(self, fn: Callable[[FabricSnapshot], None]):
        with self._lock:
            self._listeners.discard(fn)

    def start(self):
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        logger.info("AllReduce simulator started (tick=%.1fs)", self.tick_interval_s)

    def stop(self):
        self._running = False
        if self._thread:
            self._thread.join(timeout=3)

    def trigger_allreduce(self,
                          data_size_gb: Optional[float] = None,
                          num_gpus: Optional[int] = None):
        """Kick off a ring-AllReduce training step."""
        with self._lock:
            if self._phase not in (ARPhase.IDLE, ARPhase.DRAIN):
                logger.info("AllReduce already in progress, ignoring trigger")
                return
            if data_size_gb:
                self.cfg.data_size_gb = data_size_gb
            if num_gpus:
                self.cfg.num_gpus = num_gpus

            n = self.cfg.num_gpus
            self._total_steps = 2 * (n - 1)   # scatter-reduce + allgather
            self._step = 0
            self._phase = ARPhase.SCATTER_REDUCE
            self._compute_phase_targets()
            logger.info(
                "AllReduce triggered: GPUs=%d data=%.1fGiB total_steps=%d",
                n, self.cfg.data_size_gb, self._total_steps
            )

    def get_snapshot(self) -> FabricSnapshot:
        with self._lock:
            return self._make_snapshot()

    def get_config(self) -> AllReduceConfig:
        with self._lock:
            return self.cfg

    def update_config(self, **kwargs):
        with self._lock:
            for k, v in kwargs.items():
                if hasattr(self.cfg, k):
                    setattr(self.cfg, k, v)

    # ─── Internal tick loop ──────────────────────────────────────────────────

    def _run(self):
        while self._running:
            start = time.monotonic()
            with self._lock:
                self._tick()
                snap = self._make_snapshot()
                listeners = list(self._listeners)
            for fn in listeners:
                try:
                    fn(snap)
                except Exception as e:
                    logger.warning("Listener error: %s", e)
            elapsed = time.monotonic() - start
            sleep_time = max(0.0, self.tick_interval_s - elapsed)
            time.sleep(sleep_time)

    def _tick(self):
        """Advance simulation by one tick.  Must be called under self._lock."""
        cfg = self.cfg
        n   = cfg.num_gpus
        dt  = self.tick_interval_s

        # ── Bandwidth budget for this tick ─────────────────────────────────
        # bytes transferred this tick (per inter-switch link)
        if self._phase in (ARPhase.SCATTER_REDUCE, ARPhase.ALLGATHER):
            # Per-step volume: data_size / N bytes per GPU, spread over rails
            step_bytes = (cfg.data_size_gb * 1e9 / n) * cfg.burst_factor
            # Distribute over link-speed × tick_interval_s capacity
            link_capacity_bytes = cfg.link_speed_gbps * 1e9 / 8 * dt
            # Instantaneous utilisation on busiest ISL
            util_fraction = min(0.98, step_bytes / link_capacity_bytes)
        else:
            util_fraction = 0.0

        # ── Phase state machine ─────────────────────────────────────────────
        if self._phase == ARPhase.SCATTER_REDUCE:
            self._step += 1
            scatter_steps = n - 1
            phase_progress = self._step / scatter_steps

            # Ramp up to peak at mid-scatter, then DCQCN starts biting
            dcqcn_suppression = self._dcqcn_suppression(phase_progress)
            target = self._phase_target
            alpha = 0.18 * (1 - dcqcn_suppression * 0.5)  # approach speed

            self._lerp_metrics(target, alpha)
            self._step_counters(util_fraction, dt)

            if self._step >= scatter_steps:
                logger.debug("Entering AllGather phase")
                self._phase = ARPhase.ALLGATHER
                self._step = 0
                self._compute_phase_targets()

        elif self._phase == ARPhase.ALLGATHER:
            self._step += 1
            ag_steps = n - 1
            phase_progress = self._step / ag_steps

            # AllGather is smoother (no congestion feedback loop needed)
            dcqcn_suppression = self._dcqcn_suppression(phase_progress) * 1.2
            target = self._phase_target
            alpha = 0.14 * (1 - dcqcn_suppression * 0.45)

            self._lerp_metrics(target, alpha)
            self._step_counters(util_fraction, dt)

            if self._step >= ag_steps:
                logger.debug("AllReduce complete, entering drain phase")
                self._phase = ARPhase.DRAIN
                self._step = 0
                self._compute_phase_targets()

        elif self._phase == ARPhase.DRAIN:
            # Exponential decay back to baseline
            self._lerp_metrics(self._phase_target, 0.22)
            dist = self._metric_distance(self._phase_target)
            if dist < 1.0:
                logger.debug("Drain complete, returning to IDLE")
                self._phase = ARPhase.IDLE

        else:  # IDLE — small Brownian motion around baseline
            bl = self._baseline
            sigma = cfg.noise_sigma
            self._cur["buffer_wm"]  = self._noisy(bl["buffer_wm"],  sigma * 0.8)
            self._cur["pfc_rate"]   = self._noisy(bl["pfc_rate"],   sigma * 0.6)
            self._cur["ecn_rate"]   = self._noisy(bl["ecn_rate"],   sigma * 0.5)
            self._cur["link_util"]  = self._noisy(bl["link_util"],  sigma * 0.4)
            for i, bq in enumerate(bl["q_depths"]):
                self._cur["q_depths"][i] = self._noisy(bq, sigma * 0.7)

        # Apply noise on top
        self._apply_noise()

    def _compute_phase_targets(self):
        """Set metric targets for the current phase based on workload model."""
        cfg = self.cfg
        n   = cfg.num_gpus

        # Theoretical traffic intensity: 2*(N-1)/N saturates at N→∞ = 2.0×
        traffic_intensity = 2 * (n - 1) / n

        # Buffer fill: proportional to BDP inflated by burst factor
        # Rule of thumb: each % of link util ~ 0.6% of shared buffer
        peak_bwm = min(92.0, traffic_intensity * cfg.link_speed_gbps / 400 * 58.0
                       * cfg.burst_factor)
        # PFC activates above Xoff threshold
        peak_pfc = max(0.0, (peak_bwm - cfg.pfc_xoff_pct) * 28.0) if peak_bwm > cfg.pfc_xoff_pct else 3.0
        # ECN onset at Kmin
        peak_ecn = max(2.0, (peak_bwm - cfg.ecn_kmin_pct) * 1.8) if peak_bwm > cfg.ecn_kmin_pct else 2.5
        # Link utilisation
        link_cap_util = min(96.0, traffic_intensity * 100 * cfg.burst_factor
                            * (cfg.num_rails / 4))

        if self._phase == ARPhase.SCATTER_REDUCE:
            self._phase_target = {
                "buffer_wm":  peak_bwm * 0.85,
                "pfc_rate":   peak_pfc * 0.80,
                "ecn_rate":   peak_ecn * 0.88,
                "link_util":  link_cap_util * 0.90,
                "q_depths":   self._peak_queues(peak_bwm, scale=0.85),
            }
        elif self._phase == ARPhase.ALLGATHER:
            # AllGather is slightly more uniform traffic
            self._phase_target = {
                "buffer_wm":  peak_bwm * 0.72,
                "pfc_rate":   peak_pfc * 0.55,
                "ecn_rate":   peak_ecn * 0.70,
                "link_util":  link_cap_util * 0.82,
                "q_depths":   self._peak_queues(peak_bwm, scale=0.72),
            }
        else:  # DRAIN
            self._phase_target = {k: (v[:] if isinstance(v, list) else v)
                                  for k, v in self._baseline.items()}

    def _peak_queues(self, bwm_pct: float, scale: float = 1.0) -> List[float]:
        """Compute per-queue occupancy targets during AllReduce."""
        base = self._baseline["q_depths"][:]
        # RoCE queues (Q3 control, Q4 data) absorb most of the traffic
        q3_boost = min(95.0, base[3] + bwm_pct * 0.55 * scale)
        q4_boost = min(98.0, base[4] + bwm_pct * 0.72 * scale)
        # Q2 storage traffic gets slightly squeezed
        q2_boost = min(40.0, base[2] + bwm_pct * 0.05 * scale)
        # Others stay near baseline
        result = base[:]
        result[2] = q2_boost
        result[3] = q3_boost
        result[4] = q4_boost
        return result

    def _lerp_metrics(self, target: Dict, alpha: float):
        """Exponential moving average toward target."""
        for key in ("buffer_wm", "pfc_rate", "ecn_rate", "link_util"):
            if key in target:
                self._cur[key] = self._cur[key] * (1 - alpha) + target[key] * alpha
        if "q_depths" in target:
            for i in range(8):
                self._cur["q_depths"][i] = (
                    self._cur["q_depths"][i] * (1 - alpha)
                    + target["q_depths"][i] * alpha
                )

    def _apply_noise(self):
        sigma = self.cfg.noise_sigma
        for key in ("buffer_wm", "pfc_rate", "ecn_rate", "link_util"):
            self._cur[key] = max(0.0, self._cur[key] * (1 + random.gauss(0, sigma * 0.3)))
        for i in range(8):
            self._cur["q_depths"][i] = max(
                0.0, self._cur["q_depths"][i] * (1 + random.gauss(0, sigma * 0.4))
            )

    def _step_counters(self, util_fraction: float, dt: float):
        cfg = self.cfg
        bytes_per_tick = (cfg.link_speed_gbps * 1e9 / 8) * dt * util_fraction
        self._rx_bytes  += int(bytes_per_tick * cfg.spine_count * cfg.leaf_count)
        self._tx_bytes  += int(bytes_per_tick * cfg.spine_count * cfg.leaf_count)
        self._pfc_total += int(self._cur["pfc_rate"] * dt)
        self._ecn_total += int(self._cur["ecn_rate"] * 10000 * dt)
        # Drops only if buffer watermark crosses 95%
        if self._cur["buffer_wm"] > 95.0:
            self._drops += int((self._cur["buffer_wm"] - 95.0) * 100)

    def _dcqcn_suppression(self, phase_progress: float) -> float:
        """
        DCQCN feedback builds up over the phase.
        Returns 0..1 suppression factor (0=no suppression, 1=full rate limiting).
        """
        # CNP feedback loop latency ~ 1-2 RTT (≈5-20 µs on IB fabric)
        # In simulation time each tick = tick_interval_s, latency is negligible
        return min(1.0, phase_progress * self.cfg.dcqcn_ramp_factor)

    def _metric_distance(self, target: Dict) -> float:
        """Sum of squared differences to target metrics."""
        d = 0.0
        for key in ("buffer_wm", "pfc_rate", "ecn_rate", "link_util"):
            d += (self._cur.get(key, 0) - target.get(key, 0)) ** 2
        return math.sqrt(d)

    def _make_snapshot(self) -> FabricSnapshot:
        return FabricSnapshot(
            timestamp_ns=time.time_ns(),
            buffer_watermark_pct=round(self._cur["buffer_wm"],  2),
            pfc_pause_rate=round(self._cur["pfc_rate"],   2),
            ecn_mark_rate_pct=round(self._cur["ecn_rate"],   2),
            link_util_pct=round(self._cur["link_util"],  2),
            queue_depths_pct=[round(q, 2) for q in self._cur["q_depths"]],
            rx_bytes_total=self._rx_bytes,
            tx_bytes_total=self._tx_bytes,
            pfc_frames_total=self._pfc_total,
            ecn_marked_pkts_total=self._ecn_total,
            drops_total=self._drops,
            ar_phase=self._phase.name,
            ar_step=self._step,
            ar_total_steps=self._total_steps,
        )

    @staticmethod
    def _noisy(val: float, sigma: float) -> float:
        return max(0.0, val * (1 + random.gauss(0, sigma)))
