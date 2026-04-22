"""
yang_store.py – SONiC / OpenConfig YANG path registry
======================================================
Maps gNMI paths to live values produced by the AllReduce simulator.

Supported YANG models
---------------------
  sonic-buffer    (SONiC-specific)
  openconfig-qos  (oc-qos)
  openconfig-interfaces (oc-if)

Path structure follows SONiC gNMI conventions as deployed with
OpenDaylight gNMI southbound plugin.

Each entry is a YANGLeaf with:
  path       – gNMI path string (canonical, no keys expanded here)
  value_fn   – callable(FabricSnapshot) → scalar
  yang_type  – used for TypedValue selection
  description
"""

from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Any
from simulator.allreduce import FabricSnapshot


# ──────────────────────────────────────────────────────────────────────────────
# Per-interface / per-queue paths are expanded for a fixed set of interfaces
# matching a typical 4-leaf SONiC fabric.
# ──────────────────────────────────────────────────────────────────────────────

SPINE_INTERFACES = [f"Ethernet{i}" for i in range(0, 32, 4)]     # 8 uplinks per leaf
LEAF_INTERFACES  = [f"Ethernet{i}" for i in range(32, 64, 4)]    # 8 server-facing ports
ALL_INTERFACES   = SPINE_INTERFACES + LEAF_INTERFACES

QUEUES = [f"Q{i}" for i in range(8)]

SWITCH_ID = "spine-01"   # default device target


@dataclass
class YANGLeaf:
    path: str
    value_fn: Callable[[FabricSnapshot], Any]
    yang_type: str   # "uint64" | "uint32" | "decimal64" | "string" | "bool"
    description: str
    model: str       # "sonic-buffer" | "oc-qos" | "oc-if"


def _pfc_per_queue(q_idx: int) -> Callable[[FabricSnapshot], float]:
    """PFC pause rate for a specific queue (rate is dominated by Q3/Q4)."""
    weights = [0.01, 0.02, 0.03, 0.18, 0.72, 0.02, 0.01, 0.01]

    def fn(s: FabricSnapshot) -> float:
        return round(s.pfc_pause_rate * weights[q_idx], 3)
    return fn


def _queue_depth_pct(q_idx: int) -> Callable[[FabricSnapshot], float]:
    def fn(s: FabricSnapshot) -> float:
        return s.queue_depths_pct[q_idx]
    return fn


def _queue_depth_bytes(q_idx: int, total_kb: float = 48000.0) -> Callable[[FabricSnapshot], int]:
    """Convert % occupancy to bytes."""
    def fn(s: FabricSnapshot) -> int:
        return int(s.queue_depths_pct[q_idx] / 100 * total_kb * 1024 / 8)
    return fn


def _link_util_for_intf(intf: str) -> Callable[[FabricSnapshot], float]:
    """
    Spine-facing interfaces carry full utilisation; server-facing are ~½.
    Add small per-port noise offset for realism.
    """
    is_uplink = intf in SPINE_INTERFACES
    offset = (hash(intf) % 100) / 1000.0  # deterministic small offset per port

    def fn(s: FabricSnapshot) -> float:
        util = s.link_util_pct * (1.0 if is_uplink else 0.55)
        return round(min(100.0, util + offset * s.link_util_pct), 2)
    return fn


def _intf_octets(intf: str, direction: str) -> Callable[[FabricSnapshot], int]:
    is_uplink = intf in SPINE_INTERFACES
    dir_factor = 0.52 if direction == "in" else 0.48

    def fn(s: FabricSnapshot) -> int:
        base = s.rx_bytes_total if direction == "in" else s.tx_bytes_total
        port_share = (0.125 if is_uplink else 0.0625)
        return int(base * port_share * dir_factor)
    return fn


def _ecn_marked_pkts(q_idx: int) -> Callable[[FabricSnapshot], int]:
    weights = [0.0, 0.0, 0.0, 0.10, 0.85, 0.0, 0.0, 0.05]

    def fn(s: FabricSnapshot) -> int:
        return int(s.ecn_marked_pkts_total * weights[q_idx])
    return fn


# ──────────────────────────────────────────────────────────────────────────────
# Registry builder
# ──────────────────────────────────────────────────────────────────────────────

def build_registry() -> Dict[str, YANGLeaf]:
    """Return {path_string: YANGLeaf} for all simulated YANG leaves."""
    reg: Dict[str, YANGLeaf] = {}

    def add(leaf: YANGLeaf):
        reg[leaf.path] = leaf

    # ── sonic-buffer ──────────────────────────────────────────────────────────

    # Shared buffer pool watermark (aggregate)
    add(YANGLeaf(
        path="/sonic-buffer:sonic-buffer/BUFFER_POOL_TABLE"
             "/BUFFER_POOL_TABLE_LIST[name=ingress_lossless_pool]"
             "/xon_offset",
        value_fn=lambda s: int(s.buffer_watermark_pct / 100 * 48000 * 1024 * 0.05),
        yang_type="uint64",
        description="Shared buffer XON offset (bytes)",
        model="sonic-buffer",
    ))
    add(YANGLeaf(
        path="/sonic-buffer:sonic-buffer/BUFFER_POOL_TABLE"
             "/BUFFER_POOL_TABLE_LIST[name=ingress_lossless_pool]"
             "/used_watermark_bytes",
        value_fn=lambda s: int(s.buffer_watermark_pct / 100 * 48000 * 1024),
        yang_type="uint64",
        description="Shared buffer pool high-watermark (bytes)",
        model="sonic-buffer",
    ))
    add(YANGLeaf(
        path="/sonic-buffer:sonic-buffer/BUFFER_POOL_TABLE"
             "/BUFFER_POOL_TABLE_LIST[name=ingress_lossless_pool]"
             "/watermark_percent",
        value_fn=lambda s: s.buffer_watermark_pct,
        yang_type="decimal64",
        description="Shared buffer watermark as percent of pool",
        model="sonic-buffer",
    ))

    # Per-queue watermarks for all queues
    for q_idx, q_name in enumerate(QUEUES):
        add(YANGLeaf(
            path=f"/sonic-buffer:sonic-buffer/PERIODIC_WATERMARKS"
                 f"/PERIODIC_WATERMARKS_LIST[name={q_name}]"
                 f"/user_watermark_bytes",
            value_fn=_queue_depth_bytes(q_idx),
            yang_type="uint64",
            description=f"Periodic watermark bytes for {q_name}",
            model="sonic-buffer",
        ))
        add(YANGLeaf(
            path=f"/sonic-buffer:sonic-buffer/PERIODIC_WATERMARKS"
                 f"/PERIODIC_WATERMARKS_LIST[name={q_name}]"
                 f"/watermark_percent",
            value_fn=_queue_depth_pct(q_idx),
            yang_type="decimal64",
            description=f"Periodic watermark % for {q_name}",
            model="sonic-buffer",
        ))

    # ── openconfig-qos : PFC watchdog ─────────────────────────────────────────

    add(YANGLeaf(
        path="/oc-qos:qos/pfc-watchdog/state/counters/rx-pfc-pause-pkts",
        value_fn=lambda s: s.pfc_frames_total,
        yang_type="uint64",
        description="Total received PFC PAUSE frames (all queues)",
        model="oc-qos",
    ))
    add(YANGLeaf(
        path="/oc-qos:qos/pfc-watchdog/state/counters/pause-frames-per-second",
        value_fn=lambda s: s.pfc_pause_rate,
        yang_type="decimal64",
        description="PFC PAUSE frame rate (all queues, per second)",
        model="oc-qos",
    ))

    for q_idx, q_name in enumerate(QUEUES):
        add(YANGLeaf(
            path=f"/oc-qos:qos/pfc-watchdog/state/counters"
                 f"/queue[name={q_name}]/pause-frames-per-second",
            value_fn=_pfc_per_queue(q_idx),
            yang_type="decimal64",
            description=f"PFC pause rate on {q_name}",
            model="oc-qos",
        ))
        add(YANGLeaf(
            path=f"/oc-qos:qos/pfc-watchdog/state/counters"
                 f"/queue[name={q_name}]/pfc-deadlock-detected",
            value_fn=lambda s, qi=q_idx: (
                s.pfc_pause_rate > 300 and qi in (3, 4)
            ),
            yang_type="bool",
            description=f"PFC deadlock detected on {q_name}",
            model="oc-qos",
        ))

    # ── openconfig-qos : WRED / ECN ───────────────────────────────────────────

    for q_idx, q_name in enumerate(QUEUES):
        for intf in SPINE_INTERFACES[:4]:   # 4 representative spine uplinks
            add(YANGLeaf(
                path=f"/oc-qos:qos/interfaces/interface[name={intf}]"
                     f"/output/queues/queue[name={q_name}]"
                     f"/wred/state/ecn-marked-pkts",
                value_fn=_ecn_marked_pkts(q_idx),
                yang_type="uint64",
                description=f"ECN-marked packets on {intf}/{q_name}",
                model="oc-qos",
            ))
            add(YANGLeaf(
                path=f"/oc-qos:qos/interfaces/interface[name={intf}]"
                     f"/output/queues/queue[name={q_name}]"
                     f"/wred/state/ecn-mark-rate-percent",
                value_fn=lambda s, qi=q_idx: (
                    s.ecn_mark_rate_pct * ([0, 0, 0, 0.12, 1.0, 0, 0, 0.05][qi])
                ),
                yang_type="decimal64",
                description=f"ECN marking rate % on {intf}/{q_name}",
                model="oc-qos",
            ))
            add(YANGLeaf(
                path=f"/oc-qos:qos/interfaces/interface[name={intf}]"
                     f"/output/queues/queue[name={q_name}]"
                     f"/state/transmit-pkts",
                value_fn=lambda s, qi=q_idx: int(
                    s.tx_bytes_total / 1024 * ([0.01, 0.01, 0.02, 0.06, 0.85, 0.02, 0.01, 0.01][qi])
                ),
                yang_type="uint64",
                description=f"Transmitted packets on {intf}/{q_name}",
                model="oc-qos",
            ))
            add(YANGLeaf(
                path=f"/oc-qos:qos/interfaces/interface[name={intf}]"
                     f"/output/queues/queue[name={q_name}]"
                     f"/state/dropped-pkts",
                value_fn=lambda s, qi=q_idx: (
                    s.drops_total if qi == 4 and s.buffer_watermark_pct > 92 else 0
                ),
                yang_type="uint64",
                description=f"Dropped packets on {intf}/{q_name}",
                model="oc-qos",
            ))

    # ── openconfig-interfaces : counters ─────────────────────────────────────

    for intf in ALL_INTERFACES:
        add(YANGLeaf(
            path=f"/oc-if:interfaces/interface[name={intf}]"
                 f"/state/counters/in-octets",
            value_fn=_intf_octets(intf, "in"),
            yang_type="uint64",
            description=f"Ingress octets on {intf}",
            model="oc-if",
        ))
        add(YANGLeaf(
            path=f"/oc-if:interfaces/interface[name={intf}]"
                 f"/state/counters/out-octets",
            value_fn=_intf_octets(intf, "out"),
            yang_type="uint64",
            description=f"Egress octets on {intf}",
            model="oc-if",
        ))
        add(YANGLeaf(
            path=f"/oc-if:interfaces/interface[name={intf}]"
                 f"/state/counters/in-errors",
            value_fn=lambda s: 0,
            yang_type="uint64",
            description=f"Input errors on {intf}",
            model="oc-if",
        ))
        add(YANGLeaf(
            path=f"/oc-if:interfaces/interface[name={intf}]"
                 f"/state/counters/out-discards",
            value_fn=lambda s: s.drops_total,
            yang_type="uint64",
            description=f"Output discards on {intf}",
            model="oc-if",
        ))
        add(YANGLeaf(
            path=f"/oc-if:interfaces/interface[name={intf}]"
                 f"/state/utilization-percent",
            value_fn=_link_util_for_intf(intf),
            yang_type="decimal64",
            description=f"Link utilisation % for {intf}",
            model="oc-if",
        ))
        add(YANGLeaf(
            path=f"/oc-if:interfaces/interface[name={intf}]"
                 f"/state/oper-status",
            value_fn=lambda s: "UP",
            yang_type="string",
            description=f"Operational status of {intf}",
            model="oc-if",
        ))

    # ── Synthetic aggregate / summary leaves ─────────────────────────────────

    add(YANGLeaf(
        path="/sonic-fabric:fabric/allreduce/state/phase",
        value_fn=lambda s: s.ar_phase,
        yang_type="string",
        description="Current AllReduce phase (IDLE/SCATTER_REDUCE/ALLGATHER/DRAIN)",
        model="sonic-fabric",
    ))
    add(YANGLeaf(
        path="/sonic-fabric:fabric/allreduce/state/step",
        value_fn=lambda s: s.ar_step,
        yang_type="uint32",
        description="Current AllReduce step index",
        model="sonic-fabric",
    ))
    add(YANGLeaf(
        path="/sonic-fabric:fabric/allreduce/state/total-steps",
        value_fn=lambda s: s.ar_total_steps,
        yang_type="uint32",
        description="Total AllReduce steps (2*(N-1))",
        model="sonic-fabric",
    ))

    return reg


# Singleton registry
REGISTRY: Dict[str, YANGLeaf] = build_registry()


def resolve_path(path: str) -> Optional[YANGLeaf]:
    """Exact match first, then prefix match for wildcard paths."""
    if path in REGISTRY:
        return REGISTRY[path]
    # Try prefix match (e.g. caller omitted trailing leaf)
    matches = [k for k in REGISTRY if k.startswith(path)]
    if len(matches) == 1:
        return REGISTRY[matches[0]]
    return None


def get_all_paths() -> List[str]:
    return sorted(REGISTRY.keys())


def get_paths_by_model(model: str) -> List[str]:
    return sorted(p for p, leaf in REGISTRY.items() if leaf.model == model)
