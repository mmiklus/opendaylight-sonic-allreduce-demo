"""
rest_api.py – FastAPI control plane for the gNMI simulator
===========================================================
Endpoints:

  GET  /health                 – liveness probe
  GET  /snapshot               – current FabricSnapshot as JSON
  GET  /paths                  – list all simulated YANG paths
  GET  /paths/{model}          – filter paths by YANG model
  GET  /path?path=<yang-path>  – resolve a single path → current value
  POST /allreduce/trigger      – kick off a ring-AllReduce simulation
  GET  /allreduce/status       – current AllReduce phase / progress
  POST /config                 – update simulator config knobs
  GET  /config                 – read current config
  GET  /metrics/prometheus     – Prometheus text-format exposition
"""

import time
import logging
from typing import Optional, Dict, Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from simulator.allreduce import AllReduceSimulator, AllReduceConfig, FabricSnapshot
from simulator.yang_store import REGISTRY, resolve_path, get_all_paths, get_paths_by_model

logger = logging.getLogger("gnmi.rest")

app = FastAPI(
    title="SONiC gNMI Simulator",
    description=(
        "REST control plane for the SONiC AI-fabric gNMI telemetry simulator. "
        "Simulates ring-AllReduce traffic impact on buffer watermarks, PFC, ECN, "
        "and interface counters using SONiC / OpenConfig YANG paths."
    ),
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

_sim: Optional[AllReduceSimulator] = None


def init_api(sim: AllReduceSimulator):
    global _sim
    _sim = sim


def _check_sim():
    if _sim is None:
        raise HTTPException(status_code=503, detail="Simulator not initialised")
    return _sim


# ──────────────────────────────────────────────────────────────────────────────
# Request / Response models
# ──────────────────────────────────────────────────────────────────────────────

class AllReduceTriggerRequest(BaseModel):
    data_size_gb: float = Field(4.0, description="Gradient tensor size in GiB")
    num_gpus: int       = Field(8,   description="Number of GPUs in collective",
                                ge=2, le=512)


class ConfigUpdateRequest(BaseModel):
    num_gpus:           Optional[int]   = Field(None, ge=2, le=512)
    num_rails:          Optional[int]   = Field(None, ge=1, le=16)
    data_size_gb:       Optional[float] = Field(None, gt=0)
    iteration_interval_s: Optional[float] = Field(None, gt=0)
    burst_factor:       Optional[float] = Field(None, ge=1.0, le=5.0)
    link_speed_gbps:    Optional[float] = Field(None, gt=0)
    buffer_total_kb:    Optional[float] = Field(None, gt=0)
    ecn_kmin_pct:       Optional[float] = Field(None, ge=0, le=100)
    ecn_kmax_pct:       Optional[float] = Field(None, ge=0, le=100)
    pfc_xoff_pct:       Optional[float] = Field(None, ge=0, le=100)
    dcqcn_ramp_factor:  Optional[float] = Field(None, ge=0, le=2.0)
    noise_sigma:        Optional[float] = Field(None, ge=0, le=1.0)


# ──────────────────────────────────────────────────────────────────────────────
# Endpoints
# ──────────────────────────────────────────────────────────────────────────────

@app.get("/health", tags=["meta"])
def health():
    return {"status": "ok", "ts": time.time()}


@app.get("/snapshot", tags=["telemetry"])
def snapshot() -> Dict[str, Any]:
    """Return the latest FabricSnapshot as a flat JSON object."""
    sim = _check_sim()
    s = sim.get_snapshot()
    return {
        "timestamp_ns":           s.timestamp_ns,
        "buffer_watermark_pct":   s.buffer_watermark_pct,
        "pfc_pause_rate":         s.pfc_pause_rate,
        "ecn_mark_rate_pct":      s.ecn_mark_rate_pct,
        "link_util_pct":          s.link_util_pct,
        "queue_depths_pct":       s.queue_depths_pct,
        "rx_bytes_total":         s.rx_bytes_total,
        "tx_bytes_total":         s.tx_bytes_total,
        "pfc_frames_total":       s.pfc_frames_total,
        "ecn_marked_pkts_total":  s.ecn_marked_pkts_total,
        "drops_total":            s.drops_total,
        "ar_phase":               s.ar_phase,
        "ar_step":                s.ar_step,
        "ar_total_steps":         s.ar_total_steps,
    }


@app.get("/paths", tags=["yang"])
def list_paths(model: Optional[str] = Query(None, description="Filter by model name")):
    """List all simulated YANG paths."""
    if model:
        paths = get_paths_by_model(model)
        if not paths:
            raise HTTPException(404, f"No paths found for model '{model}'")
        return {"model": model, "count": len(paths), "paths": paths}
    all_p = get_all_paths()
    return {"count": len(all_p), "paths": all_p}


@app.get("/path", tags=["yang"])
def get_path_value(path: str = Query(..., description="YANG path to read")):
    """Read current value of a single YANG leaf."""
    sim = _check_sim()
    leaf = resolve_path(path)
    if leaf is None:
        # Try prefix expansion
        matched = [p for p in REGISTRY if p.startswith(path)]
        if not matched:
            raise HTTPException(404, f"Path not found: {path}")
        s = sim.get_snapshot()
        results = {}
        for mp in matched:
            ml = REGISTRY[mp]
            try:
                results[mp] = {"value": ml.value_fn(s), "type": ml.yang_type, "model": ml.model}
            except Exception as e:
                results[mp] = {"error": str(e)}
        return {"path_prefix": path, "matches": len(matched), "leaves": results}

    s = sim.get_snapshot()
    try:
        value = leaf.value_fn(s)
    except Exception as e:
        raise HTTPException(500, f"value_fn error: {e}")
    return {
        "path":        path,
        "value":       value,
        "yang_type":   leaf.yang_type,
        "model":       leaf.model,
        "description": leaf.description,
        "timestamp_ns": s.timestamp_ns,
    }


@app.post("/allreduce/trigger", tags=["control"])
def trigger_allreduce(body: AllReduceTriggerRequest):
    """Kick off a ring-AllReduce training step simulation."""
    sim = _check_sim()
    sim.trigger_allreduce(
        data_size_gb=body.data_size_gb,
        num_gpus=body.num_gpus,
    )
    s = sim.get_snapshot()
    return {
        "triggered": True,
        "data_size_gb": body.data_size_gb,
        "num_gpus": body.num_gpus,
        "expected_steps": 2 * (body.num_gpus - 1),
        "phase": s.ar_phase,
    }


@app.get("/allreduce/status", tags=["control"])
def allreduce_status():
    """Current AllReduce phase and progress."""
    sim = _check_sim()
    s = sim.get_snapshot()
    progress = 0.0
    if s.ar_total_steps > 0:
        progress = round(s.ar_step / s.ar_total_steps * 100, 1)
    return {
        "phase":        s.ar_phase,
        "step":         s.ar_step,
        "total_steps":  s.ar_total_steps,
        "progress_pct": progress,
        "buffer_watermark_pct": s.buffer_watermark_pct,
        "pfc_pause_rate":       s.pfc_pause_rate,
        "ecn_mark_rate_pct":    s.ecn_mark_rate_pct,
        "link_util_pct":        s.link_util_pct,
    }


@app.post("/config", tags=["config"])
def update_config(body: ConfigUpdateRequest):
    """Update simulator configuration knobs."""
    sim = _check_sim()
    updates = {k: v for k, v in body.dict().items() if v is not None}
    if not updates:
        raise HTTPException(400, "No config values provided")
    sim.update_config(**updates)
    return {"updated": list(updates.keys()), "new_config": sim.get_config().__dict__}


@app.get("/config", tags=["config"])
def get_config():
    """Read current simulator configuration."""
    sim = _check_sim()
    return sim.get_config().__dict__


@app.get("/metrics/prometheus", tags=["observability"], response_class=None)
def prometheus_metrics():
    """Prometheus text-format exposition of key fabric metrics."""
    from fastapi.responses import PlainTextResponse
    sim = _check_sim()
    s = sim.get_snapshot()

    lines = [
        "# HELP sonic_buffer_watermark_pct Shared buffer pool watermark percent",
        "# TYPE sonic_buffer_watermark_pct gauge",
        f'sonic_buffer_watermark_pct{{switch="spine-01"}} {s.buffer_watermark_pct}',

        "# HELP sonic_pfc_pause_rate_per_second PFC PAUSE frame rate",
        "# TYPE sonic_pfc_pause_rate_per_second gauge",
        f'sonic_pfc_pause_rate_per_second{{switch="spine-01"}} {s.pfc_pause_rate}',

        "# HELP sonic_ecn_mark_rate_pct ECN marking rate percent",
        "# TYPE sonic_ecn_mark_rate_pct gauge",
        f'sonic_ecn_mark_rate_pct{{switch="spine-01"}} {s.ecn_mark_rate_pct}',

        "# HELP sonic_link_util_pct Average link utilisation percent",
        "# TYPE sonic_link_util_pct gauge",
        f'sonic_link_util_pct{{switch="spine-01"}} {s.link_util_pct}',

        "# HELP sonic_queue_depth_pct Per-queue buffer occupancy percent",
        "# TYPE sonic_queue_depth_pct gauge",
    ]
    queue_names = ["best-effort", "default", "storage",
                   "roce-ctrl", "roce-data", "net-ctrl", "mgmt", "strict"]
    for i, (name, depth) in enumerate(zip(queue_names, s.queue_depths_pct)):
        lines.append(
            f'sonic_queue_depth_pct{{switch="spine-01",queue="Q{i}",name="{name}"}} {depth}'
        )

    lines += [
        "# HELP sonic_rx_bytes_total Total ingress bytes",
        "# TYPE sonic_rx_bytes_total counter",
        f'sonic_rx_bytes_total{{switch="spine-01"}} {s.rx_bytes_total}',

        "# HELP sonic_tx_bytes_total Total egress bytes",
        "# TYPE sonic_tx_bytes_total counter",
        f'sonic_tx_bytes_total{{switch="spine-01"}} {s.tx_bytes_total}',

        "# HELP sonic_pfc_frames_total Total PFC PAUSE frames sent",
        "# TYPE sonic_pfc_frames_total counter",
        f'sonic_pfc_frames_total{{switch="spine-01"}} {s.pfc_frames_total}',

        "# HELP sonic_drops_total Total dropped packets",
        "# TYPE sonic_drops_total counter",
        f'sonic_drops_total{{switch="spine-01"}} {s.drops_total}',

        "# HELP sonic_allreduce_phase Current AllReduce phase (0=IDLE 1=SCATTER 2=GATHER 3=DRAIN)",
        "# TYPE sonic_allreduce_phase gauge",
    ]
    _phase_map = {"IDLE": 0, "SCATTER_REDUCE": 1, "ALLGATHER": 2, "DRAIN": 3}
    lines += [
        f'sonic_allreduce_phase{{switch="spine-01"}} {_phase_map.get(s.ar_phase, 0)}',
    ]

    return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain")
