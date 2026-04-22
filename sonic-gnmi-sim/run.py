#!/usr/bin/env python3
"""
run.py – SONiC gNMI AI-fabric Simulator
========================================
Starts three concurrent services:
  1. AllReduce simulation engine (background thread)
  2. gNMI gRPC server  on port 9339  (OpenDaylight southbound compatible)
  3. REST control API  on port 8080  (FastAPI / Uvicorn)

Usage:
  python run.py [--gnmi-port 9339] [--rest-port 8080] [--gpus 8]
               [--data-size 4.0] [--link-speed 400] [--verbose]

Environment variables (override CLI):
  GNMI_PORT        gRPC server port       (default 9339)
  REST_PORT        REST API port          (default 8080)
  NUM_GPUS         GPUs in collective     (default 8)
  DATA_SIZE_GB     Tensor size GiB        (default 4.0)
  LINK_SPEED_GBPS  Link speed             (default 400.0)
"""

import argparse
import logging
import os
import signal
import sys
import threading
import time

import grpc
import uvicorn

from simulator.allreduce import AllReduceSimulator, AllReduceConfig
from simulator.server import create_server
from simulator.rest_api import app, init_api


# ──────────────────────────────────────────────────────────────────────────────
# Logging setup
# ──────────────────────────────────────────────────────────────────────────────

def setup_logging(verbose: bool):
    level = logging.DEBUG if verbose else logging.INFO
    fmt = "%(asctime)s %(levelname)-8s %(name)-20s %(message)s"
    logging.basicConfig(level=level, format=fmt,
                        datefmt="%Y-%m-%dT%H:%M:%S")
    # Suppress noisy grpc internals unless DEBUG
    if not verbose:
        logging.getLogger("grpc").setLevel(logging.WARNING)
        logging.getLogger("uvicorn.access").setLevel(logging.WARNING)


logger = logging.getLogger("main")


# ──────────────────────────────────────────────────────────────────────────────
# Banner
# ──────────────────────────────────────────────────────────────────────────────

BANNER = r"""
 ____   ___  _   _ _  ____     _   ___ _   ___ ___
/ ___| / _ \| \ | (_)/ ___|   / | / _ (_) / _ \  _ \
\___ \| | | |  \| | | |      | || | | | || | | | | |
 ___) | |_| | |\  | | |___   | || |_| | || |_| | |_|
|____/ \___/|_| \_|_|\____|  |_(_)___/|_(_)___/|____/

  AI Fabric gNMI Simulator — SONiC / OpenConfig YANG
  ════════════════════════════════════════════════════
"""


# ──────────────────────────────────────────────────────────────────────────────
# CLI
# ──────────────────────────────────────────────────────────────────────────────

def parse_args():
    p = argparse.ArgumentParser(
        description="SONiC gNMI AI-fabric AllReduce simulator",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--gnmi-port",   type=int,   default=int(os.getenv("GNMI_PORT", 9339)))
    p.add_argument("--rest-port",   type=int,   default=int(os.getenv("REST_PORT", 8080)))
    p.add_argument("--gpus",        type=int,   default=int(os.getenv("NUM_GPUS", 8)),
                   help="Number of GPUs in ring-AllReduce collective")
    p.add_argument("--data-size",   type=float, default=float(os.getenv("DATA_SIZE_GB", 4.0)),
                   help="Gradient tensor size (GiB)")
    p.add_argument("--link-speed",  type=float, default=float(os.getenv("LINK_SPEED_GBPS", 400.0)),
                   help="Spine-leaf link speed (Gbps)")
    p.add_argument("--spines",      type=int,   default=4)
    p.add_argument("--leaves",      type=int,   default=4)
    p.add_argument("--rails",       type=int,   default=4,
                   help="RoCE rail count per GPU")
    p.add_argument("--auto-trigger",action="store_true",
                   help="Auto-trigger AllReduce every iteration-interval seconds")
    p.add_argument("--iteration-interval", type=float, default=10.0,
                   help="Seconds between auto-triggered training iterations")
    p.add_argument("--verbose",     action="store_true")
    return p.parse_args()


# ──────────────────────────────────────────────────────────────────────────────
# Auto-trigger thread
# ──────────────────────────────────────────────────────────────────────────────

def _auto_trigger_loop(sim: AllReduceSimulator, interval_s: float, stop_event: threading.Event):
    logger.info("Auto-trigger enabled: AllReduce every %.1fs", interval_s)
    while not stop_event.wait(timeout=interval_s):
        logger.info("Auto-trigger: firing AllReduce")
        sim.trigger_allreduce()


# ──────────────────────────────────────────────────────────────────────────────
# Main
# ──────────────────────────────────────────────────────────────────────────────

def main():
    args = parse_args()
    setup_logging(args.verbose)

    print(BANNER)
    logger.info("Initialising simulator  gpus=%d  data=%.1f GiB  link=%.0f Gbps",
                args.gpus, args.data_size, args.link_speed)

    # ── Build simulator config ─────────────────────────────────────────────
    cfg = AllReduceConfig(
        num_gpus              = args.gpus,
        num_rails             = args.rails,
        spine_count           = args.spines,
        leaf_count            = args.leaves,
        data_size_gb          = args.data_size,
        link_speed_gbps       = args.link_speed,
        iteration_interval_s  = args.iteration_interval,
    )
    sim = AllReduceSimulator(cfg)
    sim.start()

    # ── REST API ───────────────────────────────────────────────────────────
    init_api(sim)

    # ── gNMI gRPC server ──────────────────────────────────────────────────
    gnmi_address = f"[::]:{ args.gnmi_port}"
    grpc_server = create_server(sim, address=gnmi_address)
    grpc_server.start()

    # ── Auto-trigger (optional) ────────────────────────────────────────────
    stop_event = threading.Event()
    if args.auto_trigger:
        at_thread = threading.Thread(
            target=_auto_trigger_loop,
            args=(sim, args.iteration_interval, stop_event),
            daemon=True,
        )
        at_thread.start()

    # ── Signal handlers ───────────────────────────────────────────────────
    def _shutdown(signum, frame):
        logger.info("Shutting down…")
        stop_event.set()
        sim.stop()
        grpc_server.stop(grace=2)
        sys.exit(0)

    signal.signal(signal.SIGINT,  _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    logger.info("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
    logger.info("gNMI gRPC endpoint : grpc://localhost:%d", args.gnmi_port)
    logger.info("REST API           : http://localhost:%d",  args.rest_port)
    logger.info("Swagger UI         : http://localhost:%d/docs", args.rest_port)
    logger.info("Prometheus metrics : http://localhost:%d/metrics/prometheus", args.rest_port)
    logger.info("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
    logger.info("Trigger AllReduce  : POST http://localhost:%d/allreduce/trigger", args.rest_port)
    logger.info("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

    # ── Start REST (blocks) ────────────────────────────────────────────────
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=args.rest_port,
        log_level="warning",
    )


if __name__ == "__main__":
    main()
