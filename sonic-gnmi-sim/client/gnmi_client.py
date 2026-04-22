#!/usr/bin/env python3
"""
client/gnmi_client.py – Example gNMI client
============================================
Demonstrates:
  1. Capabilities RPC
  2. Get RPC  (point-in-time fetch of key AI-fabric paths)
  3. Subscribe STREAM  (live telemetry for buffer + PFC + ECN paths)
  4. Subscribe ONCE    (snapshot of all paths)
  5. REST trigger for AllReduce

Run:
  python client/gnmi_client.py [--host localhost] [--port 9339] [--mode stream]
"""

import argparse
import sys
import time
import threading
import logging
import json
import urllib.request
import urllib.parse
from pathlib import Path

# Add parent to path for proto imports
sys.path.insert(0, str(Path(__file__).parent.parent))

import grpc
from simulator import gnmi_pb2 as pb
from simulator import gnmi_pb2_grpc as pb_grpc

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)-8s %(message)s",
                    datefmt="%H:%M:%S")
logger = logging.getLogger("gnmi.client")


# ──────────────────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────────────────

WATCH_PATHS = [
    "/sonic-buffer:sonic-buffer/BUFFER_POOL_TABLE"
    "/BUFFER_POOL_TABLE_LIST[name=ingress_lossless_pool]/watermark_percent",

    "/oc-qos:qos/pfc-watchdog/state/counters/pause-frames-per-second",

    "/oc-qos:qos/interfaces/interface[name=Ethernet0]"
    "/output/queues/queue[name=Q4]/wred/state/ecn-mark-rate-percent",

    "/oc-if:interfaces/interface[name=Ethernet0]/state/utilization-percent",

    "/sonic-buffer:sonic-buffer/PERIODIC_WATERMARKS"
    "/PERIODIC_WATERMARKS_LIST[name=Q3]/watermark_percent",

    "/sonic-buffer:sonic-buffer/PERIODIC_WATERMARKS"
    "/PERIODIC_WATERMARKS_LIST[name=Q4]/watermark_percent",

    "/sonic-fabric:fabric/allreduce/state/phase",
]


def _path_elem(segment: str) -> pb.PathElem:
    if "[" in segment:
        name_part, rest = segment.split("[", 1)
        keys = {}
        for kv in rest.rstrip("]").split(","):
            k, v = kv.split("=", 1)
            keys[k.strip()] = v.strip()
        return pb.PathElem(name=name_part, key=keys)
    return pb.PathElem(name=segment)


def str_to_path(path_str: str) -> pb.Path:
    elems = [_path_elem(s) for s in path_str.strip("/").split("/") if s]
    return pb.Path(elem=elems)


def val_to_str(tv: pb.TypedValue) -> str:
    which = tv.WhichOneof("value")
    if which == "string_val":   return tv.string_val
    if which == "bool_val":     return str(tv.bool_val)
    if which == "uint_val":     return str(tv.uint_val)
    if which == "int_val":      return str(tv.int_val)
    if which == "double_val":   return f"{tv.double_val:.4f}"
    if which == "float_val":    return f"{tv.float_val:.4f}"
    return f"<{which}>"


def path_to_str(path: pb.Path) -> str:
    parts = []
    for elem in path.elem:
        if elem.key:
            ks = ",".join(f"{k}={v}" for k, v in elem.key.items())
            parts.append(f"{elem.name}[{ks}]")
        else:
            parts.append(elem.name)
    return "/" + "/".join(parts)


# ──────────────────────────────────────────────────────────────────────────────
# Capabilities
# ──────────────────────────────────────────────────────────────────────────────

def do_capabilities(stub):
    logger.info("── Capabilities ──────────────────────────────────────")
    resp = stub.Capabilities(pb.CapabilityRequest())
    logger.info("gNMI version: %s", resp.g_n_m_i_version)
    logger.info("Supported encodings: %s", resp.supported_encodings)
    for m in resp.supported_models:
        logger.info("  Model: %-35s  %s  %s", m.name, m.organization, m.version)


# ──────────────────────────────────────────────────────────────────────────────
# Get
# ──────────────────────────────────────────────────────────────────────────────

def do_get(stub):
    logger.info("── Get (key AI-fabric paths) ─────────────────────────")
    paths = [str_to_path(p) for p in WATCH_PATHS]
    resp = stub.Get(pb.GetRequest(path=paths))
    for notif in resp.notification:
        ts_ms = notif.timestamp // 1_000_000
        for upd in notif.update:
            logger.info("  [%dms] %-75s  = %s",
                        ts_ms, path_to_str(upd.path), val_to_str(upd.val))


# ──────────────────────────────────────────────────────────────────────────────
# Subscribe STREAM
# ──────────────────────────────────────────────────────────────────────────────

def do_stream(stub, duration_s: float = 30.0):
    logger.info("── Subscribe STREAM (%.0fs) ──────────────────────────", duration_s)
    logger.info("   Paths: %d  |  Sample interval: 500ms", len(WATCH_PATHS))

    subscriptions = [
        pb.Subscription(
            path=str_to_path(p),
            mode=pb.SAMPLE,
            sample_interval=500_000_000,   # 500 ms
        )
        for p in WATCH_PATHS
    ]
    sub_list = pb.SubscriptionList(
        subscription=subscriptions,
        mode=pb.SubscriptionList.STREAM,
        encoding=pb.PROTO,
    )

    def request_gen():
        yield pb.SubscribeRequest(subscribe=sub_list)
        # Keep the stream alive
        deadline = time.monotonic() + duration_s
        while time.monotonic() < deadline:
            time.sleep(1.0)

    start = time.monotonic()
    msg_count = 0
    update_count = 0

    try:
        for response in stub.Subscribe(request_gen()):
            if response.HasField("sync_response"):
                logger.info("  → sync_response (initial snapshot complete)")
                continue
            if response.HasField("update"):
                notif = response.update
                for upd in notif.update:
                    p_str = path_to_str(upd.path)
                    v_str = val_to_str(upd.val)
                    # Highlight RoCE-related paths
                    tag = "🟡 " if ("Q3" in p_str or "Q4" in p_str or "pfc" in p_str.lower()) else "   "
                    logger.info("%s%-75s = %s", tag, p_str, v_str)
                    update_count += 1
                msg_count += 1
            if time.monotonic() - start > duration_s:
                break
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.CANCELLED:
            pass
        else:
            logger.error("gRPC error: %s", e)

    logger.info("Stream ended: %d notifications, %d updates in %.1fs",
                msg_count, update_count, time.monotonic() - start)


# ──────────────────────────────────────────────────────────────────────────────
# Subscribe ONCE
# ──────────────────────────────────────────────────────────────────────────────

def do_once(stub):
    logger.info("── Subscribe ONCE (full path snapshot) ──────────────")
    # Request all paths by subscribing to root
    sub_list = pb.SubscriptionList(
        subscription=[pb.Subscription(path=pb.Path(elem=[]))],
        mode=pb.SubscriptionList.ONCE,
        encoding=pb.PROTO,
    )

    def req_gen():
        yield pb.SubscribeRequest(subscribe=sub_list)

    total = 0
    for response in stub.Subscribe(req_gen()):
        if response.HasField("sync_response"):
            logger.info("  snapshot complete: %d leaves", total)
            break
        if response.HasField("update"):
            total += len(response.update.update)

    logger.info("Total YANG leaves received: %d", total)


# ──────────────────────────────────────────────────────────────────────────────
# REST AllReduce trigger
# ──────────────────────────────────────────────────────────────────────────────

def do_rest_trigger(rest_port: int, data_gb: float = 4.0, gpus: int = 8):
    logger.info("── REST: trigger AllReduce (%.1f GiB, %d GPUs) ───────",
                data_gb, gpus)
    url = f"http://localhost:{rest_port}/allreduce/trigger"
    payload = json.dumps({"data_size_gb": data_gb, "num_gpus": gpus}).encode()
    req = urllib.request.Request(url, data=payload,
                                 headers={"Content-Type": "application/json"},
                                 method="POST")
    try:
        with urllib.request.urlopen(req, timeout=3) as r:
            resp = json.loads(r.read())
            logger.info("  Triggered: phase=%s  expected_steps=%d",
                        resp.get("phase"), resp.get("expected_steps"))
    except Exception as e:
        logger.warning("REST trigger failed (is the REST API running?): %s", e)


def do_rest_snapshot(rest_port: int):
    logger.info("── REST: /snapshot ───────────────────────────────────")
    url = f"http://localhost:{rest_port}/snapshot"
    try:
        with urllib.request.urlopen(url, timeout=3) as r:
            snap = json.loads(r.read())
            for k, v in snap.items():
                logger.info("  %-30s = %s", k, v)
    except Exception as e:
        logger.warning("REST snapshot failed: %s", e)


# ──────────────────────────────────────────────────────────────────────────────
# Main
# ──────────────────────────────────────────────────────────────────────────────

def main():
    p = argparse.ArgumentParser(description="SONiC gNMI example client")
    p.add_argument("--host",      default="localhost")
    p.add_argument("--port",      type=int, default=9339)
    p.add_argument("--rest-port", type=int, default=8080)
    p.add_argument("--mode",      choices=["all", "caps", "get", "stream", "once", "trigger"],
                   default="all")
    p.add_argument("--duration",  type=float, default=20.0,
                   help="Stream duration in seconds")
    p.add_argument("--gpus",      type=int,   default=8)
    p.add_argument("--data-gb",   type=float, default=4.0)
    args = p.parse_args()

    channel = grpc.insecure_channel(f"{args.host}:{args.port}")
    stub = pb_grpc.gNMIStub(channel)

    try:
        if args.mode in ("all", "caps"):
            do_capabilities(stub)

        if args.mode in ("all", "get"):
            do_get(stub)

        if args.mode in ("all", "once"):
            do_once(stub)

        if args.mode in ("all", "trigger"):
            # Trigger AllReduce via REST, then stream to watch the impact
            do_rest_trigger(args.rest_port, args.data_gb, args.gpus)
            time.sleep(0.5)   # let the simulator react
            do_rest_snapshot(args.rest_port)

        if args.mode in ("all", "stream"):
            if args.mode == "all":
                # Auto-trigger AllReduce 3s into the stream
                def _delayed_trigger():
                    time.sleep(3)
                    do_rest_trigger(args.rest_port, args.data_gb, args.gpus)
                threading.Thread(target=_delayed_trigger, daemon=True).start()
            do_stream(stub, duration_s=args.duration)

    except grpc.RpcError as e:
        logger.error("gRPC RPC error: code=%s  details=%s", e.code(), e.details())
        sys.exit(1)
    except KeyboardInterrupt:
        logger.info("Interrupted")
    finally:
        channel.close()


if __name__ == "__main__":
    main()
