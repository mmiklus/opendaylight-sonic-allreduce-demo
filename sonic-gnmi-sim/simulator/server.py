"""
server.py – gNMI gRPC server
============================
Implements the four gNMI RPCs against the live AllReduce simulator:

  Capabilities  – returns supported models and encoding
  Get           – point-in-time path read
  Set           – stub (updates simulator config knobs)
  Subscribe     – streaming telemetry (STREAM / ONCE / POLL)

Subscribe STREAM mode supports:
  - SAMPLE    – periodic sampling at requested interval
  - ON_CHANGE – push only when value changes by > threshold
  - TARGET_DEFINED – mapped to SAMPLE
"""

import time
import logging
import threading
from concurrent import futures
from typing import Iterator

import grpc

from simulator import gnmi_pb2 as pb
from simulator import gnmi_pb2_grpc as pb_grpc
from simulator.allreduce import AllReduceSimulator, FabricSnapshot
from simulator.yang_store import REGISTRY, resolve_path, get_all_paths

logger = logging.getLogger("gnmi.server")

GNMI_VERSION = "0.7.0"
DEFAULT_SAMPLE_INTERVAL_NS = 500_000_000   # 500 ms
MIN_SAMPLE_INTERVAL_NS     = 100_000_000   # 100 ms


# ──────────────────────────────────────────────────────────────────────────────
# Helper: build a TypedValue from a Python scalar
# ──────────────────────────────────────────────────────────────────────────────

def _typed_value(val, yang_type: str) -> pb.TypedValue:
    if yang_type == "string":
        return pb.TypedValue(string_val=str(val))
    if yang_type == "bool":
        return pb.TypedValue(bool_val=bool(val))
    if yang_type in ("uint64", "uint32"):
        return pb.TypedValue(uint_val=int(max(0, val)))
    if yang_type == "decimal64":
        return pb.TypedValue(float_val=float(val))
    # fallback
    return pb.TypedValue(string_val=str(val))


def _path_from_string(path_str: str) -> pb.Path:
    """
    Convert a YANG path string like
      /oc-if:interfaces/interface[name=Eth0]/state/counters/in-octets
    into a gNMI Path with PathElem list.
    """
    elems = []
    for segment in path_str.strip("/").split("/"):
        if not segment:
            continue
        if "[" in segment:
            name_part, rest = segment.split("[", 1)
            keys = {}
            for kv in rest.rstrip("]").split(","):
                k, v = kv.split("=", 1)
                keys[k.strip()] = v.strip()
            elems.append(pb.PathElem(name=name_part, key=keys))
        else:
            elems.append(pb.PathElem(name=segment))
    return pb.Path(elem=elems)


def _string_from_path(path: pb.Path) -> str:
    """Reconstruct a path string from PathElem list (for registry lookup)."""
    parts = []
    for elem in path.elem:
        if elem.key:
            ks = ",".join(f"{k}={v}" for k, v in elem.key.items())
            parts.append(f"{elem.name}[{ks}]")
        else:
            parts.append(elem.name)
    return "/" + "/".join(parts)


# ──────────────────────────────────────────────────────────────────────────────
# Notification builder
# ──────────────────────────────────────────────────────────────────────────────

def _make_notification(snap: FabricSnapshot, paths: list) -> pb.Notification:
    updates = []
    for path_str in paths:
        leaf = resolve_path(path_str)
        if leaf is None:
            continue
        try:
            val = leaf.value_fn(snap)
        except Exception as e:
            logger.warning("value_fn error for %s: %s", path_str, e)
            continue
        updates.append(pb.Update(
            path=_path_from_string(path_str),
            val=_typed_value(val, leaf.yang_type),
        ))
    return pb.Notification(
        timestamp=snap.timestamp_ns,
        update=updates,
    )


def _expand_subscription_path(path_str: str) -> list:
    """
    If the requested path is a prefix of multiple leaves, expand to all of them.
    Otherwise return exact match(es).
    """
    if path_str in REGISTRY:
        return [path_str]
    # Prefix expansion
    matched = [p for p in REGISTRY if p.startswith(path_str)]
    if matched:
        return matched
    # If empty path or root, return everything
    if path_str in ("", "/", "*"):
        return get_all_paths()
    return []


# ──────────────────────────────────────────────────────────────────────────────
# gNMI Servicer
# ──────────────────────────────────────────────────────────────────────────────

class GNMIServicer(pb_grpc.gNMIServicer):

    def __init__(self, sim: AllReduceSimulator):
        self._sim = sim

    # ── Capabilities ──────────────────────────────────────────────────────────

    def Capabilities(self, request, context):
        logger.debug("Capabilities request from %s", context.peer())
        models = [
            pb.ModelData(name="openconfig-interfaces",
                         organization="OpenConfig Working Group",
                         version="2.4.3"),
            pb.ModelData(name="openconfig-qos",
                         organization="OpenConfig Working Group",
                         version="0.2.3"),
            pb.ModelData(name="sonic-buffer",
                         organization="SONiC",
                         version="2023-01-01"),
            pb.ModelData(name="sonic-fabric",
                         organization="SONiC-Simulator",
                         version="1.0.0"),
        ]
        return pb.CapabilityResponse(
            supported_models=models,
            supported_encodings=["JSON_IETF", "PROTO"],
            g_n_m_i_version=GNMI_VERSION,
        )

    # ── Get ───────────────────────────────────────────────────────────────────

    def Get(self, request, context):
        snap = self._sim.get_snapshot()
        notifications = []

        paths_to_fetch = []
        if request.path:
            for p in request.path:
                path_str = _string_from_path(p)
                paths_to_fetch.extend(_expand_subscription_path(path_str))
        else:
            # No paths requested – return everything
            paths_to_fetch = get_all_paths()

        if not paths_to_fetch:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details("No matching YANG paths found")
            return pb.GetResponse()

        notif = _make_notification(snap, paths_to_fetch)
        return pb.GetResponse(notification=[notif])

    # ── Set ───────────────────────────────────────────────────────────────────

    def Set(self, request, context):
        """
        Accepts config knob updates.  Supported paths:
          /sonic-fabric:fabric/config/ecn-kmin-pct
          /sonic-fabric:fabric/config/ecn-kmax-pct
          /sonic-fabric:fabric/config/pfc-xoff-pct
          /sonic-fabric:fabric/config/data-size-gb
          /sonic-fabric:fabric/config/num-gpus
        """
        results = []
        for upd in request.update:
            path_str = _string_from_path(upd.path)
            val = upd.val

            cfg_map = {
                "/sonic-fabric:fabric/config/ecn-kmin-pct":   ("ecn_kmin_pct",   float(val.float_val)),
                "/sonic-fabric:fabric/config/ecn-kmax-pct":   ("ecn_kmax_pct",   float(val.float_val)),
                "/sonic-fabric:fabric/config/pfc-xoff-pct":   ("pfc_xoff_pct",   float(val.float_val)),
                "/sonic-fabric:fabric/config/data-size-gb":   ("data_size_gb",   float(val.float_val)),
                "/sonic-fabric:fabric/config/num-gpus":       ("num_gpus",       int(val.uint_val)),
                "/sonic-fabric:fabric/config/burst-factor":   ("burst_factor",   float(val.float_val)),
            }
            if path_str in cfg_map:
                attr, value = cfg_map[path_str]
                self._sim.update_config(**{attr: value})
                logger.info("Config updated: %s = %s", attr, value)
                # data-size-gb is always sent last by the ODL demo — use it as
                # the trigger signal so the full gNMI southbound path is exercised.
                if attr == "data_size_gb":
                    self._sim.trigger_allreduce()
                results.append(pb.UpdateResult(
                    path=upd.path,
                    op=pb.UpdateResult.UPDATE,
                ))
            else:
                logger.warning("Set to unknown path: %s", path_str)

        return pb.SetResponse(
            response=results,
            timestamp=time.time_ns(),
        )

    # ── Subscribe ─────────────────────────────────────────────────────────────

    def Subscribe(self, request_iterator, context):
        """
        Handles STREAM, ONCE, and POLL subscription modes.
        Each subscription request specifies paths + sample intervals.
        """
        peer = context.peer()
        logger.info("Subscribe from %s", peer)

        # First message must be a SubscriptionList
        try:
            first = next(request_iterator)
        except StopIteration:
            context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            context.set_details("Empty subscribe request")
            return

        if not first.HasField("subscribe"):
            context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            context.set_details("First message must be SubscriptionList")
            return

        sub_list = first.subscribe
        mode = sub_list.mode
        subscriptions = sub_list.subscription

        # Expand all requested paths
        path_map = {}   # path_str → {interval_ns, mode, last_val}
        for sub in subscriptions:
            path_str = _string_from_path(sub.path)
            expanded = _expand_subscription_path(path_str)
            interval = max(MIN_SAMPLE_INTERVAL_NS,
                           sub.sample_interval or DEFAULT_SAMPLE_INTERVAL_NS)
            for ep in expanded:
                path_map[ep] = {
                    "interval_ns":   interval,
                    "sub_mode":      sub.mode,
                    "last_val":      None,
                    "next_send_ns":  0,
                }

        if not path_map:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details("No paths matched")
            return

        logger.info(
            "Subscription: mode=%s paths=%d peer=%s",
            sub_list.Mode.Name(mode), len(path_map), peer
        )

        # ── ONCE mode: send snapshot then sync_response, done ──────────────
        if mode == pb.SubscriptionList.ONCE:
            snap = self._sim.get_snapshot()
            notif = _make_notification(snap, list(path_map.keys()))
            yield pb.SubscribeResponse(update=notif)
            yield pb.SubscribeResponse(sync_response=True)
            return

        # ── POLL mode: send on each Poll message ───────────────────────────
        if mode == pb.SubscriptionList.POLL:
            # Send initial sync
            snap = self._sim.get_snapshot()
            notif = _make_notification(snap, list(path_map.keys()))
            yield pb.SubscribeResponse(update=notif)
            yield pb.SubscribeResponse(sync_response=True)
            # Wait for Poll requests
            for req in request_iterator:
                if req.HasField("poll"):
                    snap = self._sim.get_snapshot()
                    notif = _make_notification(snap, list(path_map.keys()))
                    yield pb.SubscribeResponse(update=notif)
                if not context.is_active():
                    break
            return

        # ── STREAM mode ────────────────────────────────────────────────────
        # Group paths by interval for efficient batching
        now_ns = time.time_ns()
        for ep in path_map:
            path_map[ep]["next_send_ns"] = now_ns

        # Send initial sync burst
        snap = self._sim.get_snapshot()
        notif = _make_notification(snap, list(path_map.keys()))
        yield pb.SubscribeResponse(update=notif)
        yield pb.SubscribeResponse(sync_response=True)

        SLEEP_GRANULARITY_S = 0.05   # 50 ms polling granularity

        while context.is_active():
            now_ns = time.time_ns()
            due_paths = [
                ep for ep, meta in path_map.items()
                if now_ns >= meta["next_send_ns"]
            ]
            if due_paths:
                snap = self._sim.get_snapshot()

                # For ON_CHANGE, filter paths where value actually changed
                paths_to_send = []
                for ep in due_paths:
                    leaf = REGISTRY.get(ep)
                    if leaf is None:
                        continue
                    try:
                        current = leaf.value_fn(snap)
                    except Exception:
                        continue

                    sub_mode = path_map[ep]["sub_mode"]
                    if sub_mode == pb.ON_CHANGE:
                        last = path_map[ep]["last_val"]
                        if last is None or self._changed(last, current, leaf.yang_type):
                            paths_to_send.append(ep)
                            path_map[ep]["last_val"] = current
                    else:  # SAMPLE or TARGET_DEFINED
                        paths_to_send.append(ep)
                        path_map[ep]["last_val"] = current

                    # Schedule next send
                    path_map[ep]["next_send_ns"] = (
                        now_ns + path_map[ep]["interval_ns"]
                    )

                if paths_to_send:
                    # Group into one Notification per batch
                    notif = _make_notification(snap, paths_to_send)
                    if notif.update:
                        yield pb.SubscribeResponse(update=notif)

            time.sleep(SLEEP_GRANULARITY_S)

        logger.info("Subscribe stream closed for %s", peer)

    @staticmethod
    def _changed(old, new, yang_type: str, threshold: float = 0.02) -> bool:
        """True if value changed beyond threshold (for ON_CHANGE filtering)."""
        if yang_type in ("string", "bool"):
            return old != new
        try:
            if old == 0 and new == 0:
                return False
            denom = max(abs(old), abs(new), 1.0)
            return abs(new - old) / denom > threshold
        except Exception:
            return old != new


# ──────────────────────────────────────────────────────────────────────────────
# Server factory
# ──────────────────────────────────────────────────────────────────────────────

def create_server(
    sim: AllReduceSimulator,
    address: str = "[::]:9339",
    max_workers: int = 10,
) -> grpc.Server:
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=max_workers),
        options=[
            ("grpc.max_send_message_length",    -1),
            ("grpc.max_receive_message_length",  -1),
            ("grpc.keepalive_time_ms",        30000),
            ("grpc.keepalive_timeout_ms",     10000),
        ],
    )
    pb_grpc.add_gNMIServicer_to_server(GNMIServicer(sim), server)
    server.add_insecure_port(address)
    logger.info("gNMI server bound to %s", address)
    return server
