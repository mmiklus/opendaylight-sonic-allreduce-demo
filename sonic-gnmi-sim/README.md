# SONiC gNMI AI-Fabric Simulator

A fully functional **gNMI gRPC server** that simulates a SONiC spine-leaf fabric
under ring-AllReduce training traffic, with realistic SONiC / OpenConfig YANG paths.

```
┌─────────────────────────────────────────────────────────────────┐
│                     sonic-gnmi-simulator                        │
│                                                                 │
│  ┌─────────────────────┐     ┌──────────────────────────────┐  │
│  │  AllReduce Engine   │────▶│  YANG Data Store             │  │
│  │                     │     │  sonic-buffer  oc-qos  oc-if │  │
│  │  ring-AllReduce:    │     └──────────────┬───────────────┘  │
│  │   • Scatter-Reduce  │                    │                   │
│  │   • AllGather       │          ┌─────────▼──────────┐       │
│  │   • DCQCN feedback  │          │  gNMI gRPC :9339   │       │
│  │   • PFC / ECN model │          │  Capabilities      │       │
│  └─────────────────────┘          │  Get               │       │
│                                   │  Set (config)      │       │
│  ┌─────────────────────┐          │  Subscribe STREAM  │       │
│  │  REST API :8080     │          │  Subscribe ONCE    │       │
│  │  /allreduce/trigger │          │  Subscribe POLL    │       │
│  │  /snapshot          │          └────────────────────┘       │
│  │  /config            │                                        │
│  │  /metrics/prometheus│                                        │
│  └─────────────────────┘                                        │
└─────────────────────────────────────────────────────────────────┘
```

## Simulated YANG Paths

| Model | Example paths |
|-------|--------------|
| `sonic-buffer` | `BUFFER_POOL_TABLE/…/watermark_percent` <br> `PERIODIC_WATERMARKS/…[name=Q3]/watermark_percent` |
| `oc-qos` | `pfc-watchdog/state/counters/pause-frames-per-second` <br> `interfaces/interface[name=Ethernet0]/output/queues/queue[name=Q4]/wred/state/ecn-mark-rate-percent` |
| `oc-if` | `interfaces/interface[name=Ethernet0]/state/counters/in-octets` <br> `interfaces/interface[name=Ethernet0]/state/utilization-percent` |
| `sonic-fabric` | `fabric/allreduce/state/phase` |

Total simulated leaves: **~600+** across 16 interfaces × 8 queues × multiple counter types.

---

## Quick Start

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Start the simulator (default: 8 GPUs, 4 GiB tensor, 400GbE links)
python run.py

# 3. In another terminal — run the example client
python client/gnmi_client.py --mode all

# 4. Trigger an AllReduce from curl
curl -s -X POST http://localhost:8080/allreduce/trigger \
     -H "Content-Type: application/json" \
     -d '{"data_size_gb": 8.0, "num_gpus": 16}' | python3 -m json.tool

# 5. Watch live snapshot
curl -s http://localhost:8080/snapshot | python3 -m json.tool

# 6. Browse all YANG paths
curl -s http://localhost:8080/paths | python3 -m json.tool

# 7. Read a single path
curl -s "http://localhost:8080/path?path=/oc-qos:qos/pfc-watchdog/state/counters/pause-frames-per-second"
```

---

## CLI Options

```
python run.py --help

  --gnmi-port     gRPC port (default 9339 — standard gNMI port)
  --rest-port     REST API port (default 8080)
  --gpus          GPUs in collective (default 8)
  --data-size     Gradient tensor size GiB (default 4.0)
  --link-speed    Link speed Gbps (default 400.0)
  --spines        Spine switch count (default 4)
  --leaves        Leaf/ToR switch count (default 4)
  --rails         RoCE rail count per GPU (default 4)
  --auto-trigger  Auto-trigger AllReduce every --iteration-interval seconds
  --iteration-interval  Seconds between training iterations (default 10)
  --verbose       Debug logging
```

### Large-scale simulation example (256 GPUs, 100GbE)

```bash
python run.py --gpus 256 --data-size 32.0 --link-speed 100 \
              --spines 8 --leaves 16 --rails 8 \
              --auto-trigger --iteration-interval 15
```

---

## gNMI Subscribe Example (Python)

```python
import grpc
from simulator import gnmi_pb2 as pb, gnmi_pb2_grpc as pb_grpc

channel = grpc.insecure_channel("localhost:9339")
stub = pb_grpc.gNMIStub(channel)

# Subscribe to buffer watermark + PFC rate, 500ms sample interval
sub = pb.SubscriptionList(
    mode=pb.SubscriptionList.STREAM,
    subscription=[
        pb.Subscription(
            path=pb.Path(elem=[
                pb.PathElem(name="sonic-buffer:sonic-buffer"),
                pb.PathElem(name="BUFFER_POOL_TABLE"),
                pb.PathElem(name="BUFFER_POOL_TABLE_LIST",
                            key={"name": "ingress_lossless_pool"}),
                pb.PathElem(name="watermark_percent"),
            ]),
            mode=pb.SAMPLE,
            sample_interval=500_000_000,
        ),
    ],
)

for resp in stub.Subscribe(iter([pb.SubscribeRequest(subscribe=sub)])):
    if resp.HasField("update"):
        for upd in resp.update.update:
            print(upd.val.double_val, "%")
```

---

## OpenDaylight Integration

This simulator is designed to be used as the southbound gNMI target for
OpenDaylight's gNMI southbound plugin.  In ODL:

```
POST /restconf/data/network-topology:network-topology/topology=gnmi-topology/node
{
  "node": [{
    "node-id": "sonic-spine-01",
    "gnmi-topology:connection-parameters": {
      "host": "localhost",
      "port": 9339,
      "connection-type": "INSECURE"
    }
  }]
}
```

ODL will then issue `Capabilities`, mount the node, and can issue
`Get` / `Subscribe` requests through its RESTCONF northbound.

---

## REST API Reference

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/health` | Liveness check |
| `GET` | `/snapshot` | Full FabricSnapshot JSON |
| `GET` | `/paths` | All simulated YANG paths |
| `GET` | `/paths?model=oc-qos` | Filter by YANG model |
| `GET` | `/path?path=<yang-path>` | Single leaf value |
| `POST` | `/allreduce/trigger` | Start AllReduce simulation |
| `GET` | `/allreduce/status` | Phase / progress |
| `POST` | `/config` | Update simulation knobs |
| `GET` | `/config` | Read current config |
| `GET` | `/metrics/prometheus` | Prometheus text exposition |

Full interactive docs at **http://localhost:8080/docs**

---

## AllReduce Traffic Model

The simulator implements **NCCL-style ring-AllReduce**:

```
Phase 1: Scatter-Reduce  (N−1 steps)
  Each GPU sends   data_size / N  bytes to next peer
  → buffer watermark ramps up
  → ECN onset at Kmin (default 15% of shared buffer)
  → DCQCN feedback suppresses sender rate

Phase 2: AllGather  (N−1 steps)
  Re-broadcast reduced gradients
  → slightly lower congestion (DCQCN already active)
  → PFC may trigger if Xoff threshold crossed

Phase 3: Drain
  DCQCN fully suppressed, queues drain
  → exponential decay back to baseline
```

Fabric metrics affected:
- **Buffer watermark** — proportional to traffic intensity and burst factor
- **PFC pause rate** — activates when buffer > `pfc_xoff_pct` (default 65%)
- **ECN mark rate** — WRED marks CE when buffer between Kmin/Kmax
- **Link utilisation** — peaks at `2*(N-1)/N × link_speed`
- **Queue depths Q3/Q4** — RoCE ctrl/data queues absorb AllReduce traffic

---

## Project Structure

```
sonic-gnmi-sim/
├── proto/
│   └── gnmi.proto              # gNMI v0.7 protobuf (self-contained)
├── simulator/
│   ├── __init__.py
│   ├── gnmi_pb2.py             # generated (run compile_proto.sh)
│   ├── gnmi_pb2_grpc.py        # generated
│   ├── allreduce.py            # ring-AllReduce simulation engine
│   ├── yang_store.py           # SONiC/OC YANG path registry (~600 leaves)
│   ├── server.py               # gNMI gRPC servicer
│   └── rest_api.py             # FastAPI REST control plane
├── client/
│   └── gnmi_client.py          # example gNMI client
├── run.py                      # main entry point
├── requirements.txt
└── README.md
```
