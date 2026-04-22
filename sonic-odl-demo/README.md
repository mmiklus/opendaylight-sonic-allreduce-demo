# SONiC ODL gNMI Demo — OpenDaylight Module

An OSGi bundle deployable into **Apache Karaf 4.4.x** (the container used by
OpenDaylight Potassium / Scandium) that:

1. Opens a **gNMI gRPC Subscribe stream** to the SONiC AI-fabric simulator
2. Parses incoming SONiC / OpenConfig YANG leaf values into a `FabricSnapshot`
3. Exposes a **REST API** at `/sonic-demo/api/*` (via OSGi HttpService / Jetty)
4. Serves a **live dashboard HTML page** at `http://karaf-host:8181/sonic-demo/`

```
┌──────────────────────────────────────────────────────────────────┐
│  Apache Karaf 4.4  (ODL container)              :8181            │
│                                                                  │
│  ┌────────────────────────────────────────────────────────────┐  │
│  │  sonic-odl-demo OSGi Bundle                               │  │
│  │                                                            │  │
│  │  Blueprint DI                                              │  │
│  │   ├─ TelemetryCollector ──► SonicGnmiClient               │  │
│  │   │       │  gNMI Subscribe (gRPC)                         │  │
│  │   │       └──────────────────────────► SONiC sim :9339    │  │
│  │   │                                                        │  │
│  │   ├─ TelemetryCache   (FabricSnapshot ring buffer)        │  │
│  │   │                                                        │  │
│  │   └─ DashboardServlet (OSGi HttpService)                  │  │
│  │          /sonic-demo/           → dashboard HTML           │  │
│  │          /sonic-demo/api/snapshot   → latest JSON          │  │
│  │          /sonic-demo/api/history    → time-series JSON     │  │
│  │          /sonic-demo/api/status     → collector health     │  │
│  │          /sonic-demo/api/allreduce/trigger → gNMI Set      │  │
│  └────────────────────────────────────────────────────────────┘  │
│  pax-web / Jetty (OSGi HttpService provider)                     │
└──────────────────────────────────────────────────────────────────┘
           ▲ browser polls /sonic-demo/api/snapshot every 600ms
```

---

## Prerequisites

| Component | Version | Notes |
|-----------|---------|-------|
| JDK | 17+ | Required for virtual threads (Thread.ofVirtual) |
| Maven | 3.9+ | |
| Apache Karaf | 4.4.6 | Or OpenDaylight Potassium/Scandium (see below) |
| SONiC gNMI Simulator | — | From `sonic-gnmi-sim/` in this repo |

---

## Getting Apache Karaf / OpenDaylight

This bundle runs inside a **Karaf** OSGi container.  You only need one of the
two options below.

### Option A — Standalone Apache Karaf (recommended for this demo)

The bundle only requires Karaf with pax-web/Jetty; the full OpenDaylight
distribution is not needed for the demo.

```bash
# Download and extract Karaf 4.4.6
curl -LO https://downloads.apache.org/karaf/4.4.6/apache-karaf-4.4.6.tar.gz
tar xzf apache-karaf-4.4.6.tar.gz

# Set KARAF_HOME — add this to your ~/.bashrc or ~/.zshrc to make it permanent
export KARAF_HOME=$PWD/apache-karaf-4.4.6

# Start Karaf (interactive console)
$KARAF_HOME/bin/karaf
```

> **Checksum / release page:** https://karaf.apache.org/download.html

### Option B — Full OpenDaylight distribution

OpenDaylight Scandium bundles Karaf 4.4.x.  Download the integration zip from
the OpenDaylight release page:

```bash
# Check https://docs.opendaylight.org for the latest Scandium release asset.
# The distribution is a tar.gz named karaf-<odl-version>.tar.gz, e.g.:
tar xzf karaf-0.20.x.tar.gz

export KARAF_HOME=$PWD/karaf-0.20.x
$KARAF_HOME/bin/karaf
```

> **ODL release downloads:** https://docs.opendaylight.org/en/latest/downloads.html

### Verify Karaf is running

After `$KARAF_HOME/bin/karaf` starts you should see the Karaf banner and a
`karaf@root>` prompt.  The HTTP port is 8181 by default:

```
karaf@root> feature:list | grep pax-web-http
```

---

## Quick Start

### 1. Start the SONiC gNMI simulator

```bash
cd ../sonic-gnmi-sim
pip install -r requirements.txt
python run.py --gnmi-port 9339 --rest-port 8080

# (Keep running in this terminal)
```

### 2. Build the ODL bundle

```bash
cd sonic-odl-demo
mvn clean package -DskipTests
```

This produces:
- `bundle/target/sonic-odl-demo-bundle-1.0.0-SNAPSHOT.jar`  — the OSGi bundle
- `features/target/sonic-odl-demo-features-1.0.0-SNAPSHOT.kar` — Karaf archive

### 3. Deploy to Karaf

**Option A — .kar file (recommended for demo):**

```bash
cp features/target/sonic-odl-demo-features-1.0.0-SNAPSHOT.kar \
   $KARAF_HOME/deploy/
# Karaf auto-installs .kar files from the deploy/ directory
```

**Option B — Karaf console:**

```
karaf@root> feature:repo-add \
    mvn:org.opendaylight.demo/sonic-odl-demo-features/1.0.0-SNAPSHOT/xml/features

karaf@root> feature:install sonic-odl-gnmi-demo
```

**Option B2 — raw bundle install (fastest for dev iterations):**

```
karaf@root> bundle:install -s \
    file:bundle/target/sonic-odl-demo-bundle-1.0.0-SNAPSHOT.jar
```

### 4. Open the dashboard

```
http://localhost:8181/sonic-demo/
```

### 5. Trigger an AllReduce

From the dashboard: adjust the GPU/tensor sliders and click **⚡ Trigger AllReduce**.

Or via curl directly to ODL:

```bash
curl -X POST http://localhost:8181/sonic-demo/api/allreduce/trigger \
     -H "Content-Type: application/json" \
     -d '{"num_gpus": 16, "data_size_gb": 8.0}'
```

---

## Project Structure

```
sonic-odl-demo/
├── pom.xml                              # Parent Maven POM
├── bundle/
│   ├── pom.xml                          # OSGi bundle with embedded gRPC
│   └── src/main/
│       ├── proto/
│       │   └── gnmi.proto               # gNMI v0.7 protobuf
│       ├── java/org/opendaylight/demo/sonic/
│       │   ├── gnmi/
│       │   │   ├── GnmiPathHelper.java  # YANG path ↔ gNMI PathElem
│       │   │   ├── SonicGnmiClient.java # gRPC channel + Subscribe stream
│       │   │   └── NotificationParser.java # Notification → FabricSnapshot
│       │   ├── telemetry/
│       │   │   ├── FabricSnapshot.java  # immutable telemetry data class
│       │   │   ├── TelemetryCache.java  # thread-safe snapshot + history store
│       │   │   └── TelemetryCollector.java # Blueprint bean, gNMI lifecycle
│       │   └── web/
│       │       ├── DashboardServlet.java   # HTML + REST API servlet
│       │       └── HttpServiceRegistrar.java # OSGi HttpService registration
│       └── resources/
│           ├── OSGI-INF/blueprint/
│           │   └── sonic-demo.xml       # Blueprint DI wiring
│           └── web/
│               └── index.html           # Dashboard HTML (bundled in JAR)
├── features/
│   ├── pom.xml
│   └── src/main/features/
│       └── features.xml                 # Karaf feature descriptor
├── karaf-etc/
│   └── org.opendaylight.demo.sonic.cfg  # Config override file for Karaf
└── README.md
```

---

## REST API Reference

All endpoints served by ODL's Karaf Jetty at `http://karaf-host:8181`.

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/sonic-demo/` | Dashboard HTML page |
| `GET` | `/sonic-demo/api/snapshot` | Latest FabricSnapshot (JSON) |
| `GET` | `/sonic-demo/api/history` | Rolling history array (JSON) |
| `GET` | `/sonic-demo/api/status` | Collector health + gNMI stats |
| `GET` | `/sonic-demo/api/paths` | Subscribed YANG paths list |
| `POST` | `/sonic-demo/api/allreduce/trigger` | Trigger AllReduce via gNMI Set |

### Snapshot response example

```json
{
  "timestamp_ns":          1711234567890000000,
  "collected_at_ms":       1711234567891,
  "buffer_watermark_pct":  72.4,
  "pfc_pause_rate":        341.8,
  "ecn_mark_rate_pct":     28.1,
  "link_util_pct":         83.6,
  "queue_depths_pct":      [2.1, 1.4, 2.9, 61.3, 89.7, 0.8, 0.4, 0.2],
  "rx_bytes_total":        184467440737,
  "tx_bytes_total":        184467440512,
  "pfc_frames_total":      14821,
  "ecn_marked_pkts_total": 3910221,
  "drops_total":           0,
  "ar_phase":              "ALLGATHER",
  "ar_step":               9,
  "ar_total_steps":        30
}
```

---

## Subscribed YANG Paths

The bundle subscribes to 21 YANG leaves via a single gNMI SubscriptionList:

```
sonic-buffer model (4 leaves):
  /sonic-buffer:sonic-buffer/BUFFER_POOL_TABLE
    /BUFFER_POOL_TABLE_LIST[name=ingress_lossless_pool]/watermark_percent
  /sonic-buffer:sonic-buffer/PERIODIC_WATERMARKS
    /PERIODIC_WATERMARKS_LIST[name=Q0..Q7]/watermark_percent  (×8)

oc-qos model (6 leaves):
  /oc-qos:qos/pfc-watchdog/state/counters/pause-frames-per-second
  /oc-qos:qos/pfc-watchdog/state/counters/rx-pfc-pause-pkts
  /oc-qos:qos/interfaces/interface[name=Ethernet0]
    /output/queues/queue[name=Q4]/wred/state/ecn-mark-rate-percent
  /oc-qos:qos/interfaces/interface[name=Ethernet0]
    /output/queues/queue[name=Q4]/wred/state/ecn-marked-pkts

oc-if model (4 leaves):
  /oc-if:interfaces/interface[name=Ethernet0]/state/utilization-percent
  /oc-if:interfaces/interface[name=Ethernet0]/state/counters/in-octets
  /oc-if:interfaces/interface[name=Ethernet0]/state/counters/out-octets
  /oc-if:interfaces/interface[name=Ethernet0]/state/counters/out-discards

sonic-fabric model (3 leaves — simulator-specific):
  /sonic-fabric:fabric/allreduce/state/phase
  /sonic-fabric:fabric/allreduce/state/step
  /sonic-fabric:fabric/allreduce/state/total-steps
```

---

## Configuration

Copy `karaf-etc/org.opendaylight.demo.sonic.cfg` to `$KARAF_HOME/etc/` to
override the Blueprint defaults:

```properties
gnmiHost=192.168.1.10   # remote SONiC simulator
gnmiPort=9339
sampleIntervalMs=500
reconnectDelayMs=3000
historySize=120
```

Changes require a bundle restart:
```
karaf@root> bundle:restart sonic-odl-demo-bundle
```

---

## Karaf Console Diagnostics

```
# Check bundle state (should be "Active")
karaf@root> bundle:list | grep sonic

# Live bundle log
karaf@root> log:tail | grep sonic

# Check OSGi HttpService registrations
karaf@root> web:list

# Inspect Blueprint container
karaf@root> blueprint:show org.opendaylight.demo.sonic-odl-demo
```

---

## Relationship to ODL gNMI Southbound Plugin

This demo embeds a direct gRPC/gNMI client inside the bundle for simplicity.
OpenDaylight's proper gNMI southbound plugin
(`io.lighty.gnmi` / `odl-gnmi-south-*`) provides the same connectivity
through the MD-SAL data store, mounted as a network-topology node.

To mount the SONiC simulator through the ODL gNMI southbound instead:

```bash
# 1. Install the gNMI southbound feature in ODL
karaf@root> feature:install odl-gnmi-south-topology

# 2. Mount the SONiC simulator as a gNMI node via RESTCONF
curl -X PUT \
  http://localhost:8181/restconf/data/network-topology:network-topology/\
topology=gnmi-topology/node=sonic-spine-01 \
  -H "Content-Type: application/json" \
  -H "Authorization: Basic YWRtaW46YWRtaW4=" \
  -d '{
    "node": [{
      "node-id": "sonic-spine-01",
      "gnmi-topology:connection-parameters": {
        "host": "localhost",
        "port": 9339,
        "connection-type": "INSECURE"
      }
    }]
  }'

# 3. Read a YANG leaf via RESTCONF (ODL proxies to gNMI Get)
curl http://localhost:8181/restconf/data/network-topology:network-topology/\
topology=gnmi-topology/node=sonic-spine-01/\
node-state/yang-ext:mount/\
sonic-buffer:sonic-buffer/BUFFER_POOL_TABLE/\
BUFFER_POOL_TABLE_LIST=ingress_lossless_pool/watermark_percent \
  -H "Authorization: Basic YWRtaW46YWRtaW4="
```

The TelemetryCollector in this bundle could be refactored to read from
MD-SAL operational datastore instead of maintaining its own gRPC client,
making it a proper ODL northbound consumer.
