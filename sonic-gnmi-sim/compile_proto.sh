#!/usr/bin/env bash
# compile_proto.sh – Compile gnmi.proto and patch the generated import
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "→ Compiling gnmi.proto …"
python -m grpc_tools.protoc \
    -I proto \
    --python_out=simulator \
    --grpc_python_out=simulator \
    proto/gnmi.proto

# Fix the bare 'import gnmi_pb2' in generated grpc stub so it works
# when the simulator package is imported as a module.
echo "→ Patching gnmi_pb2_grpc.py import …"
sed -i 's/^import gnmi_pb2 as gnmi__pb2/from simulator import gnmi_pb2 as gnmi__pb2/' \
    simulator/gnmi_pb2_grpc.py

echo "✓ Proto compiled:  simulator/gnmi_pb2.py  simulator/gnmi_pb2_grpc.py"
