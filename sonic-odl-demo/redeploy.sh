#!/usr/bin/env bash
# debug.sh — rebuild the bundle and restart ODL/Karaf with it installed.
#
# Usage:
#   ./debug.sh          # full rebuild + restart
#   ./debug.sh --clean  # also wipe Karaf cache (fixes stale OSGi state)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KARAF_HOME="$SCRIPT_DIR/karaf-0.23.0"
FEATURE_NAME="sonic-odl-gnmi-demo"   # name defined in src/main/features/features.xml
CLEAN_CACHE=false

for arg in "$@"; do
  [[ "$arg" == "--clean" ]] && CLEAN_CACHE=true
done

# ── 1. Stop any running Karaf ────────────────────────────────────────────────
echo "==> Stopping Karaf (if running)..."
if "$KARAF_HOME/bin/status" &>/dev/null; then
  "$KARAF_HOME/bin/stop" || true
  for i in $(seq 1 20); do
    "$KARAF_HOME/bin/status" &>/dev/null || break
    sleep 1
  done
  echo "    Karaf stopped."
else
  echo "    Karaf was not running."
fi

# ── 2. Optionally wipe OSGi bundle cache ────────────────────────────────────
if [[ "$CLEAN_CACHE" == true ]]; then
  echo "==> Cleaning Karaf cache (data/cache, data/tmp)..."
  rm -rf "$KARAF_HOME/data/cache" "$KARAF_HOME/data/tmp"
fi

# Remove any previously deployed .kar so we don't load stale versions
echo "==> Removing old .kar from deploy/..."
rm -f "$KARAF_HOME/deploy/"*.kar

# ── 3. Copy config file ──────────────────────────────────────────────────────
echo "==> Copying Karaf config..."
cp "$SCRIPT_DIR/karaf-etc/org.opendaylight.demo.sonic.cfg" \
   "$KARAF_HOME/etc/"

# ── 4. Maven build ───────────────────────────────────────────────────────────
echo "==> Building (mvn clean install -DskipTests)..."
cd "$SCRIPT_DIR"
# install (not just package) so the bundle JAR lands in local Maven repo,
# which is required for the kar goal to embed it in the KAR archive.
mvn clean install -DskipTests

# ── 5. Start Karaf in the background ────────────────────────────────────────
echo "==> Starting Karaf in background..."
"$KARAF_HOME/bin/start"

# ── 7. Wait for Karaf client port (8101) to be ready ────────────────────────
echo -n "==> Waiting for Karaf to be ready "
for i in $(seq 1 60); do
  if bash -c "echo > /dev/tcp/localhost/8101" 2>/dev/null; then
    echo " ready."
    break
  fi
  echo -n "."
  sleep 2
done
echo ""

# ── 8. Install prerequisite features + bundle directly from file ─────────────
# Use file: URL for the bundle so Karaf always loads the freshly built JAR,
# bypassing any stale copy in ~/.m2 or the Karaf system repo.
BUNDLE_JAR="file:$SCRIPT_DIR/bundle/target/sonic-odl-demo-bundle-1.0.0-SNAPSHOT.jar"

echo "==> Installing prerequisites and bundle..."
"$KARAF_HOME/bin/client" 2>/dev/null <<KARAF_CMDS
feature:install aries-blueprint
feature:install pax-web-http-whiteboard
bundle:install -s $BUNDLE_JAR
bundle:list | grep -i sonic
KARAF_CMDS
echo "    Done."

sleep 3

echo "==> Checking bundle state..."
"$KARAF_HOME/bin/client" "bundle:list | grep -i sonic" 2>/dev/null || true

echo ""
echo "    Dashboard: http://localhost:8181/sonic-demo/"
echo ""

# ── 9. Attach to running Karaf console interactively ────────────────────────
echo "==> Attaching to Karaf console (Ctrl-D to detach without stopping)..."
echo "    Useful commands:"
echo "      bundle:list | grep sonic          (check bundle state)"
echo "      log:tail | grep sonic             (live log)"
echo "      feature:list | grep sonic         (feature state)"
echo "      web:list                          (check servlet registration)"
echo ""

# bin/client (no args) connects to the already-running Karaf via SSH on 8101
exec "$KARAF_HOME/bin/client"
