#!/usr/bin/env bash
# build.sh — builds the smart-scheduler binary and all Volcano engine binaries
# Output: _output/bin/
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
VOLCANO_DIR="$(cd "${ROOT}/../Orchestartion-VC/volcano" && pwd)"

VERSION="${VERSION:-v0.1.0-alpha.1}"
BIN_DIR="${ROOT}/_output/bin"
GO="${GO:-go}"

GITSHA=$(git -C "${VOLCANO_DIR}" rev-parse --short HEAD 2>/dev/null || echo "unknown")
DATE=$(date "+%Y-%m-%d %H:%M:%S")

VOLCANO_LD_FLAGS="-X 'volcano.sh/volcano/pkg/version.GitSHA=${GITSHA}' \
  -X 'volcano.sh/volcano/pkg/version.Built=${DATE}' \
  -X 'volcano.sh/volcano/pkg/version.Version=${VERSION}'"

SMART_LD_FLAGS="-X 'examar.io/smart-scheduler/pkg/version.Version=${VERSION}'"

mkdir -p "${BIN_DIR}"

echo "==> Building smart-scheduler ${VERSION} (${GITSHA})"
cd "${ROOT}"
CGO_ENABLED=0 "${GO}" build -ldflags "${SMART_LD_FLAGS}" \
  -o "${BIN_DIR}/smart-scheduler" ./cmd/smart-scheduler
echo "    OK: ${BIN_DIR}/smart-scheduler"

echo ""
echo "==> Building Volcano engine binaries"
cd "${VOLCANO_DIR}"

for target in \
  "vc-scheduler:./cmd/scheduler" \
  "vc-agent-scheduler:./cmd/agent-scheduler" \
  "vc-controller-manager:./cmd/controller-manager" \
  "vc-webhook-manager:./cmd/webhook-manager" \
  "vc-agent:./cmd/agent" \
  "network-qos:./cmd/network-qos" \
  "vcctl:./cmd/cli" \
  "vcancel:./cmd/cli/vcancel" \
  "vresume:./cmd/cli/vresume" \
  "vsuspend:./cmd/cli/vsuspend" \
  "vjobs:./cmd/cli/vjobs" \
  "vqueues:./cmd/cli/vqueues" \
  "vsub:./cmd/cli/vsub"; do
  name="${target%%:*}"
  pkg="${target##*:}"
  CGO_ENABLED=0 "${GO}" build -ldflags "${VOLCANO_LD_FLAGS}" \
    -o "${BIN_DIR}/${name}" "${pkg}"
  echo "    OK: ${BIN_DIR}/${name}"
done

echo ""
echo "==> Build complete. Binaries in ${BIN_DIR}/"
ls -lh "${BIN_DIR}/"
