#!/usr/bin/env bash
# Copyright 2026 Taizeng Wu.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Synchronises every derived manifest from its single source of truth:
#   config/crd/bases/*.yaml               -> charts/metering/templates/crd/*.yaml
#   config/rbac/role.yaml                 -> charts/metering/templates/rbac/manager-role.yaml
#   examples/dashboards/*.json            -> charts/metering/dashboards/*.json
#   config/default (kustomize build)      -> dist/install.yaml
#
# Usage: hack/sync-manifests.sh            (run `make manifests` first)
#        KUSTOMIZE=/path/to/kustomize hack/sync-manifests.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

KUSTOMIZE="${KUSTOMIZE:-}"
if [[ -z "${KUSTOMIZE}" ]]; then
  if [[ -x "${ROOT}/bin/kustomize" ]]; then
    KUSTOMIZE="${ROOT}/bin/kustomize"
  elif command -v kustomize >/dev/null 2>&1; then
    KUSTOMIZE="$(command -v kustomize)"
  else
    echo "kustomize not found; run 'make kustomize' or set KUSTOMIZE" >&2
    exit 1
  fi
fi

echo ">> charts/metering/templates/{crd,rbac/manager-role.yaml}"
go run ./hack/syncmanifests \
  -crd-dir config/crd/bases \
  -role config/rbac/role.yaml \
  -chart charts/metering

echo ">> charts/metering/dashboards"
mkdir -p charts/metering/dashboards
rm -f charts/metering/dashboards/*.json
cp examples/dashboards/*.json charts/metering/dashboards/

echo ">> dist/install.yaml"
mkdir -p dist
tmp="$(mktemp)"
trap 'rm -f "${tmp}"' EXIT
"${KUSTOMIZE}" build config/default > "${tmp}"
chmod 0644 "${tmp}"
mv "${tmp}" dist/install.yaml
trap - EXIT
