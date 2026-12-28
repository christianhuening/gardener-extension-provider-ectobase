#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

cd "$(dirname "$0")/.."
export GOWORK=off
unset KUBECONFIG USE_EXISTING_CLUSTER KUBEBUILDER_ASSETS ENVTEST_USE_ENV
unset TEST_ASSET_KUBE_APISERVER TEST_ASSET_KUBECTL TEST_ASSET_ETCD
work="$(mktemp -d "${TMPDIR:-/tmp}/ectobase-pair.XXXXXXXX")"
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/tmp"
export TMPDIR="$work/tmp"

go mod download
if [[ -z "${ECTOBASE_SIM_BINARY:-}" ]]; then
  version="$(go list -m -f '{{.Version}}' github.com/ectobase/ectobase)"
  export ECTOBASE_SIM_BINARY="$work/ectoctl-sim"
  # Central's apiserver-kit override belongs only in the simulator build.
  (
    cd "$work"
    go mod init example.test/simbuild
    go mod edit -require="github.com/ectobase/ectobase@$version" \
      -replace=go.opendefense.cloud/kit=github.com/trevex/apiserver-kit@v0.0.0-20261223194237-ac97333aab91
    go build -mod=mod -o "$ECTOBASE_SIM_BINARY" github.com/ectobase/ectobase/cmd/ectoctl-sim
  )
fi

if [[ -z "${ECTOBASE_SIM_KUBERNETES_BINARIES:-}" ]]; then
  if [[ "$(go env GOOS)/$(go env GOARCH)" != linux/amd64 ]]; then
    echo "Provide ECTOBASE_SIM_KUBERNETES_BINARIES for this platform" >&2
    exit 1
  fi
  GOBIN="$work" go install sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.4-0.20261123171039-055e78270477
  assets="$("$work/setup-envtest" --use-env=false --bin-dir "$work/assets" use -p path 1.37.0)"
  [[ "$assets" == "$work/assets/"* ]]
  controller="$assets/kube-controller-manager"
  curl -fsSL --retry 3 https://dl.k8s.io/release/v1.37.0/bin/linux/amd64/kube-controller-manager -o "$controller"
  printf '%s  %s\n' 4eb2466c5cd28e2d9c3feef812663b05206581101809af8c26c38de5f664c6d3 "$controller" | sha256sum --check
  chmod +x "$controller"
  export ECTOBASE_SIM_KUBERNETES_BINARIES="$assets"
fi
export KUBEBUILDER_ASSETS="$ECTOBASE_SIM_KUBERNETES_BINARIES"
export ECTOBASE_TEST_DIR="${ECTOBASE_TEST_DIR:-$work/sim}"
test -x "$KUBEBUILDER_ASSETS/kube-apiserver"
test -x "$KUBEBUILDER_ASSETS/kube-controller-manager"
test -x "$ECTOBASE_SIM_BINARY"

# Use each controller's own go.mod, including the driver version providing
# the extension’s class types. The test installs its matching tenant role.
mcm="$(go list -m -f '{{.Dir}}' github.com/gardener/machine-controller-manager)"
MCM_PROVIDER_DIR="$(go list -m -f '{{.Dir}}' github.com/christianhuening/machine-controller-manager-provider-ectobase)"
GARDENER_DIR="$(go list -m -f '{{.Dir}}' github.com/gardener/gardener)"
EVPN_DIR="$(go list -m -f '{{.Dir}}' github.com/ectobase/ectobase-provider-evpn)"
export MCM_PROVIDER_DIR GARDENER_DIR EVPN_DIR
export ECTOBASE_TEST_MCM="$work/machine-controller-manager"
export ECTOBASE_TEST_DRIVER="$work/machine-controller-manager-provider-ectobase"
CGO_ENABLED=0 go -C "$mcm" build -mod=readonly -trimpath -ldflags="-s -w" -o "$ECTOBASE_TEST_MCM" ./cmd/machine-controller-manager
CGO_ENABLED=0 go -C "$MCM_PROVIDER_DIR" build -mod=readonly -trimpath -ldflags="-s -w" -o "$ECTOBASE_TEST_DRIVER" ./cmd/machine-controller-manager-provider-ectobase
go test -race -count=1 -timeout=12m -v -run '^TestProviderPair$' ./test/integration
