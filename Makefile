BINARY := provider-ectobase
IMAGE ?= ghcr.io/ectobase/gardener-extension-provider-ectobase:dev

.PHONY: build test check image chart integration pair
build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/$(BINARY) ./cmd/$(BINARY)

# Helm reads the chart in a subprocess, outside Go's test cache tracking.
test:
	go test -count=1 ./...

check: chart
	test -z "$$(gofmt -l cmd pkg test)" || { gofmt -l cmd pkg test; exit 1; }
	go mod tidy -diff
	go vet ./...
	$(MAKE) test build
	bin/$(BINARY) --help 2>&1 | grep -q -- '--mcm-image'

image:
	docker build -t $(IMAGE) .
	docker run --rm $(IMAGE) --help

chart:
	helm lint charts/provider-ectobase
	helm template provider-ectobase charts/provider-ectobase >/dev/null

# setup-envtest must have provided the local API server binaries.
integration:
	test -n "$(KUBEBUILDER_ASSETS)"
	GARDENER_DIR="$$(go list -m -f '{{.Dir}}' github.com/gardener/gardener)" \
	EVPN_DIR="$$(go list -m -f '{{.Dir}}' github.com/ectobase/ectobase-provider-evpn)" \
	go test -race -count=1 -timeout=3m -v -skip '^TestProviderPair$$' ./test/integration

pair:
	./hack/test-pair.sh
