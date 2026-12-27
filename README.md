# Gardener provider for Ectobase

This extension provisions workers for **hosted Gardener Shoots** on [Ectobase](https://github.com/ectobase/ectobase). It runs on a seed and installs the [machine provider](https://github.com/christianhuening/machine-controller-manager-provider-ectobase) beside Gardener’s machine-controller-manager (MCM). Central owns VM scheduling and storage. The controllers have no cell or host privileges.

**Experimental.** The current target is Gardener v1.156.1, MCM v0.63.1, Ectobase [759b039](https://github.com/ectobase/ectobase/tree/759b039112afe90748dec180d66cbb2c706c6c1f) and EVPN [85ba538](https://github.com/ectobase/ectobase-provider-evpn/tree/85ba538c0f3a2f1db4a224e02b4a7df6af928e6f). The [first guest boot and live Shoot](https://github.com/christianhuening/gardener-extension-provider-ectobase/issues/1) still need qualification. The example versions and registry paths illustrate a release. They do not imply that one has been published.

## What runs where

| Component | Responsibility |
| --- | --- |
| Infrastructure | Resolve a tenant EVPN Network, optionally create it, wait for readiness and record its UID, MTU and node CIDR. Keep it through migration. |
| ControlPlane | Reconcile Gardener ManagedResources for the seed’s cloud node controller and its Shoot RBAC. Use a rotating Shoot access Secret. Handle hibernation and migration. |
| Admission webhook | Inject the MCM provider, private memory for building bootstrap disks and VPA settings. Set `--cloud-provider=external` on kubelet. Gardener manages the serving certificate and CA rotation. |
| Worker | Resolve disk images and cell selectors, generate a class and deployment per pool and zone, and hand rollout, state restoration, health and cleanup to Gardener. |
| MCM sidecar | Import a boot disk and a private `config-2` disk, start a central Machine and remove its owned resources during deletion. |
| Cloud node controller | Use Kubernetes’ `InstancesV2` interface to project VM identity, topology and the verified EVPN lease address onto the Node. Clear the uninitialized taint. |

Use [the operator guide](docs/operations.md) for all prerequisites, privileges, installation and the first-Shoot checklist. The [research notes](docs/research.md) link the upstream contracts and explain the design.

## Scope

- One tenant namespace and one IPv4 network per Shoot. Use a routed network with working DNS and a CNI overlay. A Ready EVPN Network alone is insufficient.
- Rolling updates, one explicitly typed root volume, OCI guest images and an external OS extension. Prefer immutable image digests. Native guest bootstrap is [tracked separately](https://github.com/christianhuening/machine-controller-manager-provider-ectobase/issues/1).
- No self-hosted control planes, in-place OS updates, extra worker data volumes, per-worker encryption requests, provider-managed ingress, Service load balancers, CSI provisioner, DNSRecord or backup controllers. Use independent extensions where applicable.

## Development

Use the Go version from `go.mod`, Helm 4 and Linux. Run `make check` for chart lint, rendering, formatting, dependency checks, vet, tests, static build and CLI smoke test. Run `go test -race ./cmd/... ./pkg/...` for race detection. `make image` builds and smoke-tests the scratch image with Docker.

The integration suite runs the extension under the Go race detector against disposable Kubernetes and etcd processes. Install a C compiler and enable cgo for this test. Run `make integration` again for each repetition because controller-runtime reserves controller names for the life of the process. It renders and installs the Helm resources, runs the manager as the chart service account, exercises reconciliation with restricted tenant credentials, and submits a TLS AdmissionReview. Gardenlet’s Worker component uses the example Shoot and CloudProfile to reconcile a hibernated pool. The suite checks class and OS Secret wiring and MCM scaling. A migration test uses separate seed namespaces, an in-memory garden store, and Gardener’s ShootState and Worker restore functions. It verifies a changed image mapping, both class revisions and target credential bindings. A separate node initialization check exercises the generated Shoot RBAC and the example tenant reader. It uses a Machine fixture and the EVPN NetworkLease CRD on the disposable API. The machine provider’s simulator test covers Central admission. Neither test requires a pre-existing cluster or local Docker.

```sh
go mod download
go install sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.4-0.20261123171039-055e78270477
KUBEBUILDER_ASSETS="$(setup-envtest use -p path 1.37.0)" make integration
```

GitHub Actions runs checks, integration and image jobs on pull requests and main. A `vX.Y.Z` tag publishes the validated image to GHCR and the chart under `charts/provider-ectobase` with version `X.Y.Z`. Tag each repository independently and set `mcmImage` to the matching machine provider. Publishing requires package write permission and an operator-approved release.
