# Gardener provider for Ectobase

This extension provisions workers for **hosted Gardener Shoots** on [Ectobase](https://github.com/ectobase/ectobase). It runs on a seed and installs the [machine provider](https://github.com/ectobase/machine-controller-manager-provider-ectobase) beside Gardener’s machine-controller-manager (MCM). Central owns VM scheduling and storage. The controllers have no cell or host privileges.

**Experimental.** The current target is Gardener v1.156.1, MCM v0.63.1, Ectobase [759b039](https://github.com/ectobase/ectobase/tree/759b039112afe90748dec180d66cbb2c706c6c1f) and EVPN [85ba538](https://github.com/ectobase/ectobase-provider-evpn/tree/85ba538c0f3a2f1db4a224e02b4a7df6af928e6f). The [first guest boot and live Shoot](https://github.com/ectobase/gardener-extension-provider-ectobase/issues/1) still need qualification. The example versions and registry paths illustrate a release. They do not imply that one has been published.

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
- Rolling updates, one explicitly typed root volume, OCI guest images and an external OS extension. Prefer immutable image digests. Native guest bootstrap is [tracked separately](https://github.com/ectobase/machine-controller-manager-provider-ectobase/issues/1).
- No self-hosted control planes, in-place OS updates, extra worker data volumes, per-worker encryption requests, provider-managed ingress, Service load balancers, CSI provisioner, DNSRecord or backup controllers. Use independent extensions where applicable.

## Development

Use the Go version from `go.mod`, Helm 4 and Linux. Run `make check` for chart lint, rendering, formatting, dependency checks, vet, tests, static build and CLI smoke test. The [release test](test/examples/release_test.go) packages the chart using the version in the Extension example and checks both default images against the example. Run `go test -race ./cmd/... ./pkg/...` for race detection. `make image` builds and smoke-tests the scratch image with Docker.

`make test`, `make check` and `go test ./...` run the fast suite, including the Helm
examples. Exporting `KUBEBUILDER_ASSETS` or `ECTOBASE_TEST_MCM` no longer starts a
control plane. Use `make integration` for the seed tests or `make pair` for a
worker rollout. These commands supply the fixtures and select the suite with
`-seed` or `-pair` on the integration test binary.

### Seed reconciliation

`make integration` runs the extension under the race detector against disposable Kubernetes and etcd processes. Use a C compiler and enable cgo. Start a new test process for each repetition because controller-runtime reserves controller names for the life of a process.

- The manager runs with Helm’s service account. The test checks a TLS AdmissionReview and reconciles the example Shoot and CloudProfile with a hibernated worker pool.
- The migration test uses separate seed namespaces, an in-memory garden store and Gardener’s ShootState and Worker restore functions. It verifies a changed image mapping, both class revisions and target credential bindings.
- The node initialization test uses the generated Shoot RBAC and the example tenant reader with a Machine and a synthetic EVPN NetworkLease.

```sh
go mod download
go install sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.4-0.20261123171039-055e78270477
KUBEBUILDER_ASSETS="$(setup-envtest use -p path 1.37.0)" make integration
```

### Worker rollout across both providers

Run `make pair` on Linux amd64 with Go, cgo, Helm, Bash, curl and sha256sum. The [test script](hack/test-pair.sh) downloads Kubernetes 1.37.0 tools and builds the Ectobase simulator, upstream MCM and Ectobase sidecar from pinned modules. It uses a temporary directory and removes it on exit. Allow space for the Go module and build caches. Neither integration command requires Docker or access to a cluster.

The test runs three seed APIs in succession, a separate Shoot API, Ectobase Central and a private TLS registry. Gardener’s Worker component requests an active pool. The extension reconciles the infrastructure and control plane, generates a MachineClass and binds separate OS and cloud Secrets. The test submits gardenlet’s MCM Deployment to the TLS webhook and uses the returned patch. The controller and sidecar run with the generated service accounts and arguments, substituting local kubeconfigs and loopback ports for their pod equivalents.

The [network test](test/integration/pair_network_test.go) registers EVPN as an external simulator plugin. The pinned Network reconciler and address allocator run under the EVPN provider’s own RBAC. A separate tenant exercises the opt-in managed Network permissions through gardenlet’s Infrastructure component. This checks an explicit MTU and node CIDR, then deletes that Network and verifies that EVPN releases its VNI.

The worker test uses a pre-existing Network with its own VNI. It follows one pool through seven steps.

1. Upstream MCM creates a MachineSet and Machine. The sidecar provisions the VM and two disks. Central delegates a network attachment. The EVPN provider allocates the lease and address claims. The test verifies the grant UID, Network UID, VNI, MTU, subnet, IP and MAC. The cloud-node controller initializes a synthetic Node with the external cloud taint using the read-only tenant role. The test marks the Node Ready and verifies token revocation and Worker success.
2. An image change in the CloudProfile triggers a rolling update. While both VMs run, each must hold its own IP and MAC. The replacement must keep its allocation through cleanup of the previous VM. The test checks the replacement VM’s root Volume reference, a fresh bootstrap token and cleanup of the previous Machine, Node, VM, disks, bootstrap manifest, class and OS Secret.
3. The test requests hibernation of the running pool. The Worker actuator must scale both the MachineDeployment and MCM to zero. The VM, Node, disks and bootstrap tag must disappear. The updated MachineClass, its OS Secret and the original network must survive.
4. Wake-up must create a new worker identity, Central VM and bootstrap token. The same initialization and revocation checks run again.
5. [Worker migration](test/integration/pair_migration_test.go) stops MCM, captures the actual Machines and MachineSets in a Gardener ShootState and shuts down the source seed. The next seed has a different image mapping. The test changes it again while the restored Machine awaits adoption. A watch verifies that the Machine reaches Running with the old provider ID before MCM creates the first replacement. The replacement must use the latest root image. The test checks cleanup of both superseded classes, the old worker resources and the bootstrap tokens.
6. A second move keeps that image mapping. The fresh seed and MCM processes must adopt the original provider ID under a different seed Machine UID. The Node, VM, disks and EVPN allocation must keep their identities. The registry must keep the original bootstrap tag and have no tag for the new Machine UID.
7. Deletion through the final seed’s Worker component must remove the original VM, disks and bootstrap tag, the Node and the restored Machine, class and OS Secret. The test verifies that each grant, lease and both address claims disappear. The existing tenant Network and VNI must survive.

The harness supplies the Shoot and CloudProfile state that gardenlet normally writes into the seed Cluster resource. It applies the rendered ManagedResources, stops the two local MCM processes after observing zero desired replicas and restores the Deployment to one replica on wake. Each target seed gets fresh tenant credentials and starts new MCM processes from the live Deployment after the extension scales it from zero to one. Each target controller runs in its own copy of the race-enabled test binary because controller-runtime reserves names for the life of a process. Only the test’s Helm service account connection and controller settings travel over a private pipe.

The Shoot API remains running. The garden-side state store is in memory. The test covers the Worker part of a migration. It does not move the Shoot API server or restore etcd from backup. There is no pod scheduler or kubelet in this test. The host plugin is simulated. The network runtime uses in-memory gRPC, with no BGP speaker or changes to host networking.

The simulator does not boot the OS or run an EVPN data plane. The [companion simulator test](https://github.com/ectobase/machine-controller-manager-provider-ectobase/blob/d5e3ad2daa4ad32189fd11353d99f80c4e255a885f6ac96a5f50b0a03c7daffa/pkg/driver/sidecar_test.go) reads the actual config drive. Follow the [live qualification checklist](docs/operations.md#acceptance-and-recovery) for guest boot and reachability.

To reuse test assets, set `ECTOBASE_SIM_BINARY` to an absolute path to the matching `ectoctl-sim` and `ECTOBASE_SIM_KUBERNETES_BINARIES` to a directory with `kube-apiserver`, `kube-controller-manager` and `etcd`. For long Unix socket paths, set `ECTOBASE_TEST_DIR` to a short, unused directory path. The test refuses to reuse an existing directory.

### Pipelines

GitHub Actions runs the checks, seed integration, provider pair and image jobs on pull requests and main. A `vX.Y.Z` tag publishes the validated image to GHCR and the chart under `charts/provider-ectobase` with version `X.Y.Z`. Tag each repository independently and set `mcmImage` to the matching machine provider. Publishing requires package write permission and an operator-approved release.
