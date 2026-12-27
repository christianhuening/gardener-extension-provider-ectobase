# Gardener provider contracts for Ectobase

A managed Shoot needs two things beyond a running VM for [node registration][node-registration]. The guest must receive [per-machine bootstrap data][os], and the [worker network][evpn] must reach DNS, the Shoot API and image registries. The acceptance test should cover a Ready worker, replacement and clean deletion.

This design targets [Gardener v1.156.1][gardener], machine-controller-manager (MCM) v0.63.1, Kubernetes libraries v0.37.4 and [Ectobase 759b039][ectobase-759b039] on Go 1.27.4. The [hcloud extension][hcloud-extension] and [hcloud machine provider][hcloud-machine-provider] examples use Gardener v1.155.2 and the same MCM version.

## Deployment and reconciliation

1. Register `Infrastructure`, `ControlPlane` and `Worker` for type `ectobase` in an [operator Extension][operator-extension] in the garden runtime. Pin the seed controllers’ OCI Helm chart by digest. The operator generates the virtual garden [registration and deployment][registration-and-deployment]. Gardener requests a ControllerInstallation per seed. Install matching [OS][os] and [CNI][cni] extensions separately.
2. Bind tenant-scoped central API credentials through a [CredentialsBinding][credentialsbinding]. Read the extension resource’s `spec.secretRef` and the [Cluster mirror][cluster-mirror] of Shoot, Seed and CloudProfile. Validate provider configuration during reconciliation even when using [garden admission][garden-admission]. Use the Gardener library for [operation handling][operation-handling], [heartbeat][heartbeat] and [health reporting][health-reporting].
3. For [Infrastructure][infrastructure], resolve or provision the tenant network, wait for readiness and return its identity and attachment class in `status.providerStatus` for Worker and ControlPlane. Report the actual `status.nodesCIDR` for dynamic allocation. Limit central API writes to [tenant resources][tenant-namespace-in-central]. Record ownership and leave runtime objects and status to Ectobase.
4. For [ControlPlane][controlplane], run the cloud controller manager (CCM) in the Shoot namespace on the seed. Supply Shoot API credentials and RBAC, read access to Ectobase and explicit network policy access. Use a [Shoot-scoped webhook][shoot-scoped-webhook] to inject the [provider sidecar and VPA policy][provider-sidecar-and-vpa-policy] into gardenlet’s MCM workload. The sidecar runs the [MCM provider server][mcm-provider-server] with the Ectobase driver.

## From worker pool to VM

Follow [Gardener’s Worker contract][gardeners-worker-contract] and [provider-local delegate][provider-local-delegate]. Generate a MachineDeployment per pool and zone, distributing pool bounds, surge and unavailability across zones. Preserve labels, taints, MCM settings and autoscaler annotations. Publish deployment names, bounds and update time in Worker status and wait for healthy deployments. Include the node-agent Secret name and changes to resolved immutable inputs in the [MachineClass hash][machineclass-hash].

Keep the seed’s MCM MachineClass distinct from the [Ectobase MachineClass][ectobase-machineclass], a cluster-wide VM size. Set the MCM class’s `provider`, `providerSpec`, `credentialsSecretRef` and a separate `secretRef` for `userData`. When supplied, [nodeTemplate][nodetemplate] needs CPU, GPU (including zero), memory, instance type, region and zone.

Map the selected image and architecture to an [OCI disk artifact][oci-disk-artifact] on a pool supporting `oci-disk`. Create a [Volume][volume] large enough for the virtual disk and use it as the [mandatory, immutable first disk][mandatory-immutable-first-disk] of the [Machine][machine]. Map zones to cell label selectors and attach a network in the same namespace. For private imports, [grant the volume provider access][ectobase-example] to the pull Secret via `volumeprovider.secretNamespaces`.

## What makes a worker join

- **Bootstrap.** Call [`worker.FetchUserData`][worker-fetchuserdata] for the pool. [MCM][mcm] substitutes the machine name and token in `Secret.data["userData"]`. Deliver only those resolved bytes to the guest. Keep them out of provider specs and logs. The [OS contract][os] requires systemd, containerd and ctr for node-init and the node agent.
- **Delivery gap.** The [central Machine spec][machine] has no user-data field and [computelet][computelet] leaves [ERI ignition][eri-ignition] empty. [Cloud Hypervisor][cloud-hypervisor] still attaches a NoCloud `cidata` disk with the Machine UID as hostname. A Secret alone cannot bootstrap the guest. Attach a private `config-2` Volume at creation. Use a UEFI image with virtio. Configure cloud-init to prefer ConfigDrive or use OpenStack Ignition. Verify that the guest selects this disk and kubelet registers with the driver’s NodeName. Restrict access to the bootstrap artifact and delete it after use.
- **Network.** [EVPN][source-filtering] supplies IPv4 DHCP and permits only the leased source address. Provide [routing and DNS][evpn] externally. Encapsulate cross-node pod traffic and budget for tunnel overhead using the [effective MTU][effective-mtu].
- **Node identity.** With [external kubelet mode][external-kubelet-mode], the CCM must initialize Nodes and clear the uninitialized taint. Use [InstancesV2][instancesv2] for existence, shutdown and metadata. Match MCM’s provider ID, instance type, region and zone. Resolve the internal address from a read-only [NetworkLease][networklease] matching Machine UID, interface and network. Load balancers and CSI require separate implementations.

## Lifecycle and acceptance

The [MCM driver][mcm-driver] has six methods.

- [GetMachineStatus runs before CreateMachine][getmachinestatus-runs-before-createmachine]. Report `NotFound` only for confirmed absence. Make retries idempotent and return a stable provider ID and NodeName.
- [InitializeMachine][initializemachine] can return MCM’s `Unimplemented`. [GetVolumeIDs][getvolumeids] should return an empty list for unrelated PVs.
- Scope `ListMachines` to owned VMs and map provider ID to MCM Machine name. [Orphan cleanup][orphan-cleanup] can call `DeleteMachine` without a seed Machine UID. Check Shoot and machine identity, then use Ectobase UID preconditions to protect same-name replacements.

During [seed migration][seed-migration], preserve external resources and restore from saved state. During normal deletion wait for VM release and explicitly remove owned disks, which [outlive Machines][outlive-machines]. [Force deletion][force-deletion] may leave orphans. Record them for cleanup.

1. Run [`ectoctl sim up`][simulator] to test repeated creates, interrupted deletes and foreign objects. Its simulated hosts cannot validate boot.
2. On [KVM-backed Ectobase][kvm-backed-environment] with external routing and a Gardener seed, create a one-worker Shoot. Check sidecar injection, guest bootstrap and a Ready Node with the expected provider ID and no uninitialized taint.
3. Scale to two nodes, test cross-node pod traffic, roll out a new image, hibernate, wake and delete. Verify that owned disks disappear and pre-existing networks survive.

[gardener]: https://github.com/gardener/gardener/blob/v1.156.1/go.mod
[node-registration]: https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/machine.go#L571-L598
[hcloud-extension]: https://github.com/opendefensecloud/gardener-extension-provider-hcloud/blob/34d154982f4b829954dca6a321651ba7872b6b0d/go.mod
[hcloud-machine-provider]: https://github.com/opendefensecloud/machine-controller-manager-provider-hcloud/blob/bcfca3dfc2e9685f0f0e0a56f24d16f9b1577894/go.mod
[ectobase-759b039]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/go.mod
[operator-extension]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/registration.md
[registration-and-deployment]: https://github.com/opendefensecloud/gardener-extension-provider-hcloud/blob/34d154982f4b829954dca6a321651ba7872b6b0d/example/controller-registration.yaml
[os]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/resources/operatingsystemconfig.md
[cni]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/resources/network.md
[credentialsbinding]: https://github.com/gardener/gardener/blob/v1.156.1/example/80-credentialsbinding.yaml
[cluster-mirror]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/cluster.md
[garden-admission]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/validation-guidelines-for-extensions.md
[operation-handling]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/reconcile-trigger.md
[heartbeat]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/heartbeat.md
[health-reporting]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/healthcheck-library.md
[infrastructure]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/resources/infrastructure.md
[tenant-namespace-in-central]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/docs/operate/rbac.md#what-a-tenant-may-have
[controlplane]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/resources/controlplane.md
[shoot-scoped-webhook]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/controlplane-webhooks.md
[provider-sidecar-and-vpa-policy]: https://github.com/opendefensecloud/gardener-extension-provider-hcloud/blob/34d154982f4b829954dca6a321651ba7872b6b0d/pkg/webhook/controlplane/ensurer.go#L65-L101
[mcm-provider-server]: https://github.com/opendefensecloud/machine-controller-manager-provider-hcloud/blob/bcfca3dfc2e9685f0f0e0a56f24d16f9b1577894/pkg/cmd/app.go
[gardeners-worker-contract]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/resources/worker.md
[provider-local-delegate]: https://github.com/gardener/gardener/blob/v1.156.1/pkg/provider-local/controller/worker/machines.go
[machineclass-hash]: https://github.com/gardener/gardener/blob/v1.156.1/extensions/pkg/controller/worker/machines.go#L93-L146
[ectobase-machineclass]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/api/compute/v1alpha1/machineclass_types.go
[nodetemplate]: https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/machine_util.go#L148-L174
[oci-disk-artifact]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/docs/providers/disk-artifact.md
[volume]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/api/storage/v1alpha1/volume_types.go
[mandatory-immutable-first-disk]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/api/compute/machine_validation.go
[machine]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/api/compute/v1alpha1/machine_types.go
[ectobase-example]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/docs/operate/first-machine.md#create-the-vm
[worker-fetchuserdata]: https://github.com/gardener/gardener/blob/v1.156.1/extensions/pkg/controller/worker/machines.go#L222-L244
[mcm]: https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/userdata.go
[computelet]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/pkg/computelet/requests.go#L273-L296
[eri-ignition]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/docs/reference/eri/machine-runtime.md#L366-L367
[cloud-hypervisor]: https://github.com/ectobase/ectobase-provider-cloud-hypervisor/blob/8eb41aee25de67a617dbed5c26c81fab134d3a78/docs/use.md
[evpn]: https://github.com/ectobase/ectobase-provider-evpn/blob/85ba538c0f3a2f1db4a224e02b4a7df6af928e6f/docs/how-it-works/limits.md
[source-filtering]: https://github.com/ectobase/ectobase-provider-evpn/blob/85ba538c0f3a2f1db4a224e02b4a7df6af928e6f/docs/use/index.md
[effective-mtu]: https://github.com/ectobase/ectobase-provider-evpn/blob/85ba538c0f3a2f1db4a224e02b4a7df6af928e6f/api/v1alpha1/network_types.go
[external-kubelet-mode]: https://github.com/gardener/gardener/blob/v1.156.1/pkg/provider-local/webhook/controlplane/ensurer.go#L73-L97
[instancesv2]: https://github.com/gardener/gardener/blob/v1.156.1/pkg/provider-local/cloud-provider/instances/instances.go
[networklease]: https://github.com/ectobase/ectobase-provider-evpn/blob/85ba538c0f3a2f1db4a224e02b4a7df6af928e6f/api/v1alpha1/networklease_types.go
[mcm-driver]: https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/driver/driver.go
[getmachinestatus-runs-before-createmachine]: https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/machine.go#L389-L528
[initializemachine]: https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/machine.go#L640-L662
[getvolumeids]: https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/drain/drain.go#L1011-L1020
[orphan-cleanup]: https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/machine_safety.go#L232-L305
[seed-migration]: https://github.com/gardener/gardener/blob/v1.156.1/docs/extensions/migration.md
[outlive-machines]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/docs/operate/cleanup.md#in-central
[force-deletion]: https://github.com/gardener/gardener/blob/v1.156.1/extensions/pkg/controller/infrastructure/actuator.go
[simulator]: https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/docs/providers/simulator.md
[kvm-backed-environment]: https://github.com/ectobase/ectobase-e2e/blob/1e063105ea5014253b22fbc50ef59642f7f186ba/docs/try/index.md#what-you-need
