// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"encoding/json"
	"flag"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	gardenworker "github.com/gardener/gardener/pkg/component/extensions/worker"
	kubeutils "github.com/gardener/gardener/pkg/utils/kubernetes"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	tokenapi "k8s.io/cluster-bootstrap/token/api"
	tokenutil "k8s.io/cluster-bootstrap/token/util"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ectobase/gardener-extension-provider-ectobase/pkg/apis"
	"github.com/ectobase/gardener-extension-provider-ectobase/pkg/credentials"
	"github.com/ectobase/gardener-extension-provider-ectobase/pkg/manager"
	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

var pairTest = flag.Bool("pair", false, "run the worker rollout across both providers (make pair)")

// TestProviderPair exercises the handoff from the Gardener worker delegate to
// the pinned sidecar across seed, Shoot and Central APIs. No real guest runs in the simulator.
func TestProviderPair(t *testing.T) {
	if !*pairTest {
		t.Skip("use make pair")
	}
	if os.Getenv("ECTOBASE_TEST_MCM") == "" {
		t.Fatal("make pair requires ECTOBASE_TEST_MCM")
	}
	// Bound all rollout waits together, leaving five minutes of the Go
	// test timeout for stopping the simulator and the disposable Kubernetes APIs.
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Minute)
	defer cancel()
	central := startCentral(ctx, t)
	target, targetConfig := startShoot(t)
	var saved migration
	// The source seed and all of its controllers must stop before restore.
	if !t.Run("source", func(t *testing.T) {
		seed, seedConfig := startSeed(t, false)
		_, port, hook := startExtension(t, seed, seedConfig, manager.Options.Run)
		central.checkManagedNetwork(ctx, t, seed)
		component, source, infra := prepareWorker(ctx, t, seed, central)
		installMCM(t, seed, port, hook, 1)
		installShootMCM(t, seed, target)
		pool := workerPool{
			seed: seed, target: target, central: central, component: component,
			sourceOSConfig: source, credentials: infra.Spec.SecretRef,
			registerNode: prepareNodes(t, seed, target, targetConfig, central, infra),
		}
		stop := startMCM(t, seed, seedConfig, targetConfig)
		t.Log("Started upstream MCM and the Ectobase sidecar with the TLS webhook patch")
		initial := pool.waitReady(ctx, t, nil)
		updated := pool.rollImage(ctx, t, initial)

		// Exercise scale-down from a live MachineSet. The normal Worker deletion
		// path alone would not detect failed MCM operations during hibernation.
		pool.hibernate(ctx, t, updated)
		stop()
		pool.checkReleased(ctx, t, updated)
		t.Log("Worker hibernated, MCM stopped and disks released")

		pool.setHibernation(ctx, t, false)
		stopResumed := startMCM(t, seed, seedConfig, targetConfig)
		resumed := pool.waitReady(ctx, t, nil)
		resumed.checkReplacement(t, updated)
		resumed.checkReplacement(t, initial)
		if updated.class.UID != resumed.class.UID || updated.classOSSecret.UID != resumed.classOSSecret.UID {
			t.Fatal("wake-up replaced the retained MachineClass or OS data")
		}
		t.Log("Worker resumed with a new identity and the updated class")

		stopResumed()
		saved = pool.migrate(ctx, t, resumed)
	}) {
		return
	}
	if !t.Run("restore-and-roll", func(t *testing.T) {
		if saved.state == nil {
			t.Skip("run the source subtest to capture the snapshot")
		}
		saved = saved.restoreAndRoll(ctx, t, central, target, targetConfig)
	}) {
		return
	}
	t.Run("restore", func(t *testing.T) {
		if saved.state == nil {
			t.Skip("run all subtests to restore the snapshot")
		}
		saved.restore(ctx, t, central, target, targetConfig)
	})
}

type workerPool struct {
	seed, target   client.Client
	central        tenant
	component      gardenworker.Interface
	sourceOSConfig *core.Secret
	credentials    core.SecretReference
	registerNode   func(*compute.Machine) registeredNode
}

type activeWorker struct {
	registeredNode
	worker         *machine.Machine
	vm             *compute.Machine
	class          *machine.MachineClass
	classOSSecret  *core.Secret
	bootstrapToken string
	bootstrapUID   types.UID
}

func (p workerPool) waitReady(ctx context.Context, t *testing.T, previous *activeWorker) activeWorker {
	t.Helper()
	seed, target, central := p.seed, p.target, p.central
	// The parent controller creates a Machine from the MachineDeployment
	// generated by the extension. The provider has to fetch the resulting
	// MachineClass and both Secret references itself.
	vm := &compute.Machine{}
	worker := &machine.Machine{}
	err := wait.PollUntilContextTimeout(ctx, time.Second, 90*time.Second, true, func(ctx context.Context) (bool, error) {
		machines := &machine.MachineList{}
		if err := seed.List(ctx, machines, client.InNamespace(shootNS)); err != nil {
			return false, err
		}
		// During a surge rollout both the previous and replacement Machines exist.
		machines.Items = slices.DeleteFunc(machines.Items, func(m machine.Machine) bool { return previous != nil && m.UID == previous.worker.UID })
		if len(machines.Items) != 1 {
			return false, nil
		}
		worker = &machines.Items[0]
		tenantKey := client.ObjectKey{Namespace: central.network.Namespace, Name: worker.Name}
		if err := central.api.Get(ctx, tenantKey, vm); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		return worker.Spec.ProviderID != "" && vm.Status.State == compute.MachineStateRunning, nil
	})
	if err != nil {
		t.Fatalf("sidecar did not launch the VM: %v (phase %q, VM %q)", err, worker.Status.CurrentStatus.Phase, vm.Status.State)
	}
	if previous != nil {
		// The old Machine is still healthy. It must not satisfy the rollout
		// while the replacement has no Node.
		prior := &machine.Machine{}
		must(t, seed.Get(ctx, client.ObjectKeyFromObject(previous.worker), prior))
		if prior.UID != previous.worker.UID || prior.Spec.ProviderID != previous.worker.Spec.ProviderID || prior.Status.CurrentStatus.Phase != machine.MachineRunning || prior.DeletionTimestamp != nil {
			t.Fatal("replacement launched before the original Machine was Running")
		}
		resource, err := p.component.Get(ctx)
		must(t, err)
		if op := resource.Status.LastOperation; op == nil || op.State != garden.LastOperationStateProcessing {
			t.Fatal("expected rollout in progress until the replacement node is Ready")
		}
	}
	key := client.ObjectKeyFromObject(worker)
	if owner := metav1.GetControllerOf(worker); owner == nil || owner.Kind != "MachineSet" {
		t.Fatal("missing MachineSet ownership")
	}
	if worker.Spec.ProviderID != provider.ID(vm.Namespace, worker.Name, string(worker.UID)) || worker.Labels[machine.NodeLabelKey] != vm.Name || len(vm.Spec.Volumes) != 2 {
		t.Fatal("incorrect provider ID, node binding or disk count")
	}
	if vm.Spec.EvictionStrategy != "" {
		t.Fatal("worker creation changed the default eviction strategy without a replacement controller")
	}
	t.Logf("Central is running %s with two volumes", vm.Name)
	central.checkBootstrap(t, string(worker.UID), http.StatusOK)
	tokens := &core.SecretList{}
	must(t, target.List(ctx, tokens, client.InNamespace(metav1.NamespaceSystem)))
	if len(tokens.Items) != 1 || tokens.Items[0].Type != tokenapi.SecretTypeBootstrapToken {
		t.Fatal("expected one bootstrap token on the Shoot")
	}
	issued := &tokens.Items[0]
	tokenKey := client.ObjectKeyFromObject(issued)
	// A fresh Secret UID alone does not guarantee fresh credentials.
	// Compare only in memory and never include the token in test output.
	token := tokenutil.TokenFromIDAndSecret(string(issued.Data[tokenapi.BootstrapTokenIDKey]), string(issued.Data[tokenapi.BootstrapTokenSecretKey]))
	if !tokenutil.IsValidBootstrapToken(token) {
		t.Fatal("missing or malformed bootstrap token")
	}
	class, data := checkClass(t, seed, worker.Spec.Class.Name, p.sourceOSConfig, p.credentials)
	registration := p.registerNode(vm)
	central.checkAllocation(ctx, t, vm, registration.lease)
	if previous != nil {
		central.checkRetainedAllocation(ctx, t, *previous)
		if previous.lease.Spec.IP == registration.lease.Spec.IP || previous.lease.Spec.MAC == registration.lease.Spec.MAC {
			t.Fatal("expected distinct addresses throughout the surge")
		}
	}
	node := registration.node
	template := class.NodeTemplate
	if template == nil || template.Region != "lab" || template.Zone != "lab-a" ||
		vm.Labels[provider.RegionLabel] != template.Region || vm.Labels[provider.ZoneLabel] != template.Zone ||
		node.Labels[core.LabelTopologyRegion] != template.Region || node.Labels[core.LabelTopologyZone] != template.Zone {
		t.Fatal("MachineClass, Central VM and Node must agree on lab/lab-a placement")
	}
	if node.Spec.ProviderID != worker.Spec.ProviderID {
		t.Fatalf("cloud-node ID %q differs from MCM %q", node.Spec.ProviderID, worker.Spec.ProviderID)
	}
	// Only a guest would set NodeReady. Let the sidecar observe the change.
	must(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := target.Get(ctx, client.ObjectKeyFromObject(node), node); err != nil {
			return err
		}
		node.Status.Conditions = []core.NodeCondition{{Type: core.NodeReady, Status: core.ConditionTrue, LastHeartbeatTime: metav1.Now(), LastTransitionTime: metav1.Now()}}
		return target.Status().Update(ctx, node)
	}))
	err = wait.PollUntilContextTimeout(ctx, time.Second, time.Minute, true, func(ctx context.Context) (bool, error) {
		if err := seed.Get(ctx, key, worker); err != nil {
			return false, err
		}
		if err := target.Get(ctx, client.ObjectKeyFromObject(node), node); err != nil {
			return false, err
		}
		tokenErr := target.Get(ctx, tokenKey, &core.Secret{})
		return worker.Status.CurrentStatus.Phase == machine.MachineRunning && node.Labels["node.gardener.cloud/machine-name"] == worker.Name &&
			apierrors.IsNotFound(tokenErr), client.IgnoreNotFound(tokenErr)
	})
	if err != nil {
		t.Fatalf("expected Running, Node binding and token revocation: %v (phase %q)", err, worker.Status.CurrentStatus.Phase)
	}

	must(t, p.component.Wait(ctx))
	t.Log("Worker ready with matching Node identity and revoked token")
	return activeWorker{worker: worker, vm: vm, class: class, classOSSecret: data, registeredNode: registration, bootstrapToken: token, bootstrapUID: worker.UID}
}

func (w activeWorker) checkReplacement(t *testing.T, previous activeWorker) {
	t.Helper()
	if w.worker.Spec.ProviderID == previous.worker.Spec.ProviderID || w.vm.UID == previous.vm.UID || w.bootstrapToken == previous.bootstrapToken {
		t.Fatal("expected a fresh worker identity, Central VM and bootstrap token")
	}
}

func (p workerPool) checkClassRemoved(ctx context.Context, t *testing.T, class *machine.MachineClass, osData *core.Secret) {
	t.Helper()
	// Gardener requests deletion. MCM may still be releasing finalizers.
	classKey, secretKey := client.ObjectKeyFromObject(class), client.ObjectKeyFromObject(osData)
	err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := p.seed.Get(ctx, classKey, &machine.MachineClass{}); !apierrors.IsNotFound(err) {
			return false, err
		}
		err := p.seed.Get(ctx, secretKey, &core.Secret{})
		return apierrors.IsNotFound(err), client.IgnoreNotFound(err)
	})
	if err != nil {
		t.Fatalf("waiting for removal of MachineClass %s and Secret %s: %v", classKey, secretKey, err)
	}
}

// The rollout must preserve the deployment, leave a single owned set for
// the desired class and prune the previous set even if it finishes quickly.
func (p workerPool) singleSetOwner(ctx context.Context, t *testing.T, w *machine.Machine) types.UID {
	t.Helper()
	sets := &machine.MachineSetList{}
	err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := p.seed.List(ctx, sets, client.InNamespace(shootNS)); err != nil {
			return false, err
		}
		return len(sets.Items) == 1, nil
	})
	if err != nil {
		t.Fatalf("expected one MachineSet, found %d: %v", len(sets.Items), err)
	}
	set := &sets.Items[0]
	owner := metav1.GetControllerOf(set)
	if owner == nil || owner.Kind != "MachineDeployment" || !metav1.IsControlledBy(w, set) || set.Spec.Template.Spec.Class.Name != w.Spec.Class.Name {
		t.Fatal("unexpected MachineSet ownership or class")
	}
	return owner.UID
}

func (p workerPool) rollImage(ctx context.Context, t *testing.T, previous activeWorker) activeWorker {
	t.Helper()
	deployment := p.singleSetOwner(ctx, t, previous.worker)
	cluster := &ext.Cluster{}
	must(t, p.seed.Get(ctx, client.ObjectKey{Name: shootNS}, cluster))
	profile := &garden.CloudProfile{}
	must(t, json.Unmarshal(cluster.Spec.CloudProfile.Raw, profile))
	const updated = "registry.example.org/images/worker:updated"
	setWorkerImage(t, profile, updated)
	var err error
	cluster.Spec.CloudProfile.Raw, err = json.Marshal(profile)
	must(t, err)
	must(t, p.seed.Update(ctx, cluster))
	must(t, p.component.Deploy(ctx))

	return p.waitRollout(ctx, t, previous, updated, deployment)
}

func setWorkerImage(t *testing.T, profile *garden.CloudProfile, reference string) {
	t.Helper()
	var cfg apis.CloudProfileConfig
	must(t, apis.Decode(profile.Spec.ProviderConfig, "CloudProfileConfig", &cfg))
	cfg.Images[0].Reference = reference
	var err error
	profile.Spec.ProviderConfig, err = apis.Encode(cfg)
	must(t, err)
}

func (p workerPool) waitRollout(ctx context.Context, t *testing.T, previous activeWorker, updated string, deployment types.UID) activeWorker {
	t.Helper()
	next := p.waitReady(ctx, t, &previous)
	next.checkReplacement(t, previous)
	if p.singleSetOwner(ctx, t, next.worker) != deployment || next.class.UID == previous.class.UID || next.classOSSecret.UID == previous.classOSSecret.UID {
		t.Fatal("expected a new class and OS Secret on the original deployment")
	}
	root := &storage.Volume{}
	must(t, p.central.api.Get(ctx, client.ObjectKey{Namespace: next.vm.Namespace, Name: next.vm.Spec.Volumes[0].VolumeRef.Name}, root))
	if root.Spec.Source == nil || root.Spec.Source.Image == nil || root.Spec.Source.Image.Reference != updated {
		t.Fatal("Central did not provision the updated root image")
	}
	p.checkReleased(ctx, t, previous)
	p.central.checkRetainedAllocation(ctx, t, next)
	p.checkClassRemoved(ctx, t, previous.class, previous.classOSSecret)
	t.Log("Updated the root image and removed the superseded worker, class and OS data")
	return next
}

func (p workerPool) setHibernation(ctx context.Context, t *testing.T, enabled bool) {
	t.Helper()
	cluster := &ext.Cluster{}
	must(t, p.seed.Get(ctx, client.ObjectKey{Name: shootNS}, cluster))
	shoot := &garden.Shoot{}
	must(t, json.Unmarshal(cluster.Spec.Shoot.Raw, shoot))
	shoot.Spec.Hibernation = &garden.Hibernation{Enabled: &enabled}
	raw, err := json.Marshal(shoot)
	must(t, err)
	cluster.Spec.Shoot.Raw = raw
	must(t, p.seed.Update(ctx, cluster))
	if !enabled {
		// Gardenlet restores the desired replica on wake. The actuator
		// itself is responsible for scaling to zero on hibernation.
		must(t, kubeutils.ScaleDeployment(ctx, p.seed, mcmKey(), 1))
	}
	must(t, p.component.Deploy(ctx))
}

func (p workerPool) hibernate(ctx context.Context, t *testing.T, first activeWorker) {
	t.Helper()
	p.setHibernation(ctx, t, true)
	// The Cluster changed but Worker.Spec did not. The previous success can
	// briefly still look current while the operation annotation is removed.
	// Observe the new request reaching the MachineDeployment before Wait.
	deployments := &machine.MachineDeploymentList{}
	err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, time.Minute, true, func(ctx context.Context) (bool, error) {
		if err := p.seed.List(ctx, deployments, client.InNamespace(shootNS)); err != nil {
			return false, err
		}
		return len(deployments.Items) == 1 && deployments.Items[0].Spec.Replicas == 0, nil
	})
	if err != nil {
		t.Fatalf("expected the active pool to scale to zero: %v", err)
	}
	must(t, p.component.Wait(ctx))
	mcmDeployment(t, p.seed, 0)
	class, data := checkClass(t, p.seed, deployments.Items[0].Spec.Template.Spec.Class.Name, p.sourceOSConfig, p.credentials)
	if class.UID != first.class.UID || data.UID != first.classOSSecret.UID || class.DeletionTimestamp != nil || data.DeletionTimestamp != nil {
		t.Fatal("hibernation must retain the original MachineClass and OS data")
	}
}

func requireAbsent(ctx context.Context, t *testing.T, c client.Client, k client.ObjectKey, obj client.Object) {
	t.Helper()
	if err := c.Get(ctx, k, obj); !apierrors.IsNotFound(err) {
		t.Fatalf("expected removal of %T %s: %v", obj, k, err)
	}
}

func (p workerPool) checkReleased(ctx context.Context, t *testing.T, w activeWorker) {
	t.Helper()
	requireAbsent(ctx, t, p.seed, client.ObjectKeyFromObject(w.worker), &machine.Machine{})
	requireAbsent(ctx, t, p.target, client.ObjectKeyFromObject(w.node), &core.Node{})
	requireAbsent(ctx, t, p.central.api, client.ObjectKeyFromObject(w.vm), &compute.Machine{})
	for _, disk := range w.vm.Spec.Volumes {
		requireAbsent(ctx, t, p.central.api, client.ObjectKey{Namespace: w.vm.Namespace, Name: disk.VolumeRef.Name}, &storage.Volume{})
	}
	p.central.checkBootstrap(t, string(w.bootstrapUID), http.StatusNotFound)
	p.central.checkAllocationReleased(ctx, t, w.lease)
	retained := p.central.network.DeepCopy()
	must(t, p.central.api.Get(ctx, client.ObjectKeyFromObject(retained), retained))
	if retained.UID != p.central.network.UID || !provider.NetworkReady(retained) || retained.Status.VNI != p.central.network.Status.VNI || retained.Status.MTU != p.central.network.Status.MTU {
		t.Fatal("tenant Network, VNI or MTU changed during cleanup")
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

const bootstrapTemplate = "#cloud-config\nhostname: <<MACHINE_NAME>>\n# token=<<BOOTSTRAP_TOKEN>>\n"

func prepareWorker(ctx context.Context, t *testing.T, seed client.Client, central tenant) (gardenworker.Interface, *core.Secret, *ext.Infrastructure) {
	t.Helper()
	must(t, seed.Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: shootNS}}))
	must(t, seed.Create(ctx, central.secret))
	var err error
	// Map only the site-specific names in the examples to the simulator.
	shoot, profile := exampleCluster(t)
	shoot.Spec.Hibernation = nil
	shoot.Spec.Provider.Workers[0].Volume.Type = new(sim.VolumeClass)
	profile.Spec.VolumeTypes[0].Name = sim.VolumeClass
	var placement apis.CloudProfileConfig
	must(t, apis.Decode(profile.Spec.ProviderConfig, "CloudProfileConfig", &placement))
	placement.Zones[0].CellSelector = map[string]string{"cell": central.cell}
	profile.Spec.ProviderConfig, err = apis.Encode(placement)
	must(t, err)
	must(t, seed.Create(ctx, clusterResource(t, shoot, profile)))
	i := reconcileControlPlane(t, seed, shoot, central.network)
	var status apis.InfrastructureStatus
	must(t, apis.Decode(i.Status.ProviderStatus, "InfrastructureStatus", &status))
	if status.NetworkUID != string(central.network.UID) || status.NetworkClass != "evpn" || status.MTU != central.network.Status.MTU {
		t.Fatal("unexpected Central Network identity or MTU")
	}
	component, source := newWorker(t, seed, shoot, profile, i, []byte(bootstrapTemplate))
	must(t, component.Deploy(ctx))
	return component, source, i
}

func prepareNodes(t *testing.T, seed, target client.Client, targetConfig *rest.Config, central tenant, infra *ext.Infrastructure) func(*compute.Machine) registeredNode {
	t.Helper()
	ctx := t.Context()
	applyManagedResource(t, seed, seed, "extension-controlplane-seed")
	applyManagedResource(t, seed, target, "extension-controlplane-shoot")
	const name = "cloud-controller-manager"
	must(t, target.Create(ctx, &core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceSystem}}))
	return nodeRegistration(t, seed, target, targetConfig, central, infra)
}

func nodeRegistration(t *testing.T, seed, target client.Client, targetConfig *rest.Config, central tenant, infra *ext.Infrastructure) func(*compute.Machine) registeredNode {
	t.Helper()
	ctx := t.Context()
	const name = "cloud-controller-manager"
	shoot, err := kubernetes.NewForConfig(accountConfig(t, targetConfig, metav1.NamespaceSystem, name))
	must(t, err)
	// Use only the keys projected by the actual seed Deployment.
	dep := &apps.Deployment{}
	must(t, seed.Get(ctx, client.ObjectKey{Namespace: shootNS, Name: name}, dep))
	volumes := dep.Spec.Template.Spec.Volumes
	idx := slices.IndexFunc(volumes, func(v core.Volume) bool { return v.Name == "central" })
	if idx < 0 || volumes[idx].Projected == nil {
		t.Fatal("missing Central projection")
	}
	dir := t.TempDir()
	for _, source := range volumes[idx].Projected.Sources {
		if source.Secret == nil || source.Secret.Name != central.secret.Name || len(source.Secret.Items) == 0 {
			t.Fatal("unexpected Central credential source")
		}
		for _, item := range source.Secret.Items {
			switch item.Key {
			case "endpoint", "namespace", "caBundle", "nodeToken":
			default:
				t.Fatalf("unexpected key %q projected into the node controller", item.Key)
			}
			if !filepath.IsLocal(item.Path) {
				t.Fatal("invalid Secret projection path")
			}
			must(t, os.WriteFile(filepath.Join(dir, item.Path), central.secret.Data[item.Key], 0600))
		}
	}
	cfg, err := credentials.NodeConfig(dir, central.network.Namespace)
	must(t, err)
	reader, err := manager.CentralClient(cfg)
	must(t, err)
	return func(vm *compute.Machine) registeredNode {
		return initializeNode(t, target, shoot, reader, central.network, vm, infra)
	}
}
