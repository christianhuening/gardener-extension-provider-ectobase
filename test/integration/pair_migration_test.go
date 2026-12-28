// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"testing"
	"time"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
	garden "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	ext "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	gardenclient "github.com/gardener/gardener/pkg/client/kubernetes"
	"github.com/gardener/gardener/pkg/utils/gardener/shootstate"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type migration struct {
	shoot    *garden.Shoot
	profile  *garden.CloudProfile
	state    *garden.ShootState
	original activeWorker
	disks    map[client.ObjectKey]types.UID
}

// MCM has stopped. Capture the gardenlet inputs before the source seed shuts down.
func (p workerPool) migrate(ctx context.Context, t *testing.T, w activeWorker) migration {
	t.Helper()
	cluster := &ext.Cluster{}
	must(t, p.seed.Get(ctx, client.ObjectKey{Name: shootNS}, cluster))
	m := migration{
		shoot: &garden.Shoot{}, profile: &garden.CloudProfile{}, state: &garden.ShootState{},
		original: w, disks: map[client.ObjectKey]types.UID{},
	}
	must(t, json.Unmarshal(cluster.Spec.Shoot.Raw, m.shoot))
	must(t, json.Unmarshal(cluster.Spec.CloudProfile.Raw, m.profile))
	for _, v := range w.vm.Spec.Volumes {
		key := client.ObjectKey{Name: v.VolumeRef.Name, Namespace: w.vm.Namespace}
		disk := &storage.Volume{}
		must(t, p.central.api.Get(ctx, key, disk))
		m.disks[key] = disk.UID
	}
	if len(m.disks) != 2 {
		t.Fatal("expected distinct root and bootstrap disks")
	}
	must(t, p.component.Migrate(ctx))
	must(t, p.component.WaitMigrate(ctx))
	store := fake.NewClientBuilder().WithScheme(gardenclient.GardenScheme).Build()
	must(t, shootstate.Deploy(ctx, clock.RealClock{}, store, p.seed, m.shoot, shootNS, true))
	must(t, store.Get(ctx, client.ObjectKeyFromObject(m.shoot), m.state))
	t.Log("Captured the running worker in ShootState")
	return m
}

// Each target uses a fresh seed API, extension and pair of MCM processes.
func (m migration) startTarget(ctx context.Context, t *testing.T, c tenant, shootAPI client.Client, shootConfig *rest.Config) (workerPool, activeWorker, func()) {
	t.Helper()
	seed, config := startSeed(t, false)
	_, port, hook := startExtension(t, seed, config, runTargetExtension(t.TempDir()))
	must(t, seed.Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: shootNS}}))
	c.secret = c.freshCredentials(ctx, t)
	must(t, seed.Create(ctx, c.secret))
	m.shoot.Status.LastOperation = &garden.LastOperation{Type: garden.LastOperationTypeRestore, State: garden.LastOperationStateProcessing}
	must(t, seed.Create(ctx, clusterResource(t, m.shoot, m.profile)))
	infra := reconcileControlPlane(t, seed, m.shoot, c.network)
	// The original Shoot and its RBAC survive the move. Prepare the new seed only.
	applyManagedResource(t, seed, seed, "extension-controlplane-seed")
	installMCM(t, seed, port, hook, 0)
	component, source := newWorker(t, seed, m.shoot, m.profile, infra, []byte(bootstrapTemplate))
	pool := workerPool{seed: seed, target: shootAPI, central: c, component: component, sourceOSConfig: source, credentials: infra.Spec.SecretRef}
	must(t, component.Restore(ctx, m.state))
	waitForMCM(ctx, t, seed)
	restored := m.restoredMachine(ctx, t, seed)
	class, osData := checkClass(t, seed, restored.Spec.Class.Name, source, infra.Spec.SecretRef)
	if class.UID == m.original.class.UID || osData.UID == m.original.classOSSecret.UID {
		t.Fatal("expected a fresh class and OS Secret on the target seed")
	}

	m.checkResources(ctx, t, pool)
	prior := m.original
	prior.worker, prior.class, prior.classOSSecret = restored, class, osData
	pool.registerNode = nodeRegistration(t, seed, shootAPI, shootConfig, c, infra)
	return pool, prior, startMCM(t, seed, config, shootConfig)
}

func (m migration) restoreAndRoll(ctx context.Context, t *testing.T, c tenant, shootAPI client.Client, shootConfig *rest.Config) migration {
	t.Helper()
	const updated = "registry.example.org/images/worker:after-move"
	setWorkerImage(t, m.profile, updated)
	pool, prior, stop := m.startTarget(ctx, t, c, shootAPI, shootConfig)
	deps := &machine.MachineDeploymentList{}
	must(t, pool.seed.List(ctx, deps, client.InNamespace(shootNS)))
	if len(deps.Items) != 1 {
		t.Fatalf("expected one restored deployment, got %d", len(deps.Items))
	}
	next := pool.waitRollout(ctx, t, prior, updated, deps.Items[0].UID)
	c.checkBootstrap(t, string(prior.worker.UID), http.StatusNotFound)
	checkNoTokens(ctx, t, shootAPI)
	stop()
	t.Log("Adopted the original worker before replacing it with the target image")
	return pool.migrate(ctx, t, next)
}

func (m migration) restore(ctx context.Context, t *testing.T, c tenant, shootAPI client.Client, shootConfig *rest.Config) {
	t.Helper()
	pool, prior, _ := m.startTarget(ctx, t, c, shootAPI, shootConfig)
	must(t, pool.component.Wait(ctx))
	m.checkAdoption(ctx, t, pool, prior.worker.UID)
	checkNoTokens(ctx, t, shootAPI)
	t.Log("Target MCM adopted the original VM, Node, disks and EVPN allocation")
	must(t, pool.component.Destroy(ctx))
	must(t, pool.component.WaitCleanup(ctx))
	pool.checkReleased(ctx, t, prior)
	pool.checkClassRemoved(ctx, t, prior.class, prior.classOSSecret)
	c.checkBootstrap(t, string(prior.worker.UID), http.StatusNotFound)
	checkNoTokens(ctx, t, shootAPI)
	t.Log("Deleted the migrated worker and its original bootstrap manifest from the final seed")
}

func checkNoTokens(ctx context.Context, t *testing.T, shootAPI client.Client) {
	t.Helper()
	tokens := &core.SecretList{}
	must(t, shootAPI.List(ctx, tokens, client.InNamespace(metav1.NamespaceSystem)))
	if len(tokens.Items) != 0 {
		t.Fatal("unexpected Secret in the disposable Shoot after adoption or cleanup")
	}
}

func waitForMCM(ctx context.Context, t *testing.T, seed client.Client) {
	t.Helper()
	err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, time.Minute, true, func(ctx context.Context) (bool, error) {
		dep := &apps.Deployment{}
		if err := seed.Get(ctx, mcmKey(), dep); err != nil {
			return false, err
		}
		return dep.Spec.Replicas != nil && *dep.Spec.Replicas == 1, nil
	})
	if err != nil {
		t.Fatalf("expected restore to scale MCM to one replica: %v", err)
	}
}

func (m migration) restoredMachine(ctx context.Context, t *testing.T, seed client.Client) *machine.Machine {
	t.Helper()
	before := m.original.worker
	live := &machine.Machine{}
	must(t, seed.Get(ctx, client.ObjectKeyFromObject(before), live))
	if live.UID == before.UID || live.Spec.ProviderID != before.Spec.ProviderID || live.Spec.Class.Name != before.Spec.Class.Name || live.DeletionTimestamp != nil {
		t.Fatal("expected a new seed Machine with the original provider ID and class")
	}
	return live
}

func (m migration) checkAdoption(ctx context.Context, t *testing.T, p workerPool, restoredUID types.UID) {
	t.Helper()
	worker, err := p.component.Get(ctx)
	must(t, err)
	if worker.Status.State != nil || len(worker.Status.MachineDeployments) != 1 {
		t.Fatal("expected Gardener to clear the restored state after one deployment became healthy")
	}
	live := m.restoredMachine(ctx, t, p.seed)
	if live.UID != restoredUID {
		t.Fatal("MCM replaced the restored Machine")
	}
	machines := &machine.MachineList{}
	must(t, p.seed.List(ctx, machines, client.InNamespace(shootNS)))
	if len(machines.Items) != 1 || live.Status.CurrentStatus.Phase != machine.MachineRunning {
		t.Fatalf("expected one running Machine, got %d with restored phase %s", len(machines.Items), live.Status.CurrentStatus.Phase)
	}
	deployment := &machine.MachineDeployment{}
	must(t, p.seed.Get(ctx, client.ObjectKey{Namespace: shootNS, Name: worker.Status.MachineDeployments[0].Name}, deployment))
	if p.singleSetOwner(ctx, t, live) != deployment.UID {
		t.Fatal("MachineSet does not belong to the restored deployment")
	}
	p.central.checkBootstrap(t, string(live.UID), http.StatusNotFound)
	m.checkResources(ctx, t, p)
}

func (m migration) checkResources(ctx context.Context, t *testing.T, p workerPool) {
	t.Helper()
	vm := &compute.Machine{}
	must(t, p.central.api.Get(ctx, client.ObjectKeyFromObject(m.original.vm), vm))
	if vm.UID != m.original.vm.UID || vm.Status.State != compute.MachineStateRunning || vm.DeletionTimestamp != nil || !slices.Equal(vm.Spec.Volumes, m.original.vm.Spec.Volumes) {
		t.Fatal("lost original VM")
	}
	node := &core.Node{}
	must(t, p.target.Get(ctx, client.ObjectKeyFromObject(m.original.node), node))
	ready := slices.ContainsFunc(node.Status.Conditions, func(condition core.NodeCondition) bool {
		return condition.Type == core.NodeReady && condition.Status == core.ConditionTrue
	})
	if node.UID != m.original.node.UID || node.Spec.ProviderID != m.original.worker.Spec.ProviderID || node.DeletionTimestamp != nil || !ready {
		t.Fatal("lost original Node")
	}
	for key, id := range m.disks {
		disk := &storage.Volume{}
		must(t, p.central.api.Get(ctx, key, disk))
		if disk.UID != id || disk.DeletionTimestamp != nil {
			t.Fatalf("lost original disk %s", key)
		}
	}
	p.central.checkBootstrap(t, string(m.original.bootstrapUID), http.StatusOK)
	p.central.checkRetainedAllocation(ctx, t, m.original)
}
